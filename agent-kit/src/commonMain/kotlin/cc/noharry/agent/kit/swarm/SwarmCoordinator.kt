@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.swarm

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.kit.board.*
import cc.noharry.agent.kit.execution.*
import cc.noharry.agent.kit.subagent.*
import cc.noharry.agent.session.*
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.spi.ToolAccess
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlin.concurrent.Volatile
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.Json

/**
 * Pure-KMP Ring-2 Swarm Coordinator built over [ChildExecutionService], [BoardService], and Ring-1's
 * frozen public syscall table (`SessionTree`, `TurnOutcomeReader`, `ScopedExtensions`).
 *
 * Never drops `TurnResult.finalResponse`, separates `MemberId / Handle / DisplayName`, decouples
 * parking from authoritative [AssignmentResult] delivery, and parses zero raw `v2.*` events.
 */
@ExperimentalAgentRuntimeApi
class SwarmCoordinator(
    private val runtime: AgentRuntime,
    val executionService: ChildExecutionService,
    val board: BoardService,
    private val scope: CoroutineScope,
    private val streamObserver: BoardStreamObserver? = null,
    val config: SwarmConfig = SwarmConfig(),
    private val wakeBindingFactory: SwarmWakeBindingFactory? = null,
    private val workspaceProvisioner: SwarmWorkspaceProvisioner? = null,
    private val listener: SwarmEventListener? = null,
    private val clock: () -> Long = { 0L },
) {
    private val mutex = Mutex()
    private val reconcileMutexes = LinkedHashMap<TreeId, Mutex>()
    private val cancellingOrphanAssignments = LinkedHashSet<String>()
    private val liveMembers = LinkedHashMap<Pair<TreeId, String>, LiveMember>()
    private val memberPolicies = LinkedHashMap<Pair<TreeId, String>, AgentProfilePolicy>()
    private val closingMembers = LinkedHashSet<Pair<TreeId, String>>()
    private val closedMembers = LinkedHashSet<Pair<TreeId, String>>()
    private val observerJobs = LinkedHashMap<TreeId, Job>()
    private val stallJobs = LinkedHashMap<TreeId, Job>()
    private val _treeSignals = MutableSharedFlow<TreeId>(extraBufferCapacity = 64, onBufferOverflow = BufferOverflow.DROP_OLDEST)
    internal val treeSignals: SharedFlow<TreeId> get() = _treeSignals

    @Volatile private var fenced: Boolean = false

    private data class LiveMember(
        val treeId: TreeId,
        val memberId: String,
        val assignmentId: String,
        val sessionId: SessionId,
        var state: BoardMemberState,
        var activeAttemptId: String? = null,
        var activeTurnId: TurnId? = null,
        var parkedDuringTurn: Boolean = false,
        var activeWakeUpToSeq: Long? = null,
        var attemptStartBoardSeq: Long = 0L,
        var deferredBoardSettlement: Triple<AssignmentResult, Long?, BoardWakeReservation?>? = null,
        var boardSettling: Boolean = false,
    )

    /** Registers a durable persistent member in [treeId] via [ChildExecutionService] and launches its initial attempt. */
    suspend fun addMember(
        treeId: TreeId,
        parentSessionId: SessionId,
        spec: SwarmMemberSpec,
        parentDepth: Int? = null,
    ): SwarmMemberStatus {
        val lock = mutex.withLock { reconcileMutexes.getOrPut(treeId) { Mutex() } }
        val (record, assignmentId, policy, prompt, reused) = lock.withLock {
            addMemberSerialized(treeId, parentSessionId, spec, parentDepth)
        }
        val shouldLaunch = if (!reused) {
            true
        } else {
            val assign = executionService.snapshot(treeId).assignments[assignmentId]
            record.generation == 0L && record.state == BoardMemberState.REGISTERED &&
                (assign == null || (assign.settledAttemptIds.isEmpty() && assign.activeAttemptId == null))
        }
        if (shouldLaunch) {
            val reqId = SwarmRecovery.initialLaunchRequestId(record.memberId, record.generation)
            launchMemberAttempt(
                treeId, record, assignmentId, policy, "g${record.generation}", prompt, null, emptyList(),
                record.generation, reqId, failOnReject = !reused,
            )
        }
        val updated = status(treeId); notifyRoster(treeId, updated)
        return updated.members.first { it.memberId == record.memberId }
    }

    private data class AddedMember(
        val record: BoardMemberRecord,
        val assignmentId: String,
        val policy: AgentProfilePolicy,
        val prompt: String,
        val reused: Boolean = false,
    )

    private suspend fun addMemberSerialized(
        treeId: TreeId,
        parentSessionId: SessionId,
        spec: SwarmMemberSpec,
        parentDepthOverride: Int?,
    ): AddedMember {
        check(!fenced) { "SwarmCoordinator is suspended or shut down." }
        val depth = parentDepthOverride ?: runtime.sessionTree.inspect(parentSessionId).depth
        require(depth + 1 <= config.maxDepth) { "Swarm spawn depth ${depth + 1} exceeds maxDepth=${config.maxDepth}." }
        val snap = board.snapshot(treeId)
        findExistingIdempotentMember(treeId, snap, spec)?.let { return it }
        val activeNonParked = countActiveRunning(treeId, snap)
        require(activeNonParked < config.maxActiveMembers) {
            "Active swarm members ($activeNonParked) reached maxActiveMembers=${config.maxActiveMembers}."
        }
        val activeHandles = snap.members.values.filter { it.state != BoardMemberState.CLOSED }.mapTo(hashSetOf()) { it.name }
        val handle = HandleNormalizer.normalize(spec.name, activeHandles)
        val policy = AgentProfileLoader.resolveProfile(spec.preset, spec.userProfileMarkdown, spec.projectProfileMarkdown, config.hostProfileCeiling)
        val policyJson = Json.encodeToString(AgentProfilePolicy.serializer(), policy)
        val parallelWriters = snap.members.values.count { it.state != BoardMemberState.CLOSED && it.preset == AgentPreset.WORKER.name }
        val resolvedWs = workspaceProvisioner?.resolveWorkspaceId(treeId, handle, spec.preset, policy.workspace, spec.workspaceId, parallelWriters) ?: spec.workspaceId
        val opId = spec.operationIdOverride ?: nextAddMemberOperationId(treeId, handle, snap.headSeq)
        val assignSpec = AssignmentSpec(
            operationId = opId,
            parentSessionId = parentSessionId, mode = ExecutionMode.PERSISTENT,
            displayName = spec.displayName, preferredHandle = handle, preset = spec.preset,
            brief = spec.brief, label = spec.displayName, workspaceId = resolvedWs,
            policy = policy, authorizationJson = spec.authorizationJson,
            deliveryNamespace = SwarmToolProvider.DEFAULT_PROVIDER_ID, autoLaunch = false,
        )
        val assignment = executionService.launchAssignment(assignSpec)
        check(assignment.state != AssignmentState.CANCELLED) { "Cannot register cancelled assignment '${assignment.assignmentId}' for '$handle'." }
        val memberId = "member:$handle:${assignment.childSessionId.substringAfterLast(':')}"
        val prompt = spec.initialPromptOverride ?: SwarmPromptFormatter.formatInitialBrief(handle, spec.displayName, spec.preset, spec.brief, memberId, snap.headSeq + 1L)
        val record = BoardMemberRecord(
            memberId, handle, spec.preset.name, assignment.childSessionId, resolvedWs, BoardMemberState.REGISTERED,
            null, config.defaultMentionsOnly, 0L, spec.authorizationJson, null, clock(), null, policyJson, snap.headSeq, prompt,
        )
        val regRes = board.registerMember(treeId, record)
        check(regRes is BoardMutationResult.Applied) { "Failed to register member '$handle': $regRes" }
        val key = treeId to memberId
        mutex.withLock { memberPolicies[key] = policy; closingMembers.remove(key); closedMembers.remove(key) }
        ensureObserver(treeId, regRes.headSeq)
        return AddedMember(record, assignment.assignmentId, policy, prompt)
    }

    private suspend fun findExistingIdempotentMember(
        treeId: TreeId,
        snap: BoardSnapshot,
        spec: SwarmMemberSpec,
    ): AddedMember? {
        val fixedOp = spec.operationIdOverride ?: return null
        val existingAssign = executionService.snapshot(treeId).assignments.values.firstOrNull { it.originOperationId == fixedOp.value }
            ?.takeIf { it.state != AssignmentState.CANCELLED } ?: return null
        val existingMember = snap.memberBySessionId(existingAssign.childSessionId) ?: return null
        return AddedMember(existingMember, existingAssign.assignmentId, resolveMemberPolicy(treeId, existingMember), existingMember.initialPrompt ?: spec.brief, reused = true)
    }

    private suspend fun nextAddMemberOperationId(treeId: TreeId, handle: String, headSeq: Long): OperationId {
        val baseOp = "swarm:add:${treeId.value}:$handle:$headSeq"
        val reservedOrphans = mutex.withLock { cancellingOrphanAssignments.toSet() }
        val skippedPrior = executionService.snapshot(treeId).assignments.values.count { a ->
            val op = a.originOperationId ?: return@count false
            (op == baseOp || op.startsWith("$baseOp:r")) &&
                (a.state == AssignmentState.CANCELLED || a.assignmentId in reservedOrphans)
        }
        return if (skippedPrior == 0) OperationId(baseOp) else OperationId("$baseOp:r$skippedPrior")
    }

    /** Posts a board message deriving sender strictly from [callerSessionId] and reconciles wakes. */
    suspend fun postMessage(treeId: TreeId, callerSessionId: SessionId, body: String, directedTo: String? = null): BoardMutationResult {
        val snap = board.snapshot(treeId)
        val caller = snap.memberBySessionId(callerSessionId.value)
        val fromId = caller?.memberId ?: if (callerSessionId.value == treeId.value) "coordinator" else callerSessionId.value
        val fromName = caller?.name ?: if (callerSessionId.value == treeId.value) "coordinator" else callerSessionId.value
        val res = board.postMessage(treeId, fromMemberId = fromId, body = body, fromName = fromName, directedTo = directedTo)
        if (res is BoardMutationResult.Applied) {
            _treeSignals.tryEmit(treeId); listener?.onBoardUpdated(treeId, res.snapshot)
            if (!fenced) reconcileTree(treeId)
        }
        return res
    }

    /**
     * Atomically posts [report] (when provided), records explicit [AssignmentResult] attribution,
     * and parks the member on the board. Rejects silent empty park when no report or board update exists.
     */
    suspend fun reportAndPark(
        treeId: TreeId,
        callerSessionId: SessionId,
        report: String? = null,
        sinceSeq: Long? = null,
        mentionsOnly: Boolean = config.defaultMentionsOnly,
        turnId: TurnId? = null,
    ): SwarmParkResult {
        val snapBefore = board.snapshot(treeId)
        val member = snapBefore.memberBySessionId(callerSessionId.value)
            ?: throw IllegalStateException("Session '${callerSessionId.value}' is not a registered swarm member.")
        check(member.state != BoardMemberState.CLOSED) { "Member '${member.name}' is already closed." }
        val key = treeId to member.memberId
        val (attemptId, startSeq, assignmentId) = mutex.withLock {
            val l = liveMembers[key]
            Triple(l?.activeAttemptId, l?.attemptStartBoardSeq ?: 0L, l?.assignmentId ?: "asg:${member.sessionId}")
        }
        val trimmed = report?.trim().orEmpty()
        var postedSeq: Long? = null
        var summaryText = trimmed
        if (trimmed.isNotEmpty()) {
            val body = if ("@coordinator" in trimmed) trimmed else "@coordinator $trimmed"
            val posted = postMessage(treeId, callerSessionId, body)
            if (posted !is BoardMutationResult.Applied) {
                throw IllegalStateException("Failed to publish report to swarm board: $posted")
            }
            postedSeq = posted.assignedSeq
        } else {
            val recentMsg = snapBefore.messages.lastOrNull {
                it.seq > startSeq && it.fromMemberId == member.memberId && (it.directedTo == null || it.directedTo == "coordinator")
            }
            if (recentMsg == null) {
                throw IllegalArgumentException("REPORT_REQUIRED: Provide a concise 'report' summary or post an update via post_message before calling report_and_park.")
            }
            postedSeq = recentMsg.seq
            summaryText = recentMsg.body
        }
        if (attemptId != null && summaryText.isNotEmpty()) {
            executionService.recordExplicitReport(treeId, assignmentId, attemptId, summaryText, postedSeq)
        }
        return parkMemberInternal(treeId, member, sinceSeq, mentionsOnly, turnId, postedSeq)
    }

    /** Parks a swarm member explicitly (for programmatic callers and tests). */
    suspend fun parkMember(
        treeId: TreeId,
        callerSessionId: SessionId,
        sinceSeq: Long? = null,
        mentionsOnly: Boolean = config.defaultMentionsOnly,
        turnId: TurnId? = null,
    ): SwarmParkResult {
        val member = board.snapshot(treeId).memberBySessionId(callerSessionId.value)
            ?: throw IllegalStateException("Session '${callerSessionId.value}' is not a registered swarm member.")
        check(member.state != BoardMemberState.CLOSED) { "Member '${member.name}' is already closed." }
        return parkMemberInternal(treeId, member, sinceSeq, mentionsOnly, turnId, null)
    }

    private suspend fun parkMemberInternal(
        treeId: TreeId,
        member: BoardMemberRecord,
        sinceSeq: Long?,
        mentionsOnly: Boolean,
        turnId: TurnId?,
        boardMessageSeq: Long?,
    ): SwarmParkResult {
        val key = treeId to member.memberId
        val nextGen = member.generation + 1L
        val activeWakeSeq = mutex.withLock {
            liveMembers[key]?.let { it.state = BoardMemberState.PARKING; it.parkedDuringTurn = true; it.activeWakeUpToSeq }
        }
        val effectiveSince = sinceSeq?.coerceAtLeast(0L) ?: maxOf(member.deliveredThroughSeq, activeWakeSeq ?: 0L)
        val res = board.parkMember(treeId, member.memberId, nextGen, effectiveSince, mentionsOnly, turnId?.value)
        check(res is BoardMutationResult.Applied) { "Failed to park member '${member.name}': $res" }
        val parked = res.snapshot.members[member.memberId]
            ?: member.copy(state = BoardMemberState.PARKED, parkedSinceSeq = effectiveSince, mentionsOnly = mentionsOnly, generation = nextGen, deliveredThroughSeq = effectiveSince)
        notifyRoster(treeId, status(treeId))
        return SwarmParkResult(member.memberId, nextGen, effectiveSince, mentionsOnly, res.snapshot.unreadWakeMessagesFor(parked).isNotEmpty(), boardMessageSeq)
    }

    /** Awaits settled results for requested [memberNamesOrIds] (or all swarm members in [treeId]). */
    suspend fun awaitResults(
        treeId: TreeId,
        memberNamesOrIds: List<String> = emptyList(),
        timeoutMillis: Long? = DEFAULT_COORDINATOR_WAIT_MS,
    ): List<Pair<SwarmMemberStatus, AssignmentResult>> {
        val st = status(treeId)
        val targets = if (memberNamesOrIds.isEmpty()) {
            st.members.filter { it.state != BoardMemberState.CLOSED }
        } else {
            val wanted = memberNamesOrIds.map { it.trim().removePrefix("@").lowercase() }.toSet()
            st.members.filter { it.name.lowercase() in wanted || it.memberId.lowercase() in wanted || it.assignmentId?.lowercase() in wanted }
        }
        val execSnap = executionService.snapshot(treeId)
        val out = mutableListOf<Pair<SwarmMemberStatus, AssignmentResult>>()
        for (m in targets) {
            val aid = m.assignmentId ?: "asg:${m.sessionId}"
            val unconsumed = execSnap.assignments[aid]?.unconsumedResults?.values.orEmpty()
                .sortedBy { it.settledAtEpochMillis }
            if (unconsumed.isNotEmpty()) {
                unconsumed.forEach { out += m to it }
            } else {
                val res = executionService.awaitAssignment(treeId, aid, timeoutMillis) ?: continue
                out += m to res
            }
        }
        return out
    }

    /** Returns all currently settled, unconsumed swarm assignment results (including earlier attempts) for [treeId]. */
    suspend fun unconsumedSettledResults(treeId: TreeId): List<AssignmentResult> {
        val boardSessions = board.snapshot(treeId).members.values
            .filter { it.state != BoardMemberState.CLOSED }
            .mapTo(hashSetOf()) { it.sessionId }
        return executionService.snapshot(treeId).assignments.values
            .filter {
                it.mode == ExecutionMode.PERSISTENT &&
                    it.deliveryNamespace == SwarmToolProvider.DEFAULT_PROVIDER_ID &&
                    it.state != AssignmentState.CANCELLED &&
                    it.childSessionId in boardSessions
            }
            .flatMap { it.unconsumedResults.values }
            .sortedBy { it.settledAtEpochMillis }
    }

    /** Atomically fences & closes a swarm member permanently via [ChildExecutionService]. */
    suspend fun closeMember(treeId: TreeId, memberIdOrName: String, reason: String = "closed"): Boolean {
        val snap = board.snapshot(treeId)
        val member = snap.activeMemberByName(memberIdOrName) ?: snap.members[memberIdOrName] ?: return false
        val key = treeId to member.memberId
        if (member.state == BoardMemberState.CLOSED) {
            val aid = mutex.withLock { liveMembers[key]?.assignmentId } ?: "asg:${member.sessionId}"
            val ok = cancelMemberExecution(treeId, member, aid, reason)
            if (ok) {
                settleClosedMemberWakes(treeId, member.memberId)
                mutex.withLock { closedMembers += key; closingMembers -= key; memberPolicies.remove(key); liveMembers.remove(key) }
            }
            return ok
        }
        val (assignmentId, prevLiveState) = mutex.withLock {
            closingMembers += key
            val live = liveMembers[key]
            val prev = live?.state
            live?.state = BoardMemberState.CLOSING
            (live?.assignmentId ?: "asg:${member.sessionId}") to prev
        }
        val cancelledOk = try {
            cancelMemberExecution(treeId, member, assignmentId, reason)
        } catch (err: Throwable) {
            restoreAfterCloseFailure(treeId, member, key, prevLiveState)
            throw err
        }
        if (!cancelledOk) {
            restoreAfterCloseFailure(treeId, member, key, prevLiveState)
            return false
        }
        val res = board.closeMember(treeId, member.memberId, reason)
        settleClosedMemberWakes(treeId, member.memberId)
        mutex.withLock { closedMembers += key; closingMembers -= key; memberPolicies.remove(key); liveMembers.remove(key) }
        if (res is BoardMutationResult.Applied) {
            listener?.onBoardUpdated(treeId, board.snapshot(treeId)); notifyRoster(treeId, status(treeId))
        }
        return res is BoardMutationResult.Applied
    }

    private suspend fun cancelMemberExecution(
        treeId: TreeId,
        member: BoardMemberRecord,
        assignmentId: String,
        reason: String,
    ): Boolean {
        if (executionService.snapshot(treeId).assignments.containsKey(assignmentId)) {
            return executionService.cancelAssignment(treeId, assignmentId, reason)
        }
        return try {
            runtime.sessionTree.closeSubtree(SessionId(member.sessionId), reason)
            true
        } catch (_: NoSuchElementException) {
            true
        }
    }

    private suspend fun restoreAfterCloseFailure(
        treeId: TreeId,
        member: BoardMemberRecord,
        key: Pair<TreeId, String>,
        prevLiveState: BoardMemberState?,
    ) {
        val deferred = mutex.withLock {
            closingMembers -= key
            val live = liveMembers[key]
            val pending = live?.deferredBoardSettlement
            if (live != null && pending != null) {
                live.deferredBoardSettlement = null
                live.state = when (pending.first.status) {
                    AssignmentResultStatus.FAILED -> BoardMemberState.FAILED
                    AssignmentResultStatus.SUCCEEDED, AssignmentResultStatus.MISSING_RESULT -> BoardMemberState.PARKED
                    else -> BoardMemberState.BLOCKED
                }
                pending
            } else {
                if (prevLiveState != null) live?.state = prevLiveState
                null
            }
        }
        if (deferred != null) {
            applyBoardOutcomeAfterAttempt(treeId, member, deferred.first, deferred.second, deferred.third)
            if (!fenced) { runCatching { reconcileTree(treeId) }; runCatching { notifyRoster(treeId, status(treeId)) } }
        }
    }

    private suspend fun settleClosedMemberWakes(treeId: TreeId, memberId: String) {
        val pending = board.snapshot(treeId).pendingWakes().filter { it.memberId == memberId }
        for (w in pending) runCatching { board.completeWake(treeId, w.wakeId, memberId, w.generation, turnId = "CLOSED") }
    }

    /** Reconciles unread messages for all `PARKED` members in [treeId], launching attempts outside `reconcileMutex`. */
    suspend fun reconcileTree(treeId: TreeId) {
        if (fenced) return
        val lock = mutex.withLock { reconcileMutexes.getOrPut(treeId) { Mutex() } }
        val planned = lock.withLock {
            if (fenced) emptyList() else board.snapshot(treeId).members.values.mapNotNull { m ->
                if (!fenced && m.state == BoardMemberState.PARKED) reserveNextWake(treeId, m) else null
            }
        }
        for (plan in planned) {
            if (fenced) break
            val aid = "asg:${plan.member.sessionId}"
            val reqId = plan.reservation?.wakeId ?: plan.initialRequestId ?: SwarmRecovery.initialLaunchRequestId(plan.member.memberId, plan.expectedGeneration)
            launchMemberAttempt(plan.treeId, plan.member, aid, plan.policy, "g${plan.expectedGeneration}", plan.prompt, plan.reservation, plan.messages, plan.expectedGeneration, reqId)
        }
        if (planned.isNotEmpty() && !fenced) notifyRoster(treeId, status(treeId))
    }

    /** Typed BC-2 crash recovery over [ChildExecutionService] and Ring-1 `TurnOutcomeReader`. */
    suspend fun recoverTree(treeId: TreeId) {
        if (fenced) return
        // Execute cancellations, board closures, and execution-service recovery outside reconcileMutex to avoid lock cycles.
        cancelOrphanAndClosedAssignments(treeId)
        closeBoardMembersWithCancelledExecution(treeId)
        executionService.recoverTree(treeId)
        closeBoardMembersWithCancelledExecution(treeId)
        val lock = mutex.withLock { reconcileMutexes.getOrPut(treeId) { Mutex() } }
        val launches = lock.withLock {
            if (fenced) emptyList() else {
                val snap = board.snapshot(treeId); ensureObserver(treeId, snap.headSeq)
                val execSnap = executionService.snapshot(treeId)
                SwarmRecovery.recoverPendingWakes(treeId, snap, execSnap, runtime, board, config, ::resolveMemberPolicy, isBusy = { isMemberBusy(treeId to it) })
            }
        }
        for (plan in launches) {
            if (fenced) break
            val aid = "asg:${plan.member.sessionId}"
            val reqId = plan.reservation?.wakeId ?: plan.initialRequestId ?: SwarmRecovery.initialLaunchRequestId(plan.member.memberId, plan.expectedGeneration)
            launchMemberAttempt(plan.treeId, plan.member, aid, plan.policy, "g${plan.expectedGeneration}", plan.prompt, plan.reservation, plan.messages, plan.expectedGeneration, reqId)
        }
        reconcileTree(treeId)
    }

    private suspend fun cancelOrphanAndClosedAssignments(treeId: TreeId) {
        val lock = mutex.withLock { reconcileMutexes.getOrPut(treeId) { Mutex() } }
        val (orphans, unclosedMembers) = lock.withLock {
            val snap = board.snapshot(treeId)
            val boardSessions = snap.members.values.mapTo(hashSetOf()) { it.sessionId }
            val closedSessions = snap.members.values.filter { it.state == BoardMemberState.CLOSED }.mapTo(hashSetOf()) { it.sessionId }
            val assignments = executionService.snapshot(treeId).assignments.values
            val reserved = mutex.withLock { cancellingOrphanAssignments.toSet() }
            val o = assignments.filter {
                it.mode == ExecutionMode.PERSISTENT && it.deliveryNamespace == SwarmToolProvider.DEFAULT_PROVIDER_ID &&
                    it.state == AssignmentState.CREATED && it.childSessionId !in boardSessions &&
                    it.assignmentId !in reserved
            }
            if (o.isNotEmpty()) mutex.withLock { o.forEach { cancellingOrphanAssignments += it.assignmentId } }
            val u = assignments.filter {
                it.mode == ExecutionMode.PERSISTENT && it.deliveryNamespace == SwarmToolProvider.DEFAULT_PROVIDER_ID &&
                    it.state != AssignmentState.CANCELLED && it.childSessionId in closedSessions
            }
            o to u
        }
        try {
            for (o in orphans) {
                check(executionService.cancelAssignment(treeId, o.assignmentId, "Orphaned before board registration.")) {
                    "Failed to cancel orphaned swarm assignment '${o.assignmentId}'."
                }
            }
        } finally {
            if (orphans.isNotEmpty()) {
                mutex.withLock { orphans.forEach { cancellingOrphanAssignments -= it.assignmentId } }
            }
        }
        for (u in unclosedMembers) {
            check(executionService.cancelAssignment(treeId, u.assignmentId, "Member closed on swarm board.")) {
                "Failed to cancel closed swarm member assignment '${u.assignmentId}'."
            }
        }
    }

    private suspend fun closeBoardMembersWithCancelledExecution(treeId: TreeId) {
        val snap = board.snapshot(treeId)
        val execSnap = executionService.snapshot(treeId)
        for (m in snap.members.values) {
            if (m.state == BoardMemberState.CLOSED) continue
            val aid = "asg:${m.sessionId}"
            val assign = execSnap.assignments[aid]
            val cancelledAssignment = assign?.state == AssignmentState.CANCELLED
            val childInactive = if (cancelledAssignment) true else {
                val node = try { runtime.sessionTree.inspect(SessionId(m.sessionId)) } catch (_: NoSuchElementException) { null }
                node == null || node.lifecycle != SessionLifecycle.ACTIVE
            }
            if (cancelledAssignment || childInactive) {
                val reason = assign?.cancelReason ?: "Member execution cancelled."
                if (!cancelledAssignment && assign != null) {
                    check(executionService.cancelAssignment(treeId, aid, reason)) {
                        "Failed to cancel inactive swarm member assignment '$aid' before board closure."
                    }
                }
                val res = board.closeMember(treeId, m.memberId, reason)
                check(res is BoardMutationResult.Applied) { "Failed to close cancelled swarm member '${m.memberId}' on board: $res" }
                settleClosedMemberWakes(treeId, m.memberId)
                val key = treeId to m.memberId
                mutex.withLock { closedMembers += key; closingMembers -= key; memberPolicies.remove(key); liveMembers.remove(key) }
            }
        }
    }

    suspend fun detectStall(treeId: TreeId): SwarmStallReport? {
        val snap = board.snapshot(treeId)
        val report = SwarmRecovery.computeStall(treeId, snap, buildStatusSnapshot(treeId, snap), config, clock()) ?: return null
        listener?.onStallDetected(report); return report
    }

    suspend fun startStallMonitor(treeId: TreeId, checkIntervalMillis: Long = config.stallTimeoutMillis) {
        require(checkIntervalMillis >= 10L) { "checkIntervalMillis must be >= 10." }
        mutex.withLock {
            if (fenced || treeId in stallJobs) return@withLock
            stallJobs[treeId] = scope.launch {
                while (!fenced) { delay(checkIntervalMillis); if (!fenced) runCatching { detectStall(treeId) } }
            }
        }
    }

    suspend fun status(treeId: TreeId): SwarmStatusSnapshot {
        val snap = board.snapshot(treeId)
        val base = buildStatusSnapshot(treeId, snap)
        val stall = SwarmRecovery.computeStall(treeId, snap, base, config, clock())
        return if (stall != null) base.copy(stalled = true, stallReason = stall.reason) else base
    }

    suspend fun suspendAll() {
        fenced = true
        val (obs, stalls) = mutex.withLock {
            val o = observerJobs.values.toList(); observerJobs.clear()
            val s = stallJobs.values.toList(); stallJobs.clear()
            o to s
        }
        obs.forEach { it.cancel() }; stalls.forEach { it.cancel() }
        executionService.suspendAll()
        obs.forEach { runCatching { it.join() } }; stalls.forEach { runCatching { it.join() } }
    }

    suspend fun resumeAll(trees: Collection<TreeId> = emptyList()) {
        fenced = false
        executionService.resumeAll(emptyList())
        for (t in trees) recoverTree(t)
    }

    suspend fun shutdown() {
        suspendAll()
        mutex.withLock { liveMembers.clear(); memberPolicies.clear(); closingMembers.clear(); closedMembers.clear() }
        board.evictCache()
    }

    private suspend fun reserveNextWake(treeId: TreeId, initial: BoardMemberRecord): PlannedWakeLaunch? {
        val key = treeId to initial.memberId
        repeat(MAX_CAS_RETRIES) {
            if (fenced) return null
            val snap = board.snapshot(treeId)
            val member = snap.members[initial.memberId] ?: return null
            val blocked = mutex.withLock { key in closingMembers || key in closedMembers }
            if (blocked || member.state != BoardMemberState.PARKED || isMemberBusy(key) || countActiveRunning(treeId, snap) >= config.maxActiveMembers) return null
            val unread = snap.unreadWakeMessagesFor(member)
            val plan = SwarmPromptFormatter.planWakeBatch(member, unread, config.maxWakeBatchSize, config.maxWakeBatchChars)
            if (plan.messages.isEmpty()) return null
            val wakeId = "wake:${member.memberId}:${member.generation}"
            val res = board.reserveWake(treeId, wakeId, member.memberId, member.generation, member.parkedSinceSeq ?: 0L, plan.messages.last().seq, plan.messages.map { it.seq }, snap.headSeq)
            when (res) {
                is BoardMutationResult.Applied -> {
                    if (res.duplicate) return null
                    val reservation = res.snapshot.wakeReservations[wakeId] ?: return null
                    return PlannedWakeLaunch(treeId, member, resolveMemberPolicy(treeId, member), plan.prompt, reservation, plan.messages, member.generation)
                }
                is BoardMutationResult.Rejected -> if (res.code != "BOARD_CONFLICT") return null
            }
        }
        return null
    }

    private suspend fun launchMemberAttempt(
        treeId: TreeId, member: BoardMemberRecord, assignmentId: String, policy: AgentProfilePolicy,
        attemptId: String, prompt: String, reservation: BoardWakeReservation?,
        wakeMessages: List<BoardMessage>, expectedGeneration: Long, requestId: String, failOnReject: Boolean = false,
    ) {
        val key = treeId to member.memberId
        if (mutex.withLock { fenced || key in closingMembers || key in closedMembers }) return
        val binding = resolveWakeBinding(treeId, member, policy, reservation, wakeMessages, requestId)
        val snap = board.snapshot(treeId); val current = snap.members[member.memberId]
        val live = LiveMember(treeId, member.memberId, assignmentId, SessionId(member.sessionId), BoardMemberState.RUNNING, attemptId, null, false, reservation?.upToSeq, snap.headSeq)
        val installed = mutex.withLock {
            val validState = current != null && current.state != BoardMemberState.CLOSED && current.generation == expectedGeneration
            if (fenced || key in closingMembers || key in closedMembers || !validState || liveMembers[key]?.state == BoardMemberState.RUNNING) false
            else { liveMembers[key] = live; true }
        }
        if (!installed) return
        val started = try {
            if (executionService.snapshot(treeId).assignments[assignmentId] == null) {
                executionService.adoptPersistentSession(
                    treeId, SessionId(treeId.value), SessionId(member.sessionId), member.name, member.name,
                    AgentPresets.parsePreset(member.preset) ?: AgentPreset.WORKER, policy, deliveryNamespace = SwarmToolProvider.DEFAULT_PROVIDER_ID,
                )
            }
            executionService.launchAttempt(treeId, assignmentId, attemptId, requestId, prompt, binding, policyOverride = policy) { result ->
                onMemberAttemptFinished(treeId, member, live, reservation, result)
            }
        } catch (err: Throwable) {
            mutex.withLock { if (liveMembers[key] === live) liveMembers.remove(key) }; throw err
        }
        if (!started) {
            mutex.withLock { if (liveMembers[key] === live) liveMembers.remove(key) }
            if (failOnReject && !fenced) throw IllegalStateException("SWARM_LAUNCH_FAILED: failed to admit attempt '$attemptId' for '${member.name}'.")
        }
    }

    private suspend fun resolveWakeBinding(
        treeId: TreeId,
        member: BoardMemberRecord,
        policy: AgentProfilePolicy,
        reservation: BoardWakeReservation?,
        wakeMessages: List<BoardMessage>,
        requestId: String,
    ): TurnExecutionBinding {
        val base = wakeBindingFactory?.buildWakeBinding(
            SwarmWakeContext(treeId, member, policy, reservation, wakeMessages, member.authorizationJson, requestId = requestId),
        )
        val mergedAccess = (base?.toolAccess ?: ToolAccess.All).intersect(policy.toToolAccess())
        return if (base != null && base.requestId == requestId && (base.toolAccess ?: ToolAccess.All) == mergedAccess) {
            base
        } else {
            (base ?: TurnExecutionBinding()).copy(toolAccess = mergedAccess, requestId = requestId)
        }
    }

    private suspend fun onMemberAttemptFinished(
        treeId: TreeId,
        member: BoardMemberRecord,
        live: LiveMember,
        reservation: BoardWakeReservation?,
        result: AssignmentResult,
    ) {
        val key = treeId to member.memberId
        val (wasClosing, wasParked, wakeUpTo) = mutex.withLock {
            val closing = live.state == BoardMemberState.CLOSING || key in closingMembers || key in closedMembers
            val parked = live.parkedDuringTurn; val upTo = live.activeWakeUpToSeq
            live.activeAttemptId = null; live.activeTurnId = null; live.activeWakeUpToSeq = null
            if (closing && !parked && key !in closedMembers) {
                live.deferredBoardSettlement = Triple(result, upTo, reservation)
            }
            live.boardSettling = !closing
            live.state = when {
                closing -> BoardMemberState.CLOSED
                result.status == AssignmentResultStatus.FAILED -> BoardMemberState.FAILED
                parked || result.status == AssignmentResultStatus.SUCCEEDED || result.status == AssignmentResultStatus.MISSING_RESULT -> BoardMemberState.PARKED
                else -> BoardMemberState.BLOCKED
            }
            Triple(closing, parked, upTo)
        }
        try {
            if (!wasClosing && !wasParked) {
                applyBoardOutcomeAfterAttempt(treeId, member, result, wakeUpTo, reservation)
            } else if (!wasClosing && reservation != null && result.status != AssignmentResultStatus.INTERRUPTED) {
                runCatching { board.completeWake(treeId, reservation.wakeId, member.memberId, reservation.generation, result.turnId) }
            }
        } finally {
            mutex.withLock { live.boardSettling = false }
        }
        if (!fenced) { runCatching { reconcileTree(treeId) }; runCatching { notifyRoster(treeId, status(treeId)) } }
    }

    private suspend fun applyBoardOutcomeAfterAttempt(
        treeId: TreeId,
        member: BoardMemberRecord,
        result: AssignmentResult,
        wakeUpTo: Long?,
        reservation: BoardWakeReservation?,
    ) {
        runCatching {
            val rec = board.snapshot(treeId).members[member.memberId]
            if (rec != null && rec.state != BoardMemberState.CLOSED) {
                val settledSeq = maxOf(rec.deliveredThroughSeq, wakeUpTo ?: 0L)
                if (result.status == AssignmentResultStatus.FAILED) {
                    board.failMember(treeId, member.memberId, rec.generation + 1L, result.errorMessage ?: "Turn failed", result.turnId, settledSeq)
                } else if (result.status == AssignmentResultStatus.SUCCEEDED || result.status == AssignmentResultStatus.MISSING_RESULT) {
                    board.parkMember(treeId, member.memberId, rec.generation + 1L, settledSeq, rec.mentionsOnly, result.turnId)
                }
            }
        }
        if (reservation != null && result.status != AssignmentResultStatus.INTERRUPTED) {
            runCatching { board.completeWake(treeId, reservation.wakeId, member.memberId, reservation.generation, result.turnId) }
        }
    }

    internal suspend fun ensureObserver(treeId: TreeId, afterSeq: Long) {
        val obs = streamObserver ?: return
        mutex.withLock {
            if (fenced || treeId in observerJobs) return@withLock
            observerJobs[treeId] = scope.launch {
                try {
                    obs.observe(treeId, StreamId(board.streamId), afterSeq).collect { _ ->
                        if (!fenced) { _treeSignals.tryEmit(treeId); listener?.onBoardUpdated(treeId, board.snapshot(treeId)); reconcileTree(treeId) }
                    }
                } catch (e: CancellationException) { throw e }
            }
        }
    }

    private suspend fun buildStatusSnapshot(treeId: TreeId, snap: BoardSnapshot): SwarmStatusSnapshot {
        val liveMap = mutex.withLock { liveMembers.mapValues { (_, l) -> l.copy() } }
        val execSnap = executionService.snapshot(treeId)
        val statuses = snap.members.values.map { rec ->
            val live = liveMap[treeId to rec.memberId]
            val assign = execSnap.byChildSessionId(SessionId(rec.sessionId))
            val effective = when {
                rec.state == BoardMemberState.CLOSED -> BoardMemberState.CLOSED
                live != null && live.activeAttemptId != null -> live.state
                live != null && (live.state == BoardMemberState.FAILED || live.state == BoardMemberState.BLOCKED) -> live.state
                else -> rec.state
            }
            val latest = assign?.latestResult
            SwarmMemberStatus(
                memberId = rec.memberId, name = rec.name, preset = AgentPresets.parsePreset(rec.preset) ?: AgentPreset.WORKER,
                sessionId = rec.sessionId, workspaceId = rec.workspaceId, state = effective, generation = rec.generation,
                parkedSinceSeq = rec.parkedSinceSeq, mentionsOnly = rec.mentionsOnly, lastActivityEpochMillis = rec.lastActivityEpochMillis,
                activeTurnId = live?.activeTurnId?.value ?: latest?.turnId, closeReason = rec.closeReason,
                displayName = assign?.displayName ?: rec.name, assignmentId = assign?.assignmentId,
                latestResultStatus = latest?.status, latestResultSummary = latest?.effectiveOutput()?.take(240)?.takeIf(String::isNotBlank),
                missingResultReason = latest?.missingResultReason,
            )
        }
        val running = statuses.count { it.state == BoardMemberState.RUNNING || it.state == BoardMemberState.PARKING || it.state == BoardMemberState.READY }
        return SwarmStatusSnapshot(treeId.value, snap.headSeq, statuses, running, statuses.count { it.state == BoardMemberState.PARKED }, snap.activeTasks().size, snap.pendingWakes().size)
    }

    private suspend fun isMemberBusy(key: Pair<TreeId, String>): Boolean =
        mutex.withLock { liveMembers[key]?.let { it.activeAttemptId != null || it.boardSettling } == true }

    private suspend fun countActiveRunning(treeId: TreeId, snap: BoardSnapshot): Int = mutex.withLock {
        snap.members.values.count { rec ->
            rec.state != BoardMemberState.CLOSED && rec.state != BoardMemberState.PARKED &&
                liveMembers[treeId to rec.memberId]?.let { it.state != BoardMemberState.PARKED && it.state != BoardMemberState.CLOSED } != false
        }
    }

    private suspend fun resolveMemberPolicy(treeId: TreeId, member: BoardMemberRecord): AgentProfilePolicy {
        val key = treeId to member.memberId
        mutex.withLock { memberPolicies[key]?.let { return it } }
        val decoded = member.policyJson?.let { raw -> runCatching { Json.decodeFromString(AgentProfilePolicy.serializer(), raw) }.getOrNull() }
        val resolved = (decoded ?: AgentPresets.forPreset(AgentPresets.parsePreset(member.preset) ?: AgentPreset.WORKER))
            .intersectWith(config.hostProfileCeiling)
        mutex.withLock { memberPolicies[key] = resolved }
        return resolved
    }

    private suspend fun notifyRoster(treeId: TreeId, snapshot: SwarmStatusSnapshot) {
        _treeSignals.tryEmit(treeId); runCatching { listener?.onRosterChanged(treeId, snapshot) }
    }

    companion object {
        private const val MAX_CAS_RETRIES = 4
    }
}
