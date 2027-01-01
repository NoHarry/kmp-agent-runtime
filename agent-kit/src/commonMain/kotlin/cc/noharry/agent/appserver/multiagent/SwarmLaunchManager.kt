@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    cc.noharry.agent.appserver.AppServerPluginApi::class,
    kotlin.uuid.ExperimentalUuidApi::class,
)

package cc.noharry.agent.appserver.multiagent

import cc.noharry.agent.TurnInput
import cc.noharry.agent.appserver.core.TurnEnvironmentFactory
import cc.noharry.agent.appserver.core.TurnPermissionPolicy
import cc.noharry.agent.appserver.plugin.PluginRuntimeBridge
import cc.noharry.agent.appserver.protocol.SwarmLaunchParams
import cc.noharry.agent.appserver.protocol.SwarmLaunchResult
import cc.noharry.agent.appserver.protocol.jsonrpc.ProtocolJson
import cc.noharry.agent.appserver.rpc.ExtensionRpcContext
import cc.noharry.agent.appserver.rpc.RpcErrorMapper
import cc.noharry.agent.kit.board.BoardMemberState
import cc.noharry.agent.kit.execution.AssignmentRecord
import cc.noharry.agent.kit.execution.AssignmentState
import cc.noharry.agent.kit.subagent.AgentPresets
import cc.noharry.agent.kit.subagent.AgentProfileLoader
import cc.noharry.agent.kit.swarm.SwarmMemberSpec
import cc.noharry.agent.kit.swarm.SwarmToolProvider
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionDurability
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnLookup
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.TreeId
import kotlin.uuid.Uuid
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json

/**
 * Transactional, crash-resumable, idempotent coordinator for `swarm/launch`.
 * Persists checked intent/compensation/completion records on `ext:swarm.launch`, carries a single
 * absolute deadline across all preflight and execution steps, never repeats already-created members
 * on crash retry, and performs checked `NonCancellable` compensation on failure.
 */
internal class SwarmLaunchManager(
    private val plugin: MultiAgentPlugin,
    private val bridge: PluginRuntimeBridge,
) {
    /** Optional fields keep pre-upgrade intents and receipts readable. */
    @Serializable
    private data class Attempt(
        val sessionId: String,
        val requestId: String,
        val attemptGen: Int,
        val fingerprint: String,
        val deadlineEpochMillis: Long? = null,
        val memberCount: Int = 0,
        val result: SwarmLaunchResult? = null,
    ) {
        val key get() = "$sessionId:$requestId:g$attemptGen"
        val coordinatorId get() = "swarm:launch:coord:$key"
        fun operation(index: Int) = OperationId("swarm:launch:$key:m:$index")
    }

    private data class PreparedLaunchMember(val existingMemberId: String?, val spec: SwarmMemberSpec)
    private data class Record(val event: String, val attempt: Attempt)
    private val lockRegistry = Mutex()
    private val launchLocks = mutableMapOf<TreeId, Mutex>()

    private suspend fun launchLock(treeId: TreeId) = lockRegistry.withLock { launchLocks.getOrPut(treeId) { Mutex() } }

    suspend fun launch(
        ctx: ExtensionRpcContext, p: SwarmLaunchParams, sid: SessionId, treeId: TreeId, deadline: Long?,
    ): SwarmLaunchResult = launchLock(treeId).withLock {
        val fingerprint = ProtocolJson.encodeToString(SwarmLaunchParams.serializer(), p)
        val records = readRecords(treeId)
        val prior = p.requestId?.let { id -> records[p.sessionId to id] }
        if (prior != null) {
            verifyFingerprint(prior.attempt.requestId, prior.attempt.fingerprint, fingerprint)
            if (prior.event == EVENT_LAUNCH_RECEIPT) return@withLock requireNotNull(prior.attempt.result)
        }
        // Anonymous requests cannot name their interrupted rollback on a subsequent call.
        for (pending in records.values) {
            if (pending !== prior && pending.event == EVENT_LAUNCH_ABORTING) compensate(treeId, pending.attempt)
        }
        var generation = prior?.attempt?.attemptGen ?: 0
        if (prior != null) {
            val current = prior.attempt.copy(memberCount = p.members.size)
            if (prior.event == EVENT_LAUNCH_INTENT) {
                val turn = coordinatorOutcome(sid, current)
                if (turn != null) return@withLock receipt(treeId, current, turn, 0L, memberIds(treeId, current))
                if (!needsCleanup(treeId, current)) {
                    return@withLock execute(ctx, p, sid, treeId, current, resuming = true)
                }
            }
            if (prior.event != EVENT_LAUNCH_COMPENSATED) compensate(treeId, current)
            generation++
        }
        val attempt = Attempt(p.sessionId, p.requestId ?: Uuid.random().toString(), generation, fingerprint, deadline, p.members.size)
        execute(ctx, p, sid, treeId, attempt, resuming = false)
    }

    /** Finish interrupted rollbacks before general recovery can relaunch a stranded member. */
    suspend fun recoverCompensations(treeId: TreeId) = launchLock(treeId).withLock {
        for (record in readRecords(treeId).values) {
            if (record.event == EVENT_LAUNCH_ABORTING) compensate(treeId, record.attempt)
        }
    }

    private suspend fun execute(
        ctx: ExtensionRpcContext, p: SwarmLaunchParams, sid: SessionId, treeId: TreeId, attempt: Attempt, resuming: Boolean,
    ): SwarmLaunchResult {
        val policy = TurnPermissionPolicy(p.approvalMode?.let(TurnEnvironmentFactory::toApprovalPolicy), p.interactive ?: ctx.ceiling.interactive)
        var intentDurable = resuming
        var admitting = false
        val ids = mutableListOf<String>()
        val turn = try {
            val members = prepareMembers(treeId, sid, p, ctx, policy, attempt)
            if (!resuming) {
                persist(treeId, attempt, EVENT_LAUNCH_INTENT)
                intentDurable = true
            }
            for (member in members) {
                requireNotExpired(attempt.deadlineEpochMillis)
                ids += launchMember(treeId, sid, member)
            }
            // Never start a second coordinator when a durable or live outcome already exists.
            admitting = true
            val existing = coordinatorOutcome(sid, attempt)
            if (existing != null) existing to 0L else {
                requireNotExpired(attempt.deadlineEpochMillis)
                val admitted = requireNotNull(bridge.startScopedTurn(
                    ctx.connectionId, sid, TurnInput.text(p.task), ctx.ceiling, policy, p.maxRounds, null,
                    attempt.coordinatorId, p.maxToolCallsPerTurn, p.reasoningEffort, attempt.deadlineEpochMillis,
                ))
                admitted.first.value to admitted.second
            }
        } catch (error: Throwable) {
            if (intentDurable) withContext(NonCancellable) {
                if (!admitting || coordinatorOutcome(sid, attempt) == null) compensate(treeId, attempt)
            }
            throw error
        }
        // Admission is irreversible. A rejected or uncertain receipt must leave this generation resumable.
        return receipt(treeId, attempt, turn.first, turn.second, ids)
    }

    private suspend fun coordinatorOutcome(sid: SessionId, attempt: Attempt): String? =
        when (val lookup = requireNotNull(bridge.scopedRuntime).turnOutcomes.resolveRequest(sid, attempt.coordinatorId)) {
            is TurnLookup.Running -> lookup.turnId.value
            is TurnLookup.Finished -> lookup.outcome.turnId.value
            TurnLookup.NotStarted -> null
            is TurnLookup.Indeterminate -> throw RpcErrorMapper.rejected("SWARM_LAUNCH_UNCERTAIN", lookup.reason)
        }

    private suspend fun launchMember(treeId: TreeId, sid: SessionId, member: PreparedLaunchMember): String {
        val id = member.existingMemberId ?: plugin.swarmCoordinator.addMember(treeId, sid, member.spec).memberId
        val registered = requireNotNull(plugin.boardService.snapshot(treeId).members[id])
        val assignment = plugin.executionService.snapshot(treeId).byChildSessionId(SessionId(registered.sessionId))
        if (assignment == null || !plugin.executionService.awaitAttemptAdmission(treeId, assignment.assignmentId, "g0")) {
            throw RpcErrorMapper.rejected("SWARM_LAUNCH_FAILED", "Worker '$id' was not admitted.")
        }
        return id
    }

    private suspend fun receipt(treeId: TreeId, attempt: Attempt, turn: String, rev: Long, ids: List<String>): SwarmLaunchResult {
        val result = SwarmLaunchResult(attempt.sessionId, treeId.value, turn, rev, ids)
        persist(treeId, attempt.copy(result = result), EVENT_LAUNCH_RECEIPT)
        return result
    }

    /** Match by durable origin in request order. A tree-wide before/after diff would capture concurrent tool writes. */
    private suspend fun owned(treeId: TreeId, attempt: Attempt): List<AssignmentRecord> {
        val assignments = plugin.executionService.snapshot(treeId).assignments.values
            .filter { it.parentSessionId == attempt.sessionId }.associateBy { it.originOperationId }
        return (0 until attempt.memberCount).mapNotNull { assignments[attempt.operation(it).value] }
    }

    private suspend fun memberIds(treeId: TreeId, attempt: Attempt): List<String> {
        val members = plugin.boardService.snapshot(treeId)
        val assignments = owned(treeId, attempt)
        check(assignments.size == attempt.memberCount) { "Incomplete roster for admitted launch." }
        return assignments.map { requireNotNull(members.memberBySessionId(it.childSessionId)).memberId }
    }

    private suspend fun needsCleanup(treeId: TreeId, attempt: Attempt): Boolean {
        val members = plugin.boardService.snapshot(treeId)
        return owned(treeId, attempt).any { a ->
            val member = members.memberBySessionId(a.childSessionId)
            a.state == AssignmentState.CANCELLED || member == null || member.state == BoardMemberState.CLOSED
        }
    }

    private suspend fun compensate(treeId: TreeId, attempt: Attempt) = withContext(NonCancellable) {
        val marker = runCatching { persist(treeId, attempt, EVENT_LAUNCH_ABORTING) }
        val targets = owned(treeId, attempt)
        val board = plugin.boardService.snapshot(treeId)
        val failures = targets.asReversed().mapNotNull { assignment ->
            runCatching {
                val member = board.memberBySessionId(assignment.childSessionId)
                val ok = if (member != null) plugin.swarmCoordinator.closeMember(treeId, member.memberId, ABORT_REASON)
                else plugin.executionService.cancelAssignment(treeId, assignment.assignmentId, ABORT_REASON)
                check(ok) { "Failed to cancel ${assignment.assignmentId}." }
            }.exceptionOrNull()
        }
        failures.firstOrNull()?.let { throw it }
        val finalBoard = plugin.boardService.snapshot(treeId)
        val finalAssignments = plugin.executionService.snapshot(treeId).assignments
        for (target in targets) {
            check(finalAssignments[target.assignmentId]?.state == AssignmentState.CANCELLED)
            val member = finalBoard.memberBySessionId(target.childSessionId)
            check(member == null || member.state == BoardMemberState.CLOSED)
        }
        persist(treeId, attempt, EVENT_LAUNCH_COMPENSATED)
        marker.getOrThrow()
    }

    private suspend fun prepareMembers(
        treeId: TreeId,
        sid: SessionId,
        p: SwarmLaunchParams,
        ctx: ExtensionRpcContext,
        turnPolicy: TurnPermissionPolicy,
        attempt: Attempt,
    ): List<PreparedLaunchMember> {
        requireNotExpired(attempt.deadlineEpochMillis)
        if (p.members.isEmpty()) return emptyList()
        val snap = plugin.boardService.snapshot(treeId)
        val execSnap = plugin.executionService.snapshot(treeId)
        val hostCeiling = plugin.authBridge.hostProfileCeiling()
        val prepared = p.members.mapIndexed { idx, m ->
            prepareSingleMember(treeId, sid, ctx, turnPolicy, attempt.deadlineEpochMillis, attempt.operation(idx), m, snap, execSnap, hostCeiling)
        }
        val newlyNeeded = prepared.count { it.existingMemberId == null }
        val activeRunning = plugin.swarmCoordinator.status(treeId).members.count {
            it.state == BoardMemberState.RUNNING || it.state == BoardMemberState.REGISTERED || it.state == BoardMemberState.READY
        }
        val resources = requireNotNull(bridge.scopedRuntime).executionSupervisor.resources(sid)
        val limit = minOf(plugin.executionService.config.maxConcurrentChildren, resources.maxConcurrentChildTurns)
        val active = maxOf(resources.runningChildTurns, execSnap.activeChildrenCount())
        if (newlyNeeded > 0 && (activeRunning + newlyNeeded > plugin.config.maxActiveMembers || active + newlyNeeded > limit)) {
            throw RpcErrorMapper.rejected(
                "SWARM_CAPACITY_EXCEEDED",
                "Requested $newlyNeeded new member(s) exceeds available swarm or child capacity (active children=$active, limit=$limit).",
            )
        }
        return prepared
    }

    private suspend fun prepareSingleMember(
        treeId: TreeId,
        sid: SessionId,
        ctx: ExtensionRpcContext,
        turnPolicy: TurnPermissionPolicy,
        launchDeadlineEpoch: Long?,
        opId: OperationId,
        m: cc.noharry.agent.appserver.protocol.SwarmLaunchMemberSpecDto,
        snap: cc.noharry.agent.kit.board.BoardSnapshot,
        execSnap: cc.noharry.agent.kit.execution.ExecutionSnapshot,
        hostCeiling: cc.noharry.agent.kit.subagent.AgentHostProfileCeiling,
    ): PreparedLaunchMember {
        val preset = AgentPresets.parsePreset(m.preset)
            ?: throw RpcErrorMapper.invalidParams("Unknown swarm member preset '${m.preset}' for '${m.name}'.")
        val existing = opId.let { op ->
            execSnap.assignments.values.firstOrNull { it.originOperationId == op.value && it.state != AssignmentState.CANCELLED }
                ?.let { a -> snap.memberBySessionId(a.childSessionId)?.memberId }
        }
        if (existing != null) {
            return PreparedLaunchMember(existing, SwarmMemberSpec(m.name, preset, m.brief, m.workspaceId, operationIdOverride = opId))
        }
        val (userMd, projectMd) = plugin.config.swarmProfileLoader?.invoke(m.name, preset) ?: (null to null)
        requireNotExpired(launchDeadlineEpoch)
        val resolvedPolicy = AgentProfileLoader.resolveProfile(preset, userMd, projectMd, hostCeiling)
        val allow = if (resolvedPolicy.restrictToAllowedTools || resolvedPolicy.allowedTools.isNotEmpty()) resolvedPolicy.allowedTools else null
        val constraint = SwarmProfileConstraint(
            allowShell = resolvedPolicy.allowShell, allowFileEdit = resolvedPolicy.allowWrite, canSpawn = resolvedPolicy.canSpawn,
            allowedTools = allow, deniedTools = resolvedPolicy.deniedTools,
            workspaceId = m.workspaceId, modelAlias = m.modelAlias ?: resolvedPolicy.model, workspaceMode = resolvedPolicy.workspace.name,
        )
        val auth = try {
            plugin.deriveSwarmAuthorizationForRpc(treeId, sid, preset, constraint, ctx.ceiling, turnPolicy, launchDeadlineEpoch)
        } catch (err: IllegalStateException) {
            val code = err.message?.substringBefore(':')?.takeIf { it.isNotBlank() } ?: "SWARM_AUTH_INVALID"
            throw RpcErrorMapper.rejected(code, err.message ?: "Swarm authorization denied.")
        }
        return PreparedLaunchMember(
            null,
            SwarmMemberSpec(
                name = m.name, preset = preset, brief = m.brief, workspaceId = m.workspaceId,
                userProfileMarkdown = userMd, projectProfileMarkdown = projectMd,
                authorizationJson = auth.encodeJson(), displayName = m.displayName ?: m.name,
                operationIdOverride = opId,
            ),
        )
    }

    private suspend fun readRecords(treeId: TreeId): Map<Pair<String, String>, Record> {
        val records = mutableMapOf<Pair<String, String>, Record>()
        var after = 0L
        while (true) {
            val page = plugin.swarmLaunchExt.read(treeId, LAUNCH_STREAM, afterSeq = after, limit = 200)
            for (rec in page.records) {
                if (rec.eventType !in EVENTS) continue
                val attempt = JSON.decodeFromString(Attempt.serializer(), rec.payloadJson)
                records[attempt.sessionId to attempt.requestId] = Record(rec.eventType, attempt)
            }
            if (!page.hasMore || page.headSeq <= after) return records
            after = page.headSeq
        }
    }

    private fun verifyFingerprint(requestId: String, recorded: String, expected: String) {
        if (recorded != expected) {
            throw RpcErrorMapper.rejected("REQUEST_ID_CONFLICT", "swarm/launch requestId '$requestId' already used with different parameters.")
        }
    }

    private suspend fun persist(treeId: TreeId, attempt: Attempt, eventType: String) {
        val kind = when (eventType) {
            EVENT_LAUNCH_COMPENSATED -> "comp"
            else -> eventType.substringAfter('.')
        }
        val opId = OperationId("swarm:launch:$kind:${attempt.key}")
        val payloadJson = JSON.encodeToString(Attempt.serializer(), attempt)
        val res = plugin.swarmLaunchExt.commit(
            treeId,
            ExtensionBatch(
                operationId = opId,
                events = listOf(ExtensionWrite(LAUNCH_STREAM, SwarmToolProvider.DEFAULT_PROVIDER_ID, eventType, payloadJson)),
                durability = ExtensionDurability.BARRIER,
            ),
        )
        if (res !is CommitResult.Committed && res !is CommitResult.Duplicate) {
            throw RpcErrorMapper.rejected("SWARM_LAUNCH_PERSIST_FAILED", "Failed to persist swarm/launch '$eventType': $res")
        }
    }

    private fun requireNotExpired(deadlineEpoch: Long?) {
        if (deadlineEpoch != null && bridge.clock() >= deadlineEpoch) {
            throw RpcErrorMapper.rejected(SwarmAuthorization.CODE_AUTH_EXPIRED, "swarm/launch deadline already expired.")
        }
    }

    companion object {
        internal val LAUNCH_STREAM = ExtensionStream("swarm.launch")
        private const val EVENT_LAUNCH_INTENT = "launch.intent"
        private const val EVENT_LAUNCH_COMPENSATED = "launch.compensated"
        private const val EVENT_LAUNCH_RECEIPT = "launch.receipt"
        private const val ABORT_REASON = "swarm/launch aborted"
        private const val EVENT_LAUNCH_ABORTING = "launch.aborting"
        private val EVENTS = setOf(EVENT_LAUNCH_INTENT, EVENT_LAUNCH_ABORTING, EVENT_LAUNCH_COMPENSATED, EVENT_LAUNCH_RECEIPT)
        private val JSON = Json { ignoreUnknownKeys = true }
    }
}
