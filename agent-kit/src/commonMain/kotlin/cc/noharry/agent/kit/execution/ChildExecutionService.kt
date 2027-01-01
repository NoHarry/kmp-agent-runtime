@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.execution

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.SteerResult
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnOptions
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.kit.subagent.AgentPresets
import cc.noharry.agent.kit.subagent.AgentProfilePolicy
import cc.noharry.agent.session.CompletionOrigin
import cc.noharry.agent.session.CreateChildRequest
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionDurability
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.ScopedExtensions
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnLookup
import cc.noharry.agent.session.TurnResult
import cc.noharry.agent.session.ToolPolicyDecision
import cc.noharry.agent.session.ToolPolicyEvaluator
import cc.noharry.agent.session.WorkMutation
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.spi.RuntimeEffectKind
import cc.noharry.agent.spi.ToolAccess
import cc.noharry.agent.spi.ToolExecutionTrustLevel
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.WorkStatus
import kotlin.concurrent.Volatile
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull

/**
 * Pure-KMP Ring-2 unified child execution substrate built SOLELY over Ring-1's frozen public syscall table
 * (`SessionTree`, `ExecutionSupervisor`, `TurnOutcomeReader`, `ExecutionJournal`, `ScopedExtensions`,
 * `ConsumptionReceipt`). Powers One-shot Subagents, Persistent Swarm workers, and arbitrary future workflows.
 */
@ExperimentalAgentRuntimeApi
class ChildExecutionService(
    private val runtime: AgentRuntime,
    private val scope: CoroutineScope,
    val config: ExecutionConfig = ExecutionConfig(),
    private val bindingFactory: ChildExecutionBindingFactory? = null,
    private val listener: ExecutionEventListener? = null,
    private val clock: () -> Long = { 0L },
    private val authorizationFactory: (suspend (TreeId, AssignmentSpec, AgentProfilePolicy) -> String?)? = null,
) {
    private val namespaces: Set<String> = config.allowedDeliveryNamespaces + ExecutionNamespaces.EXECUTION
    private val extensions: ScopedExtensions = runtime.scopedExtensions(namespaces)
    private val mutex = Mutex()
    internal var hostEnforcesPolicyInBinding: Boolean = false
    private val launchMutexes = LinkedHashMap<TreeId, Mutex>()
    private val cancelMutexes = LinkedHashMap<String, Mutex>()
    private val assignmentMutexes = LinkedHashMap<String, Mutex>()
    private val liveRuns = LinkedHashMap<Pair<TreeId, String>, LiveAttempt>()
    private val cancellingAssignments = LinkedHashSet<String>()
    private val explicitSettlements = LinkedHashMap<Pair<String, String>, ExplicitSettlement>()

    @Volatile private var fenced: Boolean = false

    private data class ExplicitSettlement(val summary: String, val boardMessageSeq: Long?)

    /** Wait for actual Ring-1 admission, including the race with a fast settlement or crash recovery. */
    internal suspend fun awaitAttemptAdmission(treeId: TreeId, assignmentId: String, attemptId: String): Boolean {
        val live = mutex.withLock { liveRuns[treeId to assignmentId] }
        if (live?.attemptId == attemptId) return live.admitted.await()
        val record = snapshot(treeId).assignments[assignmentId] ?: return false
        if (record.state == AssignmentState.CANCELLED) return false
        if (record.latestResult?.attemptId == attemptId && !record.latestResult.turnId.isNullOrBlank()) return true
        val requestId = record.usedRequestIds.entries.firstOrNull { it.value == attemptId }?.key ?: return false
        return when (runtime.turnOutcomes.resolveRequest(SessionId(record.childSessionId), requestId)) {
            is TurnLookup.Finished, is TurnLookup.Running -> true
            else -> false
        }
    }

    /** Atomically creates a child session + durable assignment record and optionally launches its first attempt. */
    suspend fun launchAssignment(
        spec: AssignmentSpec,
        bindingFactoryOverride: ChildExecutionBindingFactory? = null,
    ): AssignmentRecord {
        check(!fenced) { "ChildExecutionService is suspended or shut down." }
        require(spec.deliveryNamespace in namespaces) {
            "Delivery namespace '${spec.deliveryNamespace}' is not configured in allowedDeliveryNamespaces=$namespaces."
        }
        val parent = runtime.sessionTree.inspect(spec.parentSessionId)
        val treeLock = mutex.withLock { launchMutexes.getOrPut(parent.treeId) { Mutex() } }
        var preparedJob: Job? = null
        val (record, duplicate) = treeLock.withLock {
            val (rec, policy, dup) = createOrDeduplicate(parent, spec)
            if (spec.autoLaunch && !dup) {
                val reqId = spec.initialRequestId ?: ExecutionRecovery.defaultRequestId(rec.assignmentId, "a1")
                preparedJob = prepareTrackedAttempt(
                    parent.treeId, rec, policy, "a1", reqId, spec.initialPrompt,
                    spec.parentTurnId, null, bindingFactoryOverride = bindingFactoryOverride,
                )
            }
            rec to dup
        }
        val jobToStart = preparedJob
        if (jobToStart != null) {
            jobToStart.start()
        } else if (spec.autoLaunch && duplicate && record.isActive && !isLiveInMemory(parent.treeId, record.assignmentId)) {
            recoverTree(parent.treeId)
        }
        if (!duplicate) notifyUpdated(parent.treeId, record)
        return snapshot(parent.treeId).assignments[record.assignmentId] ?: record
    }

    private suspend fun createOrDeduplicate(
        parent: cc.noharry.agent.session.SessionNode,
        spec: AssignmentSpec,
    ): Triple<AssignmentRecord, AgentProfilePolicy, Boolean> {
        val snap = snapshot(parent.treeId)
        val policy = spec.policy ?: AgentPresets.forPreset(spec.preset)
        val policyJson = ExecutionProjection.json.encodeToString(AgentProfilePolicy.serializer(), policy)
        val fingerprint = computeSpecFingerprint(spec, policy)
        val existing = snap.assignments.values.firstOrNull { it.originOperationId == spec.operationId.value }
        if (existing != null) {
            verifyDuplicateSpecMatches(existing, spec, fingerprint)
            return Triple(existing, decodePolicy(existing), true)
        }
        verifyLaunchBudget(parent, snap, spec.autoLaunch)
        val authJson = spec.authorizationJson ?: authorizationFactory?.invoke(parent.treeId, spec, policy)
        val handle = HandleNormalizer.normalize(spec.preferredHandle ?: spec.displayName, snap.activeHandles())
        val effectiveSpec = if (authJson != spec.authorizationJson) spec.copy(authorizationJson = authJson) else spec
        val creation = runtime.sessionTree.createChild(
            CreateChildRequest(
                operationId = spec.operationId, parentId = spec.parentSessionId,
                options = buildChildSessionOptions(effectiveSpec, handle, policy),
                contribution = { child ->
                    val cid = "asg:${child.sessionId.value}"
                    val reqId = effectiveSpec.initialRequestId ?: ExecutionRecovery.defaultRequestId(cid, "a1")
                    buildCreationBatch(effectiveSpec, child.treeId, child.sessionId, cid, handle, policyJson, fingerprint, "a1", reqId)
                },
            ),
        )
        val assignmentId = "asg:${creation.node.sessionId.value}"
        val record = snapshot(parent.treeId).assignments[assignmentId]
            ?: error("Assignment '$assignmentId' missing after atomic createChild.")
        return Triple(record, policy, creation.duplicate)
    }

    private fun verifyDuplicateSpecMatches(existing: AssignmentRecord, spec: AssignmentSpec, fingerprint: String) {
        val matches = if (existing.specFingerprint != null) {
            existing.specFingerprint == fingerprint
        } else {
            existing.parentSessionId == spec.parentSessionId.value && existing.mode == spec.mode &&
                existing.displayName == spec.displayName && existing.preset == spec.preset &&
                existing.brief == spec.brief && existing.initialPrompt == spec.initialPrompt &&
                existing.deliveryNamespace == spec.deliveryNamespace
        }
        if (!matches) {
            throw IllegalStateException("Operation '${spec.operationId.value}' already exists with different assignment parameters.")
        }
    }

    private fun computeSpecFingerprint(spec: AssignmentSpec, policy: AgentProfilePolicy): String {
        val canonicalPolicy = policy.copy(
            allowedTools = LinkedHashSet(policy.allowedTools.sorted()),
            deniedTools = LinkedHashSet(policy.deniedTools.sorted()),
        )
        val canonicalPolicyJson = ExecutionProjection.json.encodeToString(AgentProfilePolicy.serializer(), canonicalPolicy)
        val o = spec.sessionOptions
        val fp = CanonicalSpecFingerprint(
            parentSessionId = spec.parentSessionId.value, parentTurnId = spec.parentTurnId?.value,
            mode = spec.mode.name, displayName = spec.displayName, preferredHandle = spec.preferredHandle,
            preset = spec.preset.name, brief = spec.brief, initialPrompt = spec.initialPrompt,
            label = spec.label, workspaceId = spec.workspaceId, deliveryNamespace = spec.deliveryNamespace,
            policyJson = canonicalPolicyJson, authorizationJson = spec.authorizationJson,
            autoLaunch = spec.autoLaunch, initialRequestId = spec.initialRequestId,
            optionSessionId = o.sessionId?.value, optionAlias = o.alias, optionWorkspaceId = o.workspaceId,
            optionScene = o.scene, optionInstructions = o.instructions, optionApproval = o.approvalPolicy?.name,
            optionTitle = o.title, optionModelProviderId = o.model?.providerId,
            optionModelId = o.model?.modelId, optionModelVariant = o.model?.variant,
            optionResets = o.reset.map { it.name }.sorted(),
        )
        return ExecutionProjection.json.encodeToString(CanonicalSpecFingerprint.serializer(), fp)
    }

    private suspend fun assignmentLock(assignmentId: String): Mutex =
        mutex.withLock { assignmentMutexes.getOrPut(assignmentId) { Mutex() } }

    private suspend fun isLiveInMemory(treeId: TreeId, assignmentId: String): Boolean =
        mutex.withLock { liveRuns[treeId to assignmentId]?.job?.isCompleted == false }

    private suspend fun verifyLaunchBudget(
        parent: cc.noharry.agent.session.SessionNode,
        snap: ExecutionSnapshot,
        autoLaunch: Boolean,
    ) {
        val resources = runtime.executionSupervisor.resources(parent.sessionId)
        val effectiveMaxDepth = minOf(config.maxDepth, resources.maxDepth)
        require(parent.depth + 1 <= effectiveMaxDepth) {
            "Child depth ${parent.depth + 1} exceeds maxDepth=$effectiveMaxDepth."
        }
        if (autoLaunch) {
            val maxConcurrent = minOf(config.maxConcurrentChildren, resources.maxConcurrentChildTurns)
            val activeCount = maxOf(snap.activeChildrenCount(), resources.runningChildTurns)
            require(activeCount < maxConcurrent) { "Active child executions ($activeCount) reached limit=$maxConcurrent." }
        }
    }

    /** Adopts an existing child session (e.g. legacy 1.0.2 board member) into durable [ExecutionSnapshot]. */
    suspend fun adoptPersistentSession(
        treeId: TreeId,
        parentSessionId: SessionId,
        childSessionId: SessionId,
        handle: String,
        displayName: String,
        preset: cc.noharry.agent.kit.subagent.AgentPreset,
        policy: AgentProfilePolicy,
        deliveryNamespace: String = ExecutionNamespaces.EXECUTION,
    ): AssignmentRecord? {
        val assignmentId = "asg:${childSessionId.value}"
        snapshot(treeId).assignments[assignmentId]?.let { return it }
        val policyJson = ExecutionProjection.json.encodeToString(AgentProfilePolicy.serializer(), policy)
        val payload = ExecutionProjection.json.encodeToString(
            AssignmentCreatedPayload.serializer(),
            AssignmentCreatedPayload(
                assignmentId = assignmentId, treeId = treeId.value, parentSessionId = parentSessionId.value,
                childSessionId = childSessionId.value, mode = ExecutionMode.PERSISTENT, handle = handle,
                displayName = displayName, preset = preset, deliveryNamespace = deliveryNamespace, policyJson = policyJson,
            ),
        )
        extensions.commit(
            treeId,
            ExtensionBatch(
                operationId = OperationId("exec:adopt:$assignmentId"),
                events = listOf(ExtensionWrite(ExecutionNamespaces.STREAM, ExecutionNamespaces.EXECUTION, ExecutionNamespaces.EVENT_ASSIGNMENT_CREATED, payload)),
            ),
        )
        return snapshot(treeId).assignments[assignmentId]
    }

    /** Launches a follow-up attempt on an existing persistent assignment (used by Swarm wakes or multi-turn workers). */
    suspend fun launchAttempt(
        treeId: TreeId,
        assignmentId: String,
        attemptId: String,
        requestId: String,
        prompt: String,
        bindingOverride: TurnExecutionBinding? = null,
        policyOverride: AgentProfilePolicy? = null,
        onFinished: (suspend (AssignmentResult) -> Unit)? = null,
    ): Boolean {
        require(attemptId.isNotBlank() && ':' !in attemptId) { "attemptId '$attemptId' must be non-blank and contain no ':'." }
        val job = assignmentLock(assignmentId).withLock {
            if (fenced || mutex.withLock { assignmentId in cancellingAssignments }) return@withLock null
            val record = snapshot(treeId).assignments[assignmentId] ?: return@withLock null
            if (record.state == AssignmentState.CANCELLED || isLiveInMemory(treeId, assignmentId)) return@withLock null
            require(attemptId !in record.settledAttemptIds) {
                "Attempt '$attemptId' on assignment '$assignmentId' is already settled and cannot be reused."
            }
            val priorOwner = record.usedRequestIds[requestId]
            require(priorOwner == null || priorOwner == attemptId) {
                "requestId '$requestId' was already used by attempt '$priorOwner' on assignment '$assignmentId'."
            }
            val alreadyRecorded = record.state == AssignmentState.RUNNING && record.activeAttemptId == attemptId
            if (alreadyRecorded && record.activeRequestId != requestId) return@withLock null
            val updated = if (alreadyRecorded) {
                record
            } else {
                val payload = ExecutionProjection.json.encodeToString(
                    AttemptStartedPayload.serializer(),
                    AttemptStartedPayload(assignmentId, attemptId, requestId, prompt.take(200)),
                )
                val batch = ExtensionBatch(
                    operationId = OperationId("exec:start:$assignmentId:$attemptId"),
                    events = listOf(ExtensionWrite(ExecutionNamespaces.STREAM, ExecutionNamespaces.EXECUTION, ExecutionNamespaces.EVENT_ATTEMPT_STARTED, payload)),
                )
                val commit = extensions.commit(treeId, batch)
                if (commit !is CommitResult.Committed && commit !is CommitResult.Duplicate) return@withLock null
                snapshot(treeId).assignments[assignmentId] ?: record
            }
            prepareTrackedAttempt(treeId, updated, policyOverride ?: decodePolicy(updated), attemptId, requestId, prompt, null, bindingOverride, onFinished)
        } ?: return false
        job.start()
        return true
    }

    /** Durably records an explicit worker report so both live settlement and crash recovery preserve summary & board seq. */
    suspend fun recordExplicitReport(
        treeId: TreeId,
        assignmentId: String,
        attemptId: String,
        summary: String,
        boardMessageSeq: Long? = null,
    ) {
        require(attemptId.isNotBlank() && ':' !in attemptId) { "attemptId '$attemptId' must be non-blank and contain no ':'." }
        val payload = ExecutionProjection.json.encodeToString(
            ExplicitReportPayload.serializer(),
            ExplicitReportPayload(assignmentId, attemptId, summary, boardMessageSeq),
        )
        val commit = extensions.commit(
            treeId,
            ExtensionBatch(
                operationId = OperationId("exec:report:$assignmentId:$attemptId"),
                events = listOf(ExtensionWrite(ExecutionNamespaces.STREAM, ExecutionNamespaces.EXECUTION, ExecutionNamespaces.EVENT_EXPLICIT_REPORT, payload)),
            ),
        )
        if (commit !is CommitResult.Committed && commit !is CommitResult.Duplicate) {
            throw IllegalStateException("Failed to persist explicit report for '$assignmentId' attempt '$attemptId': $commit")
        }
        mutex.withLock { explicitSettlements[assignmentId to attemptId] = ExplicitSettlement(summary, boardMessageSeq) }
    }

    /** Awaits completion of [assignmentId] (live or recovered), returning its authoritative [AssignmentResult]. */
    suspend fun awaitAssignment(treeId: TreeId, assignmentId: String, timeoutMillis: Long? = null): AssignmentResult? {
        val live = mutex.withLock { liveRuns[treeId to assignmentId] }
        if (live != null) {
            return if (timeoutMillis != null) withTimeoutOrNull(timeoutMillis) { live.settled.await() } else live.settled.await()
        }
        val current = snapshot(treeId).assignments[assignmentId] ?: return null
        if (current.state == AssignmentState.CANCELLED) return cancelledResultFor(current)
        if (current.latestResult != null && !current.isActive) return current.latestResult
        recoverTree(treeId)
        val after = snapshot(treeId).assignments[assignmentId] ?: return null
        if (after.state == AssignmentState.CANCELLED) return cancelledResultFor(after)
        if (after.latestResult != null && !after.isActive) return after.latestResult
        return mutex.withLock { liveRuns[treeId to assignmentId] }?.let { run ->
            if (timeoutMillis != null) withTimeoutOrNull(timeoutMillis) { run.settled.await() } else run.settled.await()
        }
    }

    private fun cancelledResultFor(record: AssignmentRecord): AssignmentResult = AssignmentResult(
        assignmentId = record.assignmentId, attemptId = record.activeAttemptId ?: "a0",
        childSessionId = record.childSessionId, status = AssignmentResultStatus.CANCELLED,
        errorCode = "CANCELLED", errorMessage = record.cancelReason ?: "Assignment cancelled.",
        settledAtEpochMillis = record.updatedAtEpochMillis,
    )

    /**
     * Atomically claims a settled assignment's durable delivery work item (scoped to [expectedAttemptId]
     * when supplied) returning a typed [DeliveryClaimOutcome] distinguishing missing work from commit failures.
     */
    suspend fun claimDeliveryForConsumptionResult(
        treeId: TreeId,
        assignmentId: String,
        claimant: String,
        claimToken: String,
        expectedAttemptId: String? = null,
    ): DeliveryClaimOutcome {
        if (expectedAttemptId != null) {
            require(expectedAttemptId.isNotBlank() && ':' !in expectedAttemptId) {
                "expectedAttemptId '$expectedAttemptId' must be non-blank and contain no ':'."
            }
        }
        val record = snapshot(treeId).assignments[assignmentId] ?: return DeliveryClaimOutcome.NoPendingDelivery
        if (record.state == AssignmentState.CANCELLED) return DeliveryClaimOutcome.NoPendingDelivery
        val didStr = expectedAttemptId?.let { "del:$assignmentId:$it" } ?: record.deliveryId ?: return DeliveryClaimOutcome.NoPendingDelivery
        if (expectedAttemptId != null && didStr !in record.unconsumedResults && record.deliveryId != didStr) {
            return DeliveryClaimOutcome.NoPendingDelivery
        }
        val did = DeliveryId(didStr)
        val stream = ExecutionNamespaces.deliveryStreamFor(record.deliveryNamespace)
        val work = extensions.pendingWork(treeId, stream).firstOrNull { it.deliveryId == did }
            ?: return DeliveryClaimOutcome.NoPendingDelivery
        val mutation = WorkMutation.Claim(
            deliveryId = did, claimToken = claimToken, claimedBy = claimant,
            takeover = work.status == WorkStatus.CLAIMED, expectedPreviousToken = work.claimToken,
        )
        return when (val res = extensions.commit(treeId, ExtensionBatch(OperationId("exec:claim:$didStr:$claimToken"), work = listOf(mutation)))) {
            is CommitResult.Committed, is CommitResult.Duplicate -> {
                val ackPayload = ExecutionProjection.json.encodeToString(
                    AssignmentConsumedPayload.serializer(),
                    AssignmentConsumedPayload(assignmentId, didStr),
                )
                DeliveryClaimOutcome.Claimed(DeliveryClaim(assignmentId, did, claimToken, record.deliveryNamespace, stream, ackPayload))
            }
            CommitResult.StoreBusy -> DeliveryClaimOutcome.Failed("STORE_BUSY", "Delivery claim for '$didStr' encountered StoreBusy.")
            is CommitResult.Conflict -> DeliveryClaimOutcome.Failed("CLAIM_CONFLICT", res.reason)
            is CommitResult.StaleEpoch -> DeliveryClaimOutcome.Failed("STALE_EPOCH", "Stale tree epoch ${res.currentEpoch} claiming '$didStr'.")
            is CommitResult.Corrupt -> DeliveryClaimOutcome.Failed("STORE_CORRUPT", res.reason)
        }
    }

    /** Convenience wrapper returning the [DeliveryClaim] when claimed or `null` otherwise. */
    suspend fun claimDeliveryForConsumption(
        treeId: TreeId,
        assignmentId: String,
        claimant: String,
        claimToken: String,
        expectedAttemptId: String? = null,
    ): DeliveryClaim? = (claimDeliveryForConsumptionResult(treeId, assignmentId, claimant, claimToken, expectedAttemptId) as? DeliveryClaimOutcome.Claimed)?.claim

    /** Delivers a live steering message to an active child assignment directly owned by [parentSessionId]. */
    suspend fun steerAssignment(treeId: TreeId, parentSessionId: SessionId, assignmentId: String, message: String): SteerResult {
        val record = snapshot(treeId).assignments[assignmentId] ?: return SteerResult.NOT_RUNNING
        if (record.parentSessionId != parentSessionId.value || record.state == AssignmentState.CANCELLED) {
            return SteerResult.NOT_RUNNING
        }
        val handle = mutex.withLock { liveRuns[treeId to assignmentId]?.handle } ?: return SteerResult.NOT_RUNNING
        return runCatching { handle.steer(TurnInput.text(message)) }.getOrDefault(SteerResult.NOT_RUNNING)
    }

    /** Permanently cancels an assignment, closing its child subtree and cancelling all pending delivery work. */
    suspend fun cancelAssignment(treeId: TreeId, assignmentId: String, reason: String = "Cancelled"): Boolean {
        var postLockNotify: AssignmentRecord? = null
        var deferredCompletion: AttemptCompletion? = null
        val cancelled = try {
            cancelLock(assignmentId).withLock {
                val initial = snapshot(treeId).assignments[assignmentId] ?: return@withLock false
                if (initial.state == AssignmentState.CANCELLED) {
                    try { runtime.sessionTree.closeSubtree(SessionId(initial.childSessionId), reason) } catch (_: NoSuchElementException) {}
                    return@withLock true
                }
                val live = assignmentLock(assignmentId).withLock {
                    mutex.withLock { cancellingAssignments += assignmentId; liveRuns[treeId to assignmentId] }
                }
                var cancellationCommitted = false
                try {
                    try { runtime.sessionTree.closeSubtree(SessionId(initial.childSessionId), reason) } catch (_: NoSuchElementException) {}
                    live?.job?.start()
                    live?.job?.join()
                    val committed = assignmentLock(assignmentId).withLock {
                        val latest = snapshot(treeId).assignments[assignmentId] ?: initial
                        persistCancellationLocked(treeId, latest, reason)
                    }
                    if (!committed) return@withLock false
                    cancellationCommitted = true
                    if (live != null) withContext(NonCancellable) {
                        detachLive(live)
                        live.settled.complete(cancelledResultFor(live.record, reason))
                    }
                    postLockNotify = runCatching { snapshot(treeId).assignments[assignmentId] }.getOrNull()
                        ?: initial.copy(state = AssignmentState.CANCELLED, cancelReason = reason)
                    true
                } finally {
                    deferredCompletion = withContext(NonCancellable) {
                        finishCancellation(assignmentId, live, cancellationCommitted)
                    }
                }
            }
        } finally {
            deferredCompletion?.let { withContext(NonCancellable) { it.deliver(listener) } }
        }
        postLockNotify?.let { notifyUpdated(treeId, it) }
        return cancelled
    }

    private suspend fun cancelLock(assignmentId: String): Mutex =
        mutex.withLock { cancelMutexes.getOrPut(assignmentId) { Mutex() } }

    private fun cancelledResultFor(record: AssignmentRecord, reason: String): AssignmentResult = AssignmentResult(
        assignmentId = record.assignmentId, attemptId = record.activeAttemptId ?: "a0",
        childSessionId = record.childSessionId, status = AssignmentResultStatus.CANCELLED,
        errorCode = "CANCELLED", errorMessage = reason, settledAtEpochMillis = clock(),
    )

    private suspend fun finishCancellation(
        assignmentId: String,
        live: LiveAttempt?,
        cancellationCommitted: Boolean,
    ): AttemptCompletion? = assignmentLock(assignmentId).withLock {
        try {
            if (cancellationCommitted || live == null) return@withLock null
            live.deferredOutcome?.let { return@withLock settleLiveLocked(live, it) }
            if (live.job?.isCompleted != true) return@withLock null
            // A lazy runner cancelled before its body ran has no finalizer to release waiters.
            detachLive(live)
            val interrupted = AssignmentResult(
                assignmentId, live.attemptId, live.childSessionId.value,
                status = AssignmentResultStatus.INTERRUPTED, errorCode = "CANCEL_ABORTED",
                errorMessage = "Cancellation did not complete after runner termination.",
                settledAtEpochMillis = clock(),
            )
            AttemptCompletion(live, interrupted, null)
        } finally {
            mutex.withLock { cancellingAssignments -= assignmentId }
        }
    }

    /** Reads the projected [ExecutionSnapshot] of [treeId] purely over Ring-1 `ScopedExtensions`. */
    suspend fun snapshot(treeId: TreeId): ExecutionSnapshot {
        val records = extensions.readExecutionRecords(treeId)
        val consumedIds = hashSetOf<String>()
        for (ns in namespaces) {
            val stream = ExecutionNamespaces.deliveryStreamFor(ns)
            extensions.listWork(treeId, stream, setOf(WorkStatus.CONSUMED, WorkStatus.COMPLETED))
                .forEach { consumedIds += it.deliveryId.value }
        }
        return ExecutionProjection.project(treeId, records, consumedIds)
    }

    /** Lists assignments in [treeId], optionally including read-only migrated `1.0.2` legacy subagent records. */
    suspend fun listAssignments(
        treeId: TreeId,
        parentSessionId: SessionId? = null,
        includeLegacy: Boolean = false,
    ): List<AssignmentRecord> {
        val snap = snapshot(treeId)
        val native = if (parentSessionId != null) snap.forParent(parentSessionId) else snap.assignments.values.toList()
        if (!includeLegacy) return native
        val anchor = parentSessionId ?: SessionId(treeId.value)
        val entries = loadAllJournalEntries(anchor)
        val legacy = ExecutionProjection.projectLegacySubagents(treeId, anchor, entries)
        val nativeChildIds = native.mapTo(hashSetOf()) { it.childSessionId }
        return native + legacy.filter { it.childSessionId !in nativeChildIds }
    }

    /** Recovers orphaned/completed assignments in [treeId] after restart solely via Ring-1 `TurnOutcomeReader`. */
    suspend fun recoverTree(treeId: TreeId) {
        if (fenced) return
        val treeLock = mutex.withLock { launchMutexes.getOrPut(treeId) { Mutex() } }
        val pendingNotifications = mutableListOf<Pair<AssignmentRecord, AssignmentResult>>()
        val jobs = treeLock.withLock {
            if (fenced) return@withLock emptyList<Job>()
            val snap = snapshot(treeId)
            val relaunches = ExecutionRecovery.inspectAndReconcile(
                runtime = runtime, treeId = treeId, snapshot = snap,
                isLiveInMemory = { id -> mutex.withLock { id in cancellingAssignments || liveRuns[treeId to id]?.job?.isCompleted == false } },
                settleRecovered = { a, attemptId, res ->
                    val (ok, notifyRec) = commitSettlementRaw(treeId, a, attemptId, res)
                    if (notifyRec != null) pendingNotifications += notifyRec to res
                    ok
                },
                cancelRecovered = { a, reason -> persistCancellation(treeId, a, reason) },
                nowMillis = clock,
            )
            relaunches.mapNotNull { plan ->
                if (fenced || isLiveInMemory(treeId, plan.assignment.assignmentId)) null
                else prepareTrackedAttempt(treeId, plan.assignment, decodePolicy(plan.assignment), plan.attemptId, plan.requestId, plan.prompt, null, null)
            }
        }
        jobs.forEach { it.start() }
        for ((rec, res) in pendingNotifications) {
            listener?.notifySettlement(treeId, rec, res)
        }
    }

    /** Suspends background assignment runners cleanly (e.g. mobile backgrounding or server shutdown). */
    suspend fun suspendAll() {
        fenced = true
        val runs = mutex.withLock { liveRuns.values.toList() }
        runs.forEach { runCatching { it.handle?.interrupt() } }
        runs.forEach { runCatching { it.job?.join() } }
    }

    suspend fun resumeAll(trees: Collection<TreeId> = emptyList()) {
        fenced = false
        for (t in trees) recoverTree(t)
    }

    suspend fun shutdown() {
        suspendAll()
        mutex.withLock { liveRuns.clear(); explicitSettlements.clear() }
    }

    private suspend fun startTrackedAttempt(
        treeId: TreeId,
        record: AssignmentRecord,
        policy: AgentProfilePolicy,
        attemptId: String,
        requestId: String,
        prompt: String,
        parentTurnId: cc.noharry.agent.session.TurnId?,
        bindingOverride: TurnExecutionBinding?,
        onFinished: (suspend (AssignmentResult) -> Unit)? = null,
        bindingFactoryOverride: ChildExecutionBindingFactory? = null,
    ) {
        prepareTrackedAttempt(treeId, record, policy, attemptId, requestId, prompt, parentTurnId, bindingOverride, onFinished, bindingFactoryOverride)?.start()
    }

    private suspend fun prepareTrackedAttempt(
        treeId: TreeId,
        record: AssignmentRecord,
        policy: AgentProfilePolicy,
        attemptId: String,
        requestId: String,
        prompt: String,
        parentTurnId: cc.noharry.agent.session.TurnId?,
        bindingOverride: TurnExecutionBinding?,
        onFinished: (suspend (AssignmentResult) -> Unit)? = null,
        bindingFactoryOverride: ChildExecutionBindingFactory? = null,
    ): Job? {
        val live = LiveAttempt(treeId, record, attemptId, onFinished)
        val job = scope.launch(start = CoroutineStart.LAZY) {
            executeAndSettleAttempt(live, policy, prompt, parentTurnId, bindingOverride, bindingFactoryOverride, requestId)
        }
        job.invokeOnCompletion { live.admitted.complete(false) }
        live.job = job
        val installed = mutex.withLock {
            val key = treeId to record.assignmentId
            if (fenced || record.assignmentId in cancellingAssignments || liveRuns[key]?.job?.isCompleted == false) {
                job.cancel(); false
            } else {
                liveRuns[key] = live; true
            }
        }
        return if (installed) job else null
    }

    private suspend fun executeAndSettleAttempt(
        live: LiveAttempt,
        policy: AgentProfilePolicy,
        prompt: String,
        parentTurnId: cc.noharry.agent.session.TurnId?,
        bindingOverride: TurnExecutionBinding?,
        bindingFactoryOverride: ChildExecutionBindingFactory?,
        requestId: String,
    ) {
        var turnResult: TurnResult? = null
        var failure: Throwable? = null
        try {
            val req = ChildBindingRequest(live.treeId, live.record, live.attemptId, requestId, policy, parentTurnId)
            val baseBinding = bindingOverride ?: (bindingFactoryOverride ?: bindingFactory)?.buildBinding(req)
            val effectiveBinding = baseBinding ?: TurnExecutionBinding()
            val mergedAccess = (effectiveBinding.toolAccess ?: ToolAccess.All).intersect(policy.toToolAccess())
            val session = runtime.openSession(live.childSessionId)
            val binding = if (baseBinding != null &&
                hostEnforcesPolicyInBinding &&
                baseBinding.requestId == requestId &&
                (baseBinding.toolAccess ?: ToolAccess.All) == mergedAccess
            ) {
                baseBinding
            } else {
                val evaluator = wrapWildcardPolicyEvaluator(policy, effectiveBinding, session)
                effectiveBinding.copy(toolAccess = mergedAccess, toolPolicyEvaluator = evaluator, requestId = requestId)
            }
            val handle = session.startTurn(TurnInput.text(prompt), TurnOptions(userReachable = false), binding)
            live.handle = handle
            live.admitted.complete(true)
            if (fenced) runCatching { handle.interrupt() }
            turnResult = handle.await()
        } catch (c: CancellationException) {
            failure = c
        } catch (t: Throwable) {
            failure = t
        } finally {
            live.admitted.complete(false)
            finalizeLiveAttempt(live, requestId, turnResult, failure)
        }
    }

    private suspend fun finalizeLiveAttempt(
        live: LiveAttempt,
        requestId: String,
        turnResult: TurnResult?,
        failure: Throwable?,
    ) = withContext(NonCancellable) {
        val outcome = runCatching { buildSettledResult(live, live.record, requestId, turnResult, failure) }.getOrElse { err ->
            AssignmentResult(
                live.assignmentId, live.attemptId, live.record.childSessionId,
                status = AssignmentResultStatus.FAILED, errorCode = "SETTLEMENT_BUILD_FAILED",
                errorMessage = err.message, settledAtEpochMillis = clock(),
            )
        }
        // Cancellation registers under this same lock. Either it owns the outcome, or it will
        // observe a detached runner and cannot join the job invoking the settlement listener.
        val completion = assignmentLock(live.assignmentId).withLock {
            if (mutex.withLock { live.assignmentId in cancellingAssignments }) {
                live.deferredOutcome = outcome
                null
            } else {
                settleLiveLocked(live, outcome)
            }
        }
        completion?.deliver(listener)
    }

    private suspend fun settleLiveLocked(live: LiveAttempt, outcome: AssignmentResult): AttemptCompletion {
        val persisted = runCatching { commitSettlementLocked(live.treeId, live.record, live.attemptId, outcome) }
        detachLive(live)
        val (committed, updated) = persisted.getOrNull() ?: (false to null)
        val result = if (committed) outcome else outcome.copy(
            status = AssignmentResultStatus.FAILED, errorCode = "SETTLEMENT_PERSIST_FAILED",
            errorMessage = persisted.exceptionOrNull()?.message ?: "Settlement commit rejected.",
        )
        return AttemptCompletion(live, result, updated)
    }

    private suspend fun detachLive(live: LiveAttempt) {
        mutex.withLock {
            val key = live.treeId to live.assignmentId
            if (liveRuns[key] === live) liveRuns.remove(key)
            explicitSettlements.remove(live.assignmentId to live.attemptId)
        }
    }

    private suspend fun wrapWildcardPolicyEvaluator(
        policy: AgentProfilePolicy,
        binding: TurnExecutionBinding,
        session: cc.noharry.agent.session.AgentSession,
    ): ToolPolicyEvaluator? {
        if (!policy.hasWildcardRules()) return binding.toolPolicyEvaluator
        val base = binding.toolPolicyEvaluator
        val effectiveApproval = strictestApproval(binding.approvalPolicy, session.snapshot().summary.approvalPolicy)
        val wildcardPolicy = wildcardOnlyPolicy(policy)
        return ToolPolicyEvaluator { toolName, risk, trust, args, providerId ->
            if (!matchesWildcardPolicySafely(wildcardPolicy, toolName, providerId)) {
                return@ToolPolicyEvaluator ToolPolicyDecision.Deny(
                    "Tool '$toolName' (provider '$providerId') is not permitted by profile wildcard policy.",
                    "TOOL_NOT_ALLOWED",
                )
            }
            if (base != null) base.evaluate(toolName, risk, trust, args, providerId)
            else evaluateStandaloneApproval(toolName, risk, trust, effectiveApproval)
        }
    }

    /** Exact rules are enforced by Ring-1 `ToolAccess` on exact `ToolId`; evaluate empty & wildcard rules fail-closed here. */
    private fun wildcardOnlyPolicy(policy: AgentProfilePolicy): AgentProfilePolicy {
        val keepAllow = policy.allowedTools.any { '*' in it } || (policy.restrictToAllowedTools && policy.allowedTools.isEmpty())
        return policy.copy(
            allowedTools = if (keepAllow) policy.allowedTools else emptySet(),
            restrictToAllowedTools = if (keepAllow) policy.restrictToAllowedTools else false,
            deniedTools = policy.deniedTools.filterTo(LinkedHashSet()) { '*' in it },
        )
    }

    private fun matchesWildcardPolicySafely(
        policy: AgentProfilePolicy,
        toolName: String,
        providerId: String,
    ): Boolean {
        val rawFull = toolName.lowercase()
        val rawPid = providerId.lowercase()
        val full = rawFull.trim()
        val pid = rawPid.trim()
        val candidates = linkedSetOf(full)
        if (rawPid.isNotEmpty() && rawFull.startsWith("${rawPid}__") && rawFull.length > rawPid.length + 2) {
            rawFull.removePrefix("${rawPid}__").trim().takeIf(String::isNotEmpty)?.let(candidates::add)
        }
        if (pid.isNotEmpty() && full.startsWith("${pid}__") && full.length > pid.length + 2) {
            full.removePrefix("${pid}__").trim().takeIf(String::isNotEmpty)?.let(candidates::add)
        }
        return candidates.all { cand -> policy.matchesTool(pid, cand) }
    }

    private fun strictestApproval(a: cc.noharry.agent.ApprovalPolicy?, b: cc.noharry.agent.ApprovalPolicy?): cc.noharry.agent.ApprovalPolicy =
        listOfNotNull(a, b).minByOrNull {
            when (it) {
                cc.noharry.agent.ApprovalPolicy.DENY_ALL -> 0
                cc.noharry.agent.ApprovalPolicy.ASK -> 1
                cc.noharry.agent.ApprovalPolicy.REMEMBER -> 2
                cc.noharry.agent.ApprovalPolicy.APPROVE_ALL -> 3
            }
        } ?: cc.noharry.agent.ApprovalPolicy.DENY_ALL

    private fun evaluateStandaloneApproval(
        toolName: String,
        risk: RuntimeEffectKind,
        trust: ToolExecutionTrustLevel,
        approval: cc.noharry.agent.ApprovalPolicy,
    ): ToolPolicyDecision = when {
        approval == cc.noharry.agent.ApprovalPolicy.DENY_ALL && risk != RuntimeEffectKind.READ_ONLY ->
            ToolPolicyDecision.Deny("Approval policy DENY_ALL blocks non-read-only tool '$toolName'.", "PERMISSION_DENIED")
        trust == ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY && (risk == RuntimeEffectKind.READ_ONLY || approval == cc.noharry.agent.ApprovalPolicy.APPROVE_ALL) ->
            ToolPolicyDecision.Allow
        else -> ToolPolicyDecision.Ask("Tool '$toolName' requires approval.")
    }

    private suspend fun buildSettledResult(
        live: LiveAttempt,
        record: AssignmentRecord,
        requestId: String,
        turnResult: TurnResult?,
        failure: Throwable?,
    ): AssignmentResult {
        val explicit = mutex.withLock { explicitSettlements[live.assignmentId to live.attemptId] }
        val admittedTurnId = live.handle?.id
        if (admittedTurnId != null) {
            val lookup = runCatching { runtime.turnOutcomes.resolveRequest(live.childSessionId, requestId) }.getOrNull()
            if (lookup is TurnLookup.Finished && lookup.outcome.turnId == admittedTurnId) {
                return ExecutionRecovery.outcomeToAssignmentResult(
                    record, live.attemptId, lookup.outcome, clock(), explicit?.summary, explicit?.boardMessageSeq,
                )
            }
        }
        if (turnResult != null) {
            val text = turnResult.finalResponse.trim()
            val summary = explicit?.summary?.trim().orEmpty()
            val status = when (turnResult.status) {
                TurnStatus.COMPLETED -> if (summary.isNotBlank() || text.isNotBlank() || explicit?.boardMessageSeq != null) {
                    AssignmentResultStatus.SUCCEEDED
                } else AssignmentResultStatus.MISSING_RESULT
                TurnStatus.WAITING_FOR_ANSWER -> AssignmentResultStatus.MISSING_RESULT
                TurnStatus.INTERRUPTED -> AssignmentResultStatus.INTERRUPTED
                TurnStatus.FAILED -> AssignmentResultStatus.FAILED
            }
            return AssignmentResult(
                assignmentId = record.assignmentId, attemptId = live.attemptId, childSessionId = record.childSessionId,
                turnId = turnResult.turnId.value, status = status, summary = summary.ifBlank { text },
                finalResponse = turnResult.finalResponse, errorCode = turnResult.error?.code,
                errorMessage = turnResult.error?.message, usage = AssignmentUsage.from(turnResult.usage),
                boardMessageSeq = explicit?.boardMessageSeq,
                missingResultReason = if (status == AssignmentResultStatus.MISSING_RESULT) "Child finished with empty output." else null,
                settledAtEpochMillis = clock(),
            )
        }
        val isCancel = failure is CancellationException
        return AssignmentResult(
            assignmentId = record.assignmentId, attemptId = live.attemptId, childSessionId = record.childSessionId,
            status = if (isCancel) AssignmentResultStatus.INTERRUPTED else AssignmentResultStatus.FAILED,
            completionOrigin = if (isCancel) CompletionOrigin.INTERRUPTED.name else CompletionOrigin.FAILED.name,
            errorCode = if (isCancel) "INTERRUPTED" else "CHILD_EXECUTION_ERROR",
            errorMessage = failure?.message ?: failure?.let { it::class.simpleName } ?: "Child execution failed.",
            settledAtEpochMillis = clock(),
        )
    }

    private suspend fun commitSettlementRaw(
        treeId: TreeId,
        record: AssignmentRecord,
        attemptId: String,
        result: AssignmentResult,
    ): Pair<Boolean, AssignmentRecord?> = assignmentLock(record.assignmentId).withLock {
        if (mutex.withLock { record.assignmentId in cancellingAssignments }) return@withLock false to null
        commitSettlementLocked(treeId, record, attemptId, result)
    }

    private suspend fun commitSettlementLocked(
        treeId: TreeId,
        record: AssignmentRecord,
        attemptId: String,
        result: AssignmentResult,
    ): Pair<Boolean, AssignmentRecord?> {
        if (snapshot(treeId).assignments[record.assignmentId]?.state == AssignmentState.CANCELLED) return false to null
        val deliveryId = DeliveryId("del:${record.assignmentId}:$attemptId")
        val deliveryStream = ExecutionNamespaces.deliveryStreamFor(record.deliveryNamespace)
        val settledJson = ExecutionProjection.json.encodeToString(AssignmentSettledPayload.serializer(), AssignmentSettledPayload(result, deliveryId.value))
        val resultJson = ExecutionProjection.json.encodeToString(AssignmentResult.serializer(), result)
        val batch = ExtensionBatch(
            operationId = OperationId("exec:settle:${record.assignmentId}:$attemptId"),
            durability = ExtensionDurability.BARRIER,
            events = listOf(ExtensionWrite(ExecutionNamespaces.STREAM, ExecutionNamespaces.EXECUTION, ExecutionNamespaces.EVENT_ASSIGNMENT_SETTLED, settledJson)),
            work = listOf(WorkMutation.Enqueue(deliveryId, deliveryStream, ExecutionNamespaces.WORK_KIND_RESULT, resultJson)),
        )
        return when (extensions.commit(treeId, batch)) {
            is CommitResult.Committed -> {
                val notifyRec = runCatching { snapshot(treeId).assignments[record.assignmentId] }.getOrNull()
                    ?: optimisticSettledRecord(record, attemptId, result, deliveryId.value)
                true to notifyRec
            }
            is CommitResult.Duplicate -> true to null
            else -> false to null
        }
    }

    private fun optimisticSettledRecord(
        record: AssignmentRecord,
        attemptId: String,
        result: AssignmentResult,
        deliveryId: String,
    ): AssignmentRecord = record.copy(
        state = AssignmentState.SETTLED, activeAttemptId = null, activeRequestId = null,
        latestResult = result, deliveryId = deliveryId,
        unconsumedResults = record.unconsumedResults + (deliveryId to result),
        settledAttemptIds = record.settledAttemptIds + attemptId,
        settledTurnIds = result.turnId?.let { record.settledTurnIds + it } ?: record.settledTurnIds,
        updatedAtEpochMillis = result.settledAtEpochMillis,
    )

    private suspend fun persistCancellation(treeId: TreeId, record: AssignmentRecord, reason: String): Boolean =
        assignmentLock(record.assignmentId).withLock {
            val latest = snapshot(treeId).assignments[record.assignmentId] ?: record
            persistCancellationLocked(treeId, latest, reason)
        }

    private suspend fun persistCancellationLocked(treeId: TreeId, record: AssignmentRecord, reason: String): Boolean {
        if (record.state == AssignmentState.CANCELLED) return true
        val stream = ExecutionNamespaces.deliveryStreamFor(record.deliveryNamespace)
        val prefix = "del:${record.assignmentId}:"
        val workCancels = extensions.pendingWork(treeId, stream)
            .filter {
                val id = it.deliveryId.value
                id == record.deliveryId || (id.startsWith(prefix) && ':' !in id.removePrefix(prefix))
            }
            .map { WorkMutation.Cancel(it.deliveryId, reason) }
        val payload = ExecutionProjection.json.encodeToString(
            AssignmentCancelledPayload.serializer(),
            AssignmentCancelledPayload(record.assignmentId, reason),
        )
        val res = extensions.commit(
            treeId,
            ExtensionBatch(
                operationId = OperationId("exec:cancel:${record.assignmentId}"),
                events = listOf(ExtensionWrite(ExecutionNamespaces.STREAM, ExecutionNamespaces.EXECUTION, ExecutionNamespaces.EVENT_ASSIGNMENT_CANCELLED, payload)),
                work = workCancels,
            ),
        )
        return res is CommitResult.Committed || res is CommitResult.Duplicate
    }

    private fun buildChildSessionOptions(spec: AssignmentSpec, handle: String, policy: AgentProfilePolicy): SessionOptions =
        spec.sessionOptions.copy(
            workspaceId = spec.workspaceId ?: spec.sessionOptions.workspaceId,
            title = spec.sessionOptions.title ?: spec.label ?: spec.displayName,
            instructions = spec.sessionOptions.instructions ?: policy.instructions.ifBlank { null },
        )

    private fun buildCreationBatch(
        spec: AssignmentSpec,
        treeId: TreeId,
        childId: SessionId,
        assignmentId: String,
        handle: String,
        policyJson: String,
        specFingerprint: String,
        attemptId: String,
        requestId: String,
    ): ExtensionBatch {
        val createdJson = ExecutionProjection.json.encodeToString(
            AssignmentCreatedPayload.serializer(),
            AssignmentCreatedPayload(
                assignmentId = assignmentId, treeId = treeId.value, parentSessionId = spec.parentSessionId.value,
                childSessionId = childId.value, mode = spec.mode, handle = handle, displayName = spec.displayName,
                preset = spec.preset, label = spec.label, workspaceId = spec.workspaceId, brief = spec.brief,
                initialPrompt = spec.initialPrompt, deliveryNamespace = spec.deliveryNamespace,
                policyJson = policyJson, authorizationJson = spec.authorizationJson,
                originOperationId = spec.operationId.value, specFingerprint = specFingerprint,
            ),
        )
        val events = buildList {
            add(ExtensionWrite(ExecutionNamespaces.STREAM, ExecutionNamespaces.EXECUTION, ExecutionNamespaces.EVENT_ASSIGNMENT_CREATED, createdJson))
            if (spec.autoLaunch) {
                val startJson = ExecutionProjection.json.encodeToString(
                    AttemptStartedPayload.serializer(),
                    AttemptStartedPayload(assignmentId, attemptId, requestId, spec.initialPrompt.take(200)),
                )
                add(ExtensionWrite(ExecutionNamespaces.STREAM, ExecutionNamespaces.EXECUTION, ExecutionNamespaces.EVENT_ATTEMPT_STARTED, startJson))
            }
        }
        return ExtensionBatch(OperationId("exec:create:$assignmentId"), events = events)
    }

    private suspend fun loadAllJournalEntries(sessionId: SessionId): List<cc.noharry.agent.session.JournalEntry> {
        val all = mutableListOf<cc.noharry.agent.session.JournalEntry>()
        var after = 0L
        while (true) {
            val page = runtime.executionJournal.read(sessionId, afterSeq = after, limit = 500)
            all += page.entries
            if (!page.hasMore || page.nextAfterSeq <= after) break
            after = page.nextAfterSeq
        }
        return all
    }

    private fun decodePolicy(record: AssignmentRecord): AgentProfilePolicy =
        record.policyJson?.let { runCatching { ExecutionProjection.json.decodeFromString(AgentProfilePolicy.serializer(), it) }.getOrNull() }
            ?: AgentPresets.forPreset(record.preset)

    private suspend fun notifyUpdated(treeId: TreeId, record: AssignmentRecord) {
        runCatching { listener?.onAssignmentUpdated(treeId, record) }
    }
}
