@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.ItemStatus
import cc.noharry.agent.SteerResult
import cc.noharry.agent.TurnError
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnOptions
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.runtime.session.KernelEvent
import cc.noharry.agent.runtime.session.RuntimeScopedExtensions
import cc.noharry.agent.runtime.session.SessionDirectory
import cc.noharry.agent.runtime.session.SessionEventCodec
import cc.noharry.agent.runtime.session.SessionTurnStarter
import cc.noharry.agent.runtime.session.TreeCommitHelpers
import cc.noharry.agent.runtime.session.TreeCommitRequest
import cc.noharry.agent.runtime.session.TreeCoordinator
import cc.noharry.agent.runtime.session.TreeLifecycleCoordinator
import cc.noharry.agent.runtime.session.TreePin
import cc.noharry.agent.runtime.session.TreePinResult
import cc.noharry.agent.runtime.session.TreeTurnCounts
import cc.noharry.agent.runtime.session.computeLegacyRequiredCounts
import cc.noharry.agent.runtime.tools.OperationReconciler
import cc.noharry.agent.runtime.tools.ProviderConcurrencyLimiter
import cc.noharry.agent.runtime.tools.RequiredToolProviderException
import cc.noharry.agent.runtime.tools.ToolDispatcher
import cc.noharry.agent.runtime.tools.ToolInitTimeoutException
import cc.noharry.agent.session.CapacityExhaustedException
import cc.noharry.agent.session.CompletionHook
import cc.noharry.agent.session.CompletionOrigin
import cc.noharry.agent.session.ConsumptionReceipt
import cc.noharry.agent.session.SessionCursor
import cc.noharry.agent.session.SessionEvent
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionSteerOptions
import cc.noharry.agent.session.ToolOutcomeEvent
import cc.noharry.agent.session.ToolOutcomeListener
import cc.noharry.agent.session.TurnEvent
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnHandle
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnLifecycleHook
import cc.noharry.agent.session.TurnLifecycleOutcome
import cc.noharry.agent.session.TurnResult
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.RuntimeCommitStatus
import cc.noharry.agent.spi.ToolExecutionTrustLevel
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.reliability.RuntimeCompletionOutcome
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.PendingEvent
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.SummaryPatch
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.WorkChange
import cc.noharry.agent.store.WorkStatus
import cc.noharry.agent.store.WorkTransitionReducer
import kotlin.coroutines.CoroutineContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext

/** Coroutine context marker installed inside turn execution & hooks to prevent self-await deadlocks. */
internal class CurrentTurnExecution(val sessionId: SessionId, val turnId: TurnId) : CoroutineContext.Element {
    override val key: CoroutineContext.Key<CurrentTurnExecution> get() = Key
    companion object Key : CoroutineContext.Key<CurrentTurnExecution>
}

/**
 * Pure-coroutine Ring-1 turn coordinator scheduling per-session turns over [TreeCoordinator] with
 * atomic admission, FIFO queuing, persistent monotonic IDs, deterministic idempotency receipts,
 * child concurrency guardrails, per-turn [TurnExecutionBinding], and `NonCancellable` lifecycle hooks.
 */
internal class TurnEngine(
    private val coordinator: TreeCoordinator,
    private val directory: SessionDirectory,
    private val lifecycle: TreeLifecycleCoordinator,
    private val defaultModelClient: ModelClient,
    private val defaultToolDispatcher: ToolDispatcher,
    private val promptAssembler: PromptAssembler,
    private val scope: CoroutineScope,
    private val defaultCompletionHooks: List<CompletionHook> = emptyList(),
    private val defaultApprovalPolicy: ApprovalPolicy = ApprovalPolicy.ASK,
    private val defaultBudget: TurnBudget = TurnBudget(),
    private val modelLimiter: ProviderConcurrencyLimiter = ProviderConcurrencyLimiter(),
    private val defaultLifecycleHook: TurnLifecycleHook? = null,
    private val maxConcurrentSubagents: Int = RuntimeConfig.DEFAULT_MAX_CONCURRENT_SUBAGENTS,
) : SessionTurnStarter {
    private val turnsMutex = Mutex()
    private val queues = hashMapOf<SessionId, SessionTurnQueue>()
    private val executor = TurnEffectExecutor(
        coordinator, directory, promptAssembler, modelLimiter, ::commitEvents, ::emitBoth, ::commitEventsWithReceipts,
    )

    override suspend fun startTurn(
        sessionId: SessionId,
        treeId: TreeId,
        input: TurnInput,
        options: TurnOptions,
        binding: TurnExecutionBinding?,
    ): TurnHandle {
        val record = directory.resolveSummaryRecord(sessionId)
        val pin = acquirePinOrThrow(treeId)
        return try {
            admitWithPin(sessionId, treeId, record.parentSessionId != null, pin, input, options, binding)
        } catch (t: Throwable) {
            withContext(NonCancellable) { pin.release() }
            throw t
        }
    }

    suspend fun isSessionActive(sessionId: SessionId): Boolean =
        turnsMutex.withLock { queues[sessionId]?.isActive() == true }

    suspend fun isTurnActive(sessionId: SessionId, turnId: TurnId): Boolean =
        turnsMutex.withLock { queues[sessionId]?.activeTurnIds()?.contains(turnId) == true }

    suspend fun activeTurnIdForRequest(sessionId: SessionId, requestId: String): TurnId? = turnsMutex.withLock {
        val q = queues[sessionId] ?: return@withLock null
        q.activeTurns().firstOrNull { it.requestId == requestId }?.turnId
    }

    suspend fun treeResourceCounts(treeId: TreeId): TreeTurnCounts = turnsMutex.withLock {
        var running = 0
        var runningChildren = 0
        var reserved = 0
        var queued = 0
        for (q in queues.values) {
            if (q.treeId != treeId) continue
            val r = q.running
            if (r != null) {
                if (r.admissionReady.isCompleted) {
                    running++
                    if (q.isChild) runningChildren++
                } else {
                    reserved++
                }
            }
            queued += q.waiting.size
        }
        TreeTurnCounts(running, runningChildren, reserved, queued)
    }

    suspend fun activeChildSessionsInTree(treeId: TreeId): Set<SessionId> =
        turnsMutex.withLock { activeChildSessionsLocked(treeId) }

    suspend fun steerSession(sessionId: SessionId, input: TurnInput, options: SessionSteerOptions = SessionSteerOptions()): SteerResult {
        val running = turnsMutex.withLock { queues[sessionId]?.running } ?: return SteerResult.NOT_RUNNING
        return TurnQueueHelpers.enqueueSteer(running, input, options)
    }

    suspend fun requestInterruptSession(sessionId: SessionId, reason: String = "Session interrupted"): Boolean {
        val (running, dropped) = turnsMutex.withLock {
            val q = queues[sessionId] ?: return false
            val cancelled = q.waiting.toList()
            q.waiting.clear()
            q.running to cancelled
        }
        dropped.forEach { TurnQueueHelpers.cancelQueuedTurn(it, reason) }
        running?.interruptSignal?.complete(reason)
        return running != null || dropped.isNotEmpty()
    }

    suspend fun interruptSession(sessionId: SessionId, reason: String = "Session interrupted"): Boolean {
        val (running, dropped) = turnsMutex.withLock {
            val q = queues[sessionId] ?: return false
            val cancelled = q.waiting.toList()
            q.waiting.clear()
            q.running to cancelled
        }
        dropped.forEach { TurnQueueHelpers.cancelQueuedTurn(it, reason) }
        if (running == null) return dropped.isNotEmpty()
        running.interruptSignal.complete(reason)
        val self = currentCoroutineContext()[CurrentTurnExecution]
        if (self != null && (self.sessionId == sessionId || directory.isDescendantOf(sessionId, self.sessionId))) {
            if (!running.admissionReady.isCompleted) running.admissionReady.complete(false)
            return true
        }
        running.doneSignal.await()
        return true
    }

    suspend fun interruptAll(reason: String = "Runtime shutdown") {
        val (runningList, dropped) = turnsMutex.withLock {
            val runs = queues.values.mapNotNull { it.running }
            val waits = queues.values.flatMap { q -> q.waiting.toList().also { q.waiting.clear() } }
            runs to waits
        }
        dropped.forEach { TurnQueueHelpers.cancelQueuedTurn(it, reason) }
        runningList.forEach { it.interruptSignal.complete(reason) }
        runningList.forEach { it.doneSignal.await() }
    }

    private suspend fun admitWithPin(
        sessionId: SessionId,
        treeId: TreeId,
        isChild: Boolean,
        pin: TreePin,
        input: TurnInput,
        options: TurnOptions,
        binding: TurnExecutionBinding?,
    ): TurnHandle {
        val inputText = TurnAdmission.extractInputText(input)
        val outcome = lifecycle.withSessionAdmissionLock(sessionId) {
            admitLinearized(sessionId, treeId, isChild, pin, input, inputText, options, binding)
        }
        return when (outcome) {
            is LinearizedAdmission.Completed -> outcome.handle
            is LinearizedAdmission.Reused -> outcome.handle
            is LinearizedAdmission.Enqueued -> finishEnqueuedAdmission(sessionId, outcome.enqueued, binding)
        }
    }

    private sealed interface LinearizedAdmission {
        data class Completed(val handle: TurnHandle) : LinearizedAdmission
        data class Reused(val handle: TurnHandle) : LinearizedAdmission
        data class Enqueued(val enqueued: QueueAdmissionOutcome.Enqueued) : LinearizedAdmission
    }

    private suspend fun admitLinearized(
        sessionId: SessionId,
        treeId: TreeId,
        isChild: Boolean,
        pin: TreePin,
        input: TurnInput,
        inputText: String,
        options: TurnOptions,
        binding: TurnExecutionBinding?,
    ): LinearizedAdmission = lifecycle.withTreeLock(treeId) {
        if (lifecycle.isAncestorOrSelfClosed(treeId, sessionId)) {
            throw IllegalStateException("Session '${sessionId.value}' (or an ancestor) is closed and cannot accept new turns.")
        }
        repeat(4) {
            val inMemoryTurns = turnsMutex.withLock { queues[sessionId]?.activeTurns().orEmpty() }
            val plan = TurnAdmission.inspectPersisted(coordinator, pin, treeId, sessionId, options, binding, inputText, input.shown, inMemoryTurns)
            if (plan is PersistedAdmissionPlan.AlreadyCompleted) {
                val liveSame = turnsMutex.withLock { queues[sessionId]?.activeTurns()?.firstOrNull { it.turnId == plan.turnId } }
                if (liveSame != null) {
                    withContext(NonCancellable) { pin.release() }
                    return@withTreeLock LinearizedAdmission.Reused(liveSame.handle)
                }
                val projected = directory.project(sessionId)
                withContext(NonCancellable) { pin.release() }
                return@withTreeLock LinearizedAdmission.Completed(
                    TurnAdmission.buildCompletedReplayHandle(scope, sessionId, plan.turnId, projected, plan.finished, coordinator.redactor, plan.legacyRequiredCounts),
                )
            }
            val admit = plan as PersistedAdmissionPlan.Admit
            val outcome = tryAdmitUnderTurnsMutex(sessionId, treeId, isChild, pin, input, options, binding, admit, inMemoryTurns)
            if (outcome != null) return@withTreeLock outcome
        }
        throw IllegalStateException("Failed to linearize turn admission for session '${sessionId.value}' after retries.")
    }

    private suspend fun tryAdmitUnderTurnsMutex(
        sessionId: SessionId,
        treeId: TreeId,
        isChild: Boolean,
        pin: TreePin,
        input: TurnInput,
        options: TurnOptions,
        binding: TurnExecutionBinding?,
        admit: PersistedAdmissionPlan.Admit,
        seenInMemory: List<ActiveTurn>,
    ): LinearizedAdmission? {
        val qOutcome = turnsMutex.withLock {
            val existing = queues[sessionId]
            val currentActive = existing?.activeTurns().orEmpty()
            // If an active turn we observed exited the queue before we locked turnsMutex, re-inspect persisted history.
            if (seenInMemory.any { it.turnId == admit.turnId } && currentActive.none { it.turnId == admit.turnId }) {
                return@withLock null
            }
            if (isChild && (existing == null || !existing.isActive()) && activeChildSessionsLocked(treeId).size >= maxConcurrentSubagents) {
                throw CapacityExhaustedException("Maximum concurrent subagents ($maxConcurrentSubagents) exceeded for tree '${treeId.value}'.")
            }
            val q = existing ?: SessionTurnQueue(treeId, isChild).also { queues[sessionId] = it }
            TurnQueueHelpers.admitIntoQueue(q, sessionId, treeId, pin, input, options, binding, admit, scope)
        } ?: return null
        return when (qOutcome) {
            is QueueAdmissionOutcome.Reused -> { withContext(NonCancellable) { pin.release() }; LinearizedAdmission.Reused(qOutcome.handle) }
            is QueueAdmissionOutcome.Enqueued -> LinearizedAdmission.Enqueued(qOutcome)
        }
    }

    private suspend fun finishEnqueuedAdmission(
        sessionId: SessionId,
        enqueued: QueueAdmissionOutcome.Enqueued,
        binding: TurnExecutionBinding?,
    ): TurnHandle {
        enqueued.superseded.forEach { TurnQueueHelpers.cancelQueuedTurn(it, "Superseded by newer turn") }
        val handle = enqueued.queued.active.handle
        try {
            withContext(CurrentTurnExecution(sessionId, handle.id)) {
                notifyTurnAdmitted(sessionId, handle, binding?.turnLifecycleHook)
            }
        } catch (cancelled: CancellationException) {
            withContext(NonCancellable) { rollbackUnstartedAdmittedTurn(sessionId, enqueued.queued, enqueued.startImmediately) }
            throw cancelled
        }
        val interruptedBeforeStart = enqueued.queued.active.interruptSignal.isCompleted
        val admitted = if (interruptedBeforeStart) false else enqueued.queued.admissionReady.complete(true)
        if (!admitted) {
            withContext(NonCancellable) { rollbackUnstartedAdmittedTurn(sessionId, enqueued.queued, enqueued.startImmediately) }
        } else if (enqueued.startImmediately) {
            scope.launch { runSessionQueue(sessionId, enqueued.queued) }
        }
        return handle
    }

    private suspend fun rollbackUnstartedAdmittedTurn(sessionId: SessionId, queued: QueuedTurn, startImmediately: Boolean) {
        var handledByRunner = false
        val promoted = turnsMutex.withLock {
            val q = queues[sessionId] ?: return@withLock null
            when {
                startImmediately && q.running === queued.active -> {
                    val next = q.waiting.removeFirstOrNull()
                    if (next != null) { q.running = next.active; next } else { q.running = null; queues.remove(sessionId); null }
                }
                !startImmediately && q.running === queued.active -> {
                    handledByRunner = true
                    null
                }
                else -> {
                    q.waiting.removeAll { it === queued }
                    if (!q.isActive()) queues.remove(sessionId)
                    null
                }
            }
        }
        if (handledByRunner) {
            queued.admissionReady.complete(false)
            queued.active.doneSignal.await()
            return
        }
        TurnQueueHelpers.cancelQueuedTurn(queued, "Turn admission cancelled", code = "CANCELLED")
        if (promoted != null) scope.launch { runSessionQueue(sessionId, promoted) }
    }

    private suspend fun notifyTurnAdmitted(sessionId: SessionId, handle: TurnHandle, perTurnHook: TurnLifecycleHook?) {
        safeOnTurnAdmitted(defaultLifecycleHook, sessionId, handle)
        if (perTurnHook != null && perTurnHook !== defaultLifecycleHook) {
            safeOnTurnAdmitted(perTurnHook, sessionId, handle)
        }
    }

    private suspend fun safeOnTurnAdmitted(hook: TurnLifecycleHook?, sessionId: SessionId, handle: TurnHandle) {
        if (hook == null) return
        try {
            hook.onTurnAdmitted(sessionId, handle)
        } catch (c: CancellationException) {
            throw c
        } catch (_: Throwable) {
            // Host admission hook failures must not prevent a queued turn from starting.
        }
    }

    private fun activeChildSessionsLocked(treeId: TreeId): Set<SessionId> =
        queues.entries.filter { (_, q) -> q.treeId == treeId && q.isChild && q.isActive() }.mapTo(hashSetOf()) { it.key }

    private suspend fun runSessionQueue(sessionId: SessionId, first: QueuedTurn) {
        var current: QueuedTurn? = first
        while (current != null) {
            val finished = current
            var completedResult: TurnResult? = null
            var unexpectedError: Throwable? = null
            val ran = try { finished.admissionReady.await() } catch (_: CancellationException) { false }
            if (ran) {
                try { completedResult = executeTurn(finished) } catch (error: Throwable) { unexpectedError = error } finally {
                    withContext(NonCancellable) {
                        TurnQueueHelpers.rejectRemainingSteers(finished.active)
                        finished.active.committedSteers.close()
                        finished.pin.release()
                    }
                }
            }
            current = withContext(NonCancellable) {
                turnsMutex.withLock {
                    val q = queues[sessionId] ?: return@withLock null
                    val next = q.waiting.removeFirstOrNull()
                    if (next != null) { q.running = next.active; next } else { q.running = null; queues.remove(sessionId); null }
                }
            }
            withContext(NonCancellable) {
                if (ran) {
                    finished.active.doneSignal.complete(Unit)
                    if (unexpectedError != null) {
                        runCatching {
                            TurnQueueHelpers.handleUnexpectedFailure(finished.sessionId, finished.active.turnId, unexpectedError, finished.active.handle, coordinator, ::emitBoth)
                        }
                    } else if (completedResult != null) {
                        finished.active.handle.complete(completedResult)
                    }
                } else {
                    TurnQueueHelpers.cancelQueuedTurn(finished, "Turn admission cancelled", code = "CANCELLED")
                }
            }
        }
    }

    private suspend fun executeTurn(queued: QueuedTurn): TurnResult {
        val perTurnHook = queued.binding?.turnLifecycleHook
        val hooks = buildList {
            defaultLifecycleHook?.let(::add)
            if (perTurnHook != null && perTurnHook !== defaultLifecycleHook) add(perTurnHook)
        }
        val interactive = queued.options.userReachable ?: true
        val turnId = queued.active.turnId
        var outcome = TurnLifecycleOutcome(TurnStatus.INTERRUPTED)
        val enteredHooks = mutableListOf<TurnLifecycleHook>()
        return withContext(CurrentTurnExecution(queued.sessionId, turnId)) {
            try {
                for (hook in hooks) {
                    hook.beforeTurn(queued.sessionId, turnId, interactive)
                    enteredHooks += hook
                }
                runTurnBody(queued).also { outcome = TurnLifecycleOutcome(it.status, it.error, it.completion) }
            } catch (cancelled: CancellationException) {
                outcome = TurnLifecycleOutcome(TurnStatus.INTERRUPTED, TurnError("CANCELLED", coordinator.redactor.redactHostView(cancelled.message ?: "Turn cancelled"), true))
                throw cancelled
            } catch (t: Throwable) {
                outcome = TurnLifecycleOutcome(TurnStatus.FAILED, TurnError("TURN_INTERNAL_ERROR", coordinator.redactor.redactHostView(t.message ?: t::class.simpleName ?: "Error"), false))
                throw t
            } finally {
                withContext(NonCancellable) { enteredHooks.asReversed().forEach { runCatching { it.afterTurn(queued.sessionId, turnId, outcome) } } }
            }
        }
    }

    private suspend fun runTurnBody(queued: QueuedTurn): TurnResult {
        TurnRepair.repairIfNeeded(queued.treeId, queued.sessionId, queued.pin, coordinator)
        val genesis = directory.readSessionGenesis(queued.sessionId)
        val budget = defaultBudget.copy(
            maxRounds = queued.binding?.maxRounds ?: defaultBudget.maxRounds,
            maxToolCalls = queued.binding?.maxToolCallsPerTurn ?: defaultBudget.maxToolCalls,
        )
        val deadline = TurnAdmission.resolveEffectiveDeadline(coordinator.nowMillis(), queued.binding, defaultBudget.wallClockTimeoutMillis)
        var state = TurnState(
            queued.sessionId, queued.treeId, queued.active.turnId, queued.plan.spanId,
            approvalPolicy = TurnAdmission.resolveEffectiveApprovalPolicy(
                queued.options.approvalPolicy,
                genesis?.approvalPolicy,
                defaultApprovalPolicy,
                queued.binding?.approvalPolicy,
            ),
            budget = budget, deadlineEpochMillis = deadline,
        )
        val exec = try {
            buildExecContext(queued, genesis, deadline)
        } catch (err: RequiredToolProviderException) {
            return failBeforeStartIfOpen(state, queued, "MCP_INIT_FAILED", err.message ?: "Required tool provider unavailable.")
        } catch (err: ToolInitTimeoutException) {
            return failBeforeStartIfOpen(state, queued, RuntimeErrorCode.MODEL_LOOP_TIMEOUT.wireCode, err.message ?: "Turn deadline expired.")
        }
        val startOutcome = lifecycle.withTreeLock(queued.treeId) {
            if (queued.active.interruptSignal.isCompleted || lifecycle.isAncestorOrSelfClosed(queued.treeId, queued.sessionId)) null
            else commitStartDecision(state, TurnAdmission.extractInputText(queued.input), queued.input.shown, queued.binding?.requestId, queued.plan, exec)
        } ?: return earlyInterruptedResult(queued)
        if (!startOutcome.second) return replayCommittedDuplicateStart(queued, state)
        val startDecision = startOutcome.first
        emitBoth(queued.sessionId, queued.active.handle, TurnEvent.TurnStarted(queued.sessionId, queued.active.turnId))
        state = startDecision.nextState
        val steerCommitter = TurnQueueHelpers.launchSteerCommitter(scope, state, exec, ::commitWithOpId)
        return try {
            state = driveEffects(state, ArrayDeque(startDecision.effects), exec)
            TurnQueueHelpers.finalizeTurnResult(state, exec, directory, coordinator, ::emitBoth)
        } catch (err: Throwable) {
            withContext(NonCancellable) { persistAbnormalTurnClosure(state, err, exec) }
            throw err
        } finally {
            withContext(NonCancellable) { TurnQueueHelpers.stopSteerCommitter(queued.active, steerCommitter) }
        }
    }

    private suspend fun failBeforeStartIfOpen(state: TurnState, queued: QueuedTurn, code: String, message: String): TurnResult =
        lifecycle.withTreeLock(queued.treeId) {
            if (queued.active.interruptSignal.isCompleted || lifecycle.isAncestorOrSelfClosed(queued.treeId, queued.sessionId)) {
                earlyInterruptedResult(queued)
            } else {
                TurnQueueHelpers.failBeforeStart(state, queued, code, message, ::commitWithOpId, directory, coordinator, ::emitBoth)
            }
        }

    private suspend fun replayCommittedDuplicateStart(queued: QueuedTurn, state: TurnState): TurnResult {
        val events = coordinator.store.loadEvents(queued.treeId, StreamId.forSession(queued.sessionId)).map(SessionEventCodec::decode)
        val fin = events.filterIsInstance<KernelEvent.TurnFinished>().lastOrNull { it.turnId == state.turnId } ?: run {
            TurnRepair.repairIfNeeded(queued.treeId, queued.sessionId, queued.pin, coordinator)
            coordinator.store.loadEvents(queued.treeId, StreamId.forSession(queued.sessionId))
                .map(SessionEventCodec::decode).filterIsInstance<KernelEvent.TurnFinished>().lastOrNull { it.turnId == state.turnId }
                ?: KernelEvent.TurnFinished(state.turnId, state.spanId, TurnStatus.INTERRUPTED, "", TurnRepair.REASON_PROCESS_ENDED, "Turn interrupted", true)
        }
        val replay = TurnAdmission.buildCompletedReplayHandle(
            scope, queued.sessionId, state.turnId, directory.project(queued.sessionId),
            fin, coordinator.redactor, computeLegacyRequiredCounts(state.turnId, events),
        ).await()
        emitBoth(queued.sessionId, queued.active.handle, TurnEvent.TurnStarted(queued.sessionId, state.turnId))
        val terminal = if (replay.status == TurnStatus.FAILED && replay.error != null) TurnEvent.TurnFailed(state.turnId, replay.error) else TurnEvent.TurnCompleted(replay)
        emitBoth(queued.sessionId, queued.active.handle, terminal)
        return replay
    }

    private suspend fun earlyInterruptedResult(queued: QueuedTurn): TurnResult {
        val reason = if (queued.active.interruptSignal.isCompleted) queued.active.interruptSignal.await() else "Session closed before turn start"
        val err = TurnError("INTERRUPTED", coordinator.redactor.redactHostView(reason), recoverable = true)
        val result = TurnResult(queued.active.turnId, TurnStatus.INTERRUPTED, "", emptyList(), error = err)
        emitBoth(queued.sessionId, queued.active.handle, TurnEvent.TurnCompleted(result))
        return result
    }

    private suspend fun persistAbnormalTurnClosure(state: TurnState, err: Throwable, exec: TurnExecCtx) {
        val projected = runCatching { directory.project(state.sessionId) }.getOrNull() ?: return
        if (projected.activeTurnId != state.turnId) return
        val isCancelled = err is CancellationException
        val code = if (isCancelled) "CANCELLED" else "TURN_INTERNAL_ERROR"
        val fallback = if (isCancelled) "Turn cancelled" else "Error"
        val msg = coordinator.redactor.redactHostView(err.message ?: err::class.simpleName ?: fallback)
        for (open in projected.openToolCalls.values.filter { it.turnId == state.turnId }) {
            val json = """{"ok":false,"code":"$code","message":"Turn terminated before tool settled."}"""
            val commit = if (open.acting) RuntimeCommitStatus.UNKNOWN.name else RuntimeCommitStatus.NOT_COMMITTED.name
            val ev = KernelEvent.ToolResult(state.turnId, open.callId, open.tool, json, ItemStatus.FAILED, code, commit, open.providerId, open.operationId)
            runCatching { commitEvents(state, listOf(ev), DurabilityMode.NO_SYNC, exec) }
        }
        val status = if (isCancelled) TurnStatus.INTERRUPTED else TurnStatus.FAILED
        val summary = exec.reconciler.completionSummary(interrupted = isCancelled, failed = !isCancelled)
        val finished = KernelEvent.TurnFinished(
            state.turnId, state.spanId, status, "", errorCode = code, errorMessage = msg,
            recoverable = isCancelled, outcome = summary.outcome, unresolvedCodes = summary.unresolvedCodes,
            origin = if (isCancelled) CompletionOrigin.INTERRUPTED else CompletionOrigin.FAILED,
            requiredTotal = summary.requiredTotal, requiredSucceeded = summary.requiredSucceeded,
        )
        runCatching { commitEvents(state, listOf(finished), DurabilityMode.BARRIER_SYNC, exec) }
    }

    private suspend fun buildExecContext(queued: QueuedTurn, genesis: KernelEvent.SessionCreated?, deadlineEpochMillis: Long?): TurnExecCtx {
        val binding = queued.binding
        val dispatcher = resolveToolDispatcher(binding)
        dispatcher.ensureInitialized(queued.sessionId, queued.active.turnId, queued.plan.spanId, deadlineEpochMillis)
        val record = directory.resolveSummaryRecord(queued.sessionId)
        val prefix = promptAssembler.captureTurnStartPrefix(queued.sessionId, queued.active.turnId, genesis?.scene, record.workspaceId, genesis?.instructions, binding?.contextContributors)
        val hooks = binding?.completionHookFactory?.invoke() ?: defaultCompletionHooks
        val listeners = hooks.filterIsInstance<ToolOutcomeListener>() + listOfNotNull(binding?.toolOutcomeListener)
        val concurrency = binding?.providerConcurrency?.let { if (it == 1) ProviderConcurrencyDeclaration.serialized() else ProviderConcurrencyDeclaration.threadSafe(it) }
        return TurnExecCtx(
            queued.pin, queued.active, queued.active.handle, prefix, binding?.modelClient ?: defaultModelClient, concurrency,
            binding?.modelRef ?: queued.options.model ?: genesis?.model, binding?.reasoningEffort, dispatcher,
            binding?.toolPolicyEvaluator, binding?.compactionStrategy, binding?.maxHistoryChars,
            hooks, listeners, OperationReconciler(), queued.plan.baseOpSeq, binding?.toolAccess,
        )
    }

    private fun resolveToolDispatcher(binding: TurnExecutionBinding?): ToolDispatcher {
        val providers = binding?.toolProviders
        val trusts = binding?.providerTrustLevels.orEmpty()
        val requiredIds = binding?.requiredProviderIds.orEmpty()
        if (providers == null && trusts.isEmpty() && requiredIds.isEmpty()) return defaultToolDispatcher
        val defaultTrust = if (providers != null) ToolExecutionTrustLevel.UNTRUSTED_MCP else ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY
        return ToolDispatcher(providers ?: defaultToolDispatcher.configuredProviders(), modelLimiter, coordinator.nowMillis, trusts, defaultTrust, requiredIds)
    }

    private suspend fun commitStartDecision(
        state: TurnState,
        inputText: String,
        shown: String?,
        requestId: String?,
        plan: PersistedAdmissionPlan.Admit,
        exec: TurnExecCtx,
    ): Pair<TurnDecision, Boolean> {
        val decision = TurnStateMachine.decide(state, TurnCommand.Start(inputText, shown, requestId))
        if (decision.eventsToCommit.isEmpty()) return decision to true
        val opId = if (plan.idempotencyKey != null) {
            OperationId("k:turn-start:${state.sessionId.value}:${plan.idempotencyKey}")
        } else {
            OperationId("k:turn:${state.sessionId.value}:${state.turnId.value}:${state.spanId}:${exec.nextOpSeq()}")
        }
        val now = coordinator.nowMillis()
        val stream = StreamId.forSession(state.sessionId)
        val pending = decision.eventsToCommit.map { ev -> SessionEventCodec.encode(stream, ev, state.turnId, state.spanId, now, coordinator.redactor) }
        val res = submitCommitRaw(state, pending, decision.durability, exec, opId, if (plan.idempotencyKey != null) plan.inputDigest else null, now, emptyList())
        val (committed, _) = requireCommitOutcome(state, stream, res)
        return decision to committed
    }

    private suspend fun acquirePinOrThrow(treeId: TreeId): TreePin = when (val res = coordinator.acquirePin(treeId)) {
        is TreePinResult.Acquired -> res.pin
        is TreePinResult.Busy -> throw IllegalStateException("Tree '${treeId.value}' is busy (${res.holderHint}).")
        is TreePinResult.Deleted -> throw NoSuchElementException("Tree '${treeId.value}' was deleted.")
        is TreePinResult.Corrupt -> throw IllegalStateException("Tree '${treeId.value}' is corrupt: ${res.reason}")
    }

    private suspend fun driveEffects(initial: TurnState, effects: ArrayDeque<TurnEffect>, exec: TurnExecCtx): TurnState {
        var state = initial
        while (state.phase != TurnPhase.TERMINAL && effects.isNotEmpty()) {
            state = drainCommittedSteers(state, effects, exec)
            if (effects.isEmpty() || state.phase == TurnPhase.TERMINAL) break
            if (exec.active.interruptSignal.isCompleted) {
                val d = applyAndCommit(state, TurnCommand.InterruptRequested(exec.active.interruptSignal.await()), exec)
                state = d.nextState; effects.clear(); effects.addAll(d.effects); continue
            }
            val deadline = state.deadlineEpochMillis
            if (deadline != null && coordinator.nowMillis() >= deadline) {
                val d = applyAndCommit(state, TurnCommand.BudgetExceeded(RuntimeErrorCode.MODEL_LOOP_TIMEOUT.wireCode, "Turn deadline expired."), exec)
                state = d.nextState; effects.clear(); effects.addAll(d.effects); continue
            }
            val step = executor.interpret(state, effects.removeFirst(), exec) ?: continue
            if (step.command !is TurnCommand.SteerQueued) state = drainCommittedSteers(state, effects, exec)
            notifyDeniedApprovalIfNeeded(state, step.command, exec)
            val (d, rejectionCode) = applyAndCommitStep(state, step.command, exec)
            val postEvents = if (rejectionCode != null) rewriteRejectedPostEvents(step.postCommitEvents, rejectionCode) else step.postCommitEvents
            val postOutcomes = if (rejectionCode != null) rewriteRejectedOutcomes(step.postCommitOutcomes, rejectionCode) else step.postCommitOutcomes
            postEvents.forEach { emitBoth(state.sessionId, exec.handle, it) }
            postOutcomes.forEach { executor.notifyToolOutcome(exec, it) }
            state = d.nextState
            effects.addAll(d.effects)
        }
        return state
    }

    private suspend fun notifyDeniedApprovalIfNeeded(state: TurnState, cmd: TurnCommand, exec: TurnExecCtx) {
        if (cmd is TurnCommand.ApprovalResolved && !cmd.approved) {
            val pending = state.activeApproval ?: return
            executor.notifyToolOutcome(
                exec,
                ToolOutcomeEvent(
                    state.sessionId, state.turnId, state.round, pending.call.callId, pending.call.toolName, null, null,
                    pending.call.argumentsJson, cmd.reason ?: "Denied by user", ItemStatus.FAILED, "APPROVAL_DENIED", coordinator.nowMillis(),
                ),
            )
        }
    }

    private suspend fun drainCommittedSteers(initial: TurnState, effects: ArrayDeque<TurnEffect>, exec: TurnExecCtx): TurnState {
        var state = initial
        while (state.phase != TurnPhase.TERMINAL) {
            val steer = exec.active.committedSteers.tryReceive().getOrNull() ?: break
            val d = applyAndCommit(state, TurnCommand.SteerQueued(steer.requestId, steer.text, steer.answering, steer.shown, alreadyCommitted = true), exec)
            state = d.nextState
            if (d.effects.isNotEmpty()) { effects.removeAll { it is TurnEffect.AwaitAnswer }; effects.addAll(d.effects) }
        }
        return state
    }

    private suspend fun applyAndCommit(state: TurnState, cmd: TurnCommand, exec: TurnExecCtx): TurnDecision =
        applyAndCommitStep(state, cmd, exec).first

    private suspend fun applyAndCommitStep(state: TurnState, cmd: TurnCommand, exec: TurnExecCtx): Pair<TurnDecision, String?> {
        val decision = TurnStateMachine.decide(state, cmd)
        if (decision.eventsToCommit.isEmpty() && decision.consumptionReceipts.isEmpty()) return decision to null
        val receiptProvider = if (decision.consumptionReceipts.isNotEmpty()) receiptProviderId(cmd) else null
        if (decision.consumptionReceipts.isNotEmpty() && !receiptsMatchProviderScope(state.treeId, receiptProvider, decision.consumptionReceipts)) {
            recordReceiptReconciliation(exec, cmd, success = false, code = "INVALID_CONSUMPTION_RECEIPT")
            val downgraded = downgradeToolCommand(cmd, "INVALID_CONSUMPTION_RECEIPT")
            if (downgraded != null) return applyAndCommitStep(state, downgraded, exec).first to "INVALID_CONSUMPTION_RECEIPT"
        }
        val now = coordinator.nowMillis()
        val stream = StreamId.forSession(state.sessionId)
        val stampedEvents = stampFinishedCounts(decision.eventsToCommit, cmd, decision.consumptionReceipts, exec)
        val pending = stampedEvents.map { ev ->
            SessionEventCodec.encode(stream, ev, state.turnId, state.spanId, now, coordinator.redactor)
        }
        val (extraEvents, workChanges) = encodeConsumptionReceipts(state, decision.consumptionReceipts, now)
        val effDurability = if (workChanges.isNotEmpty()) DurabilityMode.BARRIER_SYNC else decision.durability
        val opId = OperationId("k:turn:${state.sessionId.value}:${state.turnId.value}:${state.spanId}:${exec.nextOpSeq()}")
        val res = submitCommitRaw(state, pending + extraEvents, effDurability, exec, opId, null, now, workChanges, receiptProvider?.let(::setOf))
        if (res is CommitResult.Conflict && workChanges.isNotEmpty()) {
            recordReceiptReconciliation(exec, cmd, success = false, code = "CONSUMPTION_CONFLICT")
            val downgraded = downgradeToolCommand(cmd, "CONSUMPTION_CONFLICT")
            if (downgraded != null) return applyAndCommitStep(state, downgraded, exec).first to "CONSUMPTION_CONFLICT"
        }
        val (committed, endSeq) = requireCommitOutcome(state, stream, res)
        if (decision.consumptionReceipts.isNotEmpty()) recordReceiptReconciliation(exec, cmd, success = true, code = null)
        if (committed) {
            TreeCommitHelpers.extractSynthesizedToolTurnEvents(pending, endSeq, coordinator.redactor)
                .forEach { exec.handle.publish(it) }
        }
        return decision to null
    }

    private fun receiptProviderId(cmd: TurnCommand): String? = when (cmd) {
        is TurnCommand.ToolCompleted -> cmd.providerId
        is TurnCommand.ToolBatchCompleted -> cmd.results.firstOrNull { it.consumptionReceipts.isNotEmpty() }?.providerId
        else -> null
    }

    private fun stampFinishedCounts(
        events: List<KernelEvent>,
        cmd: TurnCommand,
        receipts: List<ConsumptionReceipt>,
        exec: TurnExecCtx,
    ): List<KernelEvent> {
        if (events.none { it is KernelEvent.TurnFinished }) return events
        val reconciler = if (receipts.isNotEmpty()) {
            exec.reconciler.copy().also { applyReceiptReconciliation(it, cmd, success = true, code = null) }
        } else exec.reconciler
        return events.map { ev ->
            if (ev is KernelEvent.TurnFinished) {
                val summary = reconciler.completionSummary(interrupted = ev.status == TurnStatus.INTERRUPTED, failed = ev.status == TurnStatus.FAILED)
                val mergedUnresolved = if (ev.unresolvedCodes.isNotEmpty()) ev.unresolvedCodes else summary.unresolvedCodes
                ev.copy(
                    outcome = summary.outcome,
                    unresolvedCodes = mergedUnresolved,
                    requiredTotal = summary.requiredTotal,
                    requiredSucceeded = summary.requiredSucceeded,
                )
            } else ev
        }
    }

    private fun recordReceiptReconciliation(exec: TurnExecCtx, cmd: TurnCommand, success: Boolean, code: String?) =
        applyReceiptReconciliation(exec.reconciler, cmd, success, code)

    private fun applyReceiptReconciliation(reconciler: OperationReconciler, cmd: TurnCommand, success: Boolean, code: String?) {
        val items = when (cmd) {
            is TurnCommand.ToolCompleted -> listOf(cmd)
            is TurnCommand.ToolBatchCompleted -> cmd.results
            else -> emptyList()
        }
        for (c in items) {
            if (c.consumptionReceipts.isEmpty()) continue
            val opId = c.operationId ?: continue
            val pid = c.providerId ?: continue
            if (success && c.reconciledOperations.isNotEmpty()) {
                reconciler.applyResolutions(pid, c.reconciledOperations)
            }
            val commit = if (success) {
                c.commitStatus?.let { runCatching { RuntimeCommitStatus.valueOf(it) }.getOrNull() } ?: RuntimeCommitStatus.COMMITTED
            } else {
                RuntimeCommitStatus.NOT_COMMITTED
            }
            reconciler.recordOutcome(opId, pid, success, commit, code)
        }
    }

    private suspend fun receiptsMatchProviderScope(
        treeId: TreeId,
        providerId: String?,
        receipts: List<ConsumptionReceipt>,
    ): Boolean {
        if (providerId == null) return false
        val byId = coordinator.store.listWork(treeId, null, ALL_WORK_STATUSES).associateBy { it.deliveryId }
        val allowed = setOf(providerId)
        return receipts.all { r ->
            val target = byId[r.deliveryId]?.targetStreamId ?: return@all true
            WorkTransitionReducer.isPhysicalStreamInNamespaces(target, allowed)
        }
    }

    private fun downgradeToolCommand(cmd: TurnCommand, code: String): TurnCommand? {
        val json = rejectionJson(code)
        fun downgradeOne(c: TurnCommand.ToolCompleted): TurnCommand.ToolCompleted = c.copy(
            output = json, status = ItemStatus.FAILED, errorCode = code,
            commitStatus = RuntimeCommitStatus.NOT_COMMITTED.name, proposeTurnCompletion = false,
            proposedCompletionText = null, modelOutput = null, consumptionReceipts = emptyList(),
            reconciledOperations = emptyList(),
        )
        return when (cmd) {
            is TurnCommand.ToolCompleted -> downgradeOne(cmd)
            is TurnCommand.ToolBatchCompleted -> cmd.copy(results = cmd.results.map { if (it.consumptionReceipts.isNotEmpty()) downgradeOne(it) else it })
            else -> null
        }
    }

    private suspend fun commitEvents(state: TurnState, events: List<KernelEvent>, durability: DurabilityMode, exec: TurnExecCtx): Long =
        commitWithOpId(state, events, durability, exec, OperationId("k:turn:${state.sessionId.value}:${state.turnId.value}:${state.spanId}:${exec.nextOpSeq()}"), null)

    private suspend fun commitEventsWithReceipts(
        state: TurnState,
        events: List<KernelEvent>,
        receipts: List<ConsumptionReceipt>,
        providerId: String?,
        durability: DurabilityMode,
        exec: TurnExecCtx,
    ): Boolean {
        val now = coordinator.nowMillis()
        val stream = StreamId.forSession(state.sessionId)
        val pending = events.map { ev -> SessionEventCodec.encode(stream, ev, state.turnId, state.spanId, now, coordinator.redactor) }
        val (extraEvents, workChanges) = encodeConsumptionReceipts(state, receipts, now)
        val effDurability = if (workChanges.isNotEmpty()) DurabilityMode.BARRIER_SYNC else durability
        val opId = OperationId("k:turn:${state.sessionId.value}:${state.turnId.value}:${state.spanId}:${exec.nextOpSeq()}")
        val scope = if (workChanges.isNotEmpty()) providerId?.let(::setOf) else null
        val res = submitCommitRaw(state, pending + extraEvents, effDurability, exec, opId, null, now, workChanges, scope)
        if (res is CommitResult.Conflict && workChanges.isNotEmpty()) return false
        requireCommitOutcome(state, stream, res)
        return true
    }

    private fun encodeConsumptionReceipts(
        state: TurnState,
        receipts: List<ConsumptionReceipt>,
        now: Long,
    ): Pair<List<PendingEvent>, List<WorkChange>> {
        if (receipts.isEmpty()) return emptyList<PendingEvent>() to emptyList()
        val extraEvents = mutableListOf<PendingEvent>()
        val workChanges = mutableListOf<WorkChange>()
        for (r in receipts) {
            workChanges += WorkChange.Consume(r.deliveryId, r.claimToken, now)
            if (r.completeWork) workChanges += WorkChange.Complete(r.deliveryId, r.claimToken, now)
            for (ack in r.ackEvents) {
                extraEvents += SessionEventCodec.encode(
                    RuntimeScopedExtensions.physicalStream(ack.stream),
                    KernelEvent.Extension(ack.namespace, ack.eventType, ack.payloadJson),
                    state.turnId, state.spanId, now, coordinator.redactor,
                )
            }
        }
        return extraEvents to workChanges
    }

    private suspend fun commitWithOpId(
        state: TurnState,
        events: List<KernelEvent>,
        durability: DurabilityMode,
        exec: TurnExecCtx,
        opId: OperationId,
        inputDigest: String?,
    ): Long {
        val now = coordinator.nowMillis()
        val stream = StreamId.forSession(state.sessionId)
        val pending = events.map { ev -> SessionEventCodec.encode(stream, ev, state.turnId, state.spanId, now, coordinator.redactor) }
        val res = submitCommitRaw(state, pending, durability, exec, opId, inputDigest, now, emptyList())
        return requireCommitOutcome(state, stream, res).second
    }

    private suspend fun submitCommitRaw(
        state: TurnState,
        pending: List<PendingEvent>,
        durability: DurabilityMode,
        exec: TurnExecCtx,
        opId: OperationId,
        inputDigest: String?,
        now: Long,
        work: List<WorkChange>,
        allowedWorkNamespaces: Set<String>? = null,
    ): CommitResult {
        val req = TreeCommitRequest(
            opId, inputDigest, durability, pending, work = work,
            summaryPatch = SummaryPatch(sessionId = state.sessionId, updatedAtEpochMillis = now), epoch = exec.pin.epoch,
            allowedWorkNamespaces = allowedWorkNamespaces,
        )
        return coordinator.commit(state.treeId, req)
    }

    private fun requireCommitOutcome(state: TurnState, stream: StreamId, res: CommitResult): Pair<Boolean, Long> = when (res) {
        is CommitResult.Committed -> true to (res.assignedSeqs[stream] ?: 0L)
        is CommitResult.Duplicate -> false to (res.receipt.assignedSeqs[stream] ?: 0L)
        else -> throw IllegalStateException("Turn commit failed (${state.turnId.value}): $res")
    }

    private fun rewriteRejectedPostEvents(events: List<TurnEvent>, code: String): List<TurnEvent> {
        val json = rejectionJson(code)
        return events.map { ev ->
            if (ev is TurnEvent.ItemCompleted && ev.item is cc.noharry.agent.session.SessionItem.ToolCall) {
                TurnEvent.ItemCompleted(ev.item.copy(output = json, status = ItemStatus.FAILED))
            } else ev
        }
    }

    private fun rewriteRejectedOutcomes(outcomes: List<ToolOutcomeEvent>, code: String): List<ToolOutcomeEvent> {
        val json = rejectionJson(code)
        return outcomes.map { ev ->
            ev.copy(outputJson = json, status = ItemStatus.FAILED, errorCode = code)
        }
    }

    private fun rejectionJson(code: String): String =
        if (code == "INVALID_CONSUMPTION_RECEIPT") INVALID_RECEIPT_JSON else CONSUMPTION_CONFLICT_JSON

    companion object {
        private val ALL_WORK_STATUSES: Set<WorkStatus> = WorkStatus.entries.toSet()
        private const val CONSUMPTION_CONFLICT_JSON: String =
            """{"ok":false,"code":"CONSUMPTION_CONFLICT","message":"Work consumption receipt conflicted with current work state."}"""
        private const val INVALID_RECEIPT_JSON: String =
            """{"ok":false,"code":"INVALID_CONSUMPTION_RECEIPT","message":"Work consumption receipt targets a stream outside provider scope."}"""
    }

    private suspend fun emitBoth(sessionId: SessionId, handle: DefaultTurnHandle, event: TurnEvent) {
        handle.publish(event)
        val record = directory.resolveSummaryRecord(sessionId)
        coordinator.emitLive(record.treeId, SessionEvent.Turn(sessionId, SessionCursor(record.headSeq), coordinator.nowMillis(), event))
    }
}
