@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.ItemStatus
import cc.noharry.agent.NoticeKind
import cc.noharry.agent.runtime.tools.ProviderConcurrencyLimiter
import cc.noharry.agent.session.CompletionCheckContext
import cc.noharry.agent.session.CompletionDecision
import cc.noharry.agent.session.ConsumptionReceipt
import cc.noharry.agent.session.ItemId
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionItem
import cc.noharry.agent.session.ToolOutcomeEvent
import cc.noharry.agent.session.TurnEvent
import cc.noharry.agent.spi.RuntimeCommitStatus
import cc.noharry.agent.spi.ToolSource
import cc.noharry.agent.spi.model.ModelClientException
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.runtime.session.SessionDirectory
import cc.noharry.agent.runtime.session.TreeCoordinator
import cc.noharry.agent.runtime.session.KernelEvent
import cc.noharry.agent.runtime.tools.ToolDispatchRequest
import cc.noharry.agent.runtime.tools.ToolExecutionOutcome
import cc.noharry.agent.runtime.tools.ToolPreflight
import kotlin.concurrent.atomics.AtomicBoolean
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

/** Outcome of one interpreted [TurnEffect]: command to commit plus optional events emitted strictly after commit. */
internal data class InterpretResult(
    val command: TurnCommand,
    val postCommitEvents: List<TurnEvent> = emptyList(),
    val postCommitOutcomes: List<ToolOutcomeEvent> = emptyList(),
) {
    constructor(
        command: TurnCommand,
        postCommitEvent: TurnEvent?,
        postCommitOutcome: ToolOutcomeEvent? = null,
    ) : this(command, listOfNotNull(postCommitEvent), listOfNotNull(postCommitOutcome))
}

/** Side-effect interpreter for [TurnEngine] handling model streaming, tool dispatch, waits, and completion hooks. */
internal class TurnEffectExecutor(
    private val coordinator: TreeCoordinator,
    private val directory: SessionDirectory,
    private val promptAssembler: PromptAssembler,
    private val modelLimiter: ProviderConcurrencyLimiter,
    private val commitEvents: suspend (TurnState, List<KernelEvent>, DurabilityMode, TurnExecCtx) -> Long,
    private val emitBoth: suspend (SessionId, DefaultTurnHandle, TurnEvent) -> Unit,
    private val commitEventsWithReceipts: suspend (TurnState, List<KernelEvent>, List<ConsumptionReceipt>, String?, DurabilityMode, TurnExecCtx) -> Boolean = { s, evs, _, _, dur, ex ->
        commitEvents(s, evs, dur, ex); true
    },
) {
    private val waits = TurnWaitCoordinator(coordinator, emitBoth)
    private val batchExecutor = ToolBatchExecutor(this)
    private val modelRetrier = ModelAttemptRetrier()

    suspend fun interpret(state: TurnState, effect: TurnEffect, exec: TurnExecCtx): InterpretResult? = when (effect) {
        is TurnEffect.RunModelRound -> InterpretResult(runModelRound(state, effect.round, effect.forceAggressiveCompaction, exec))
        is TurnEffect.DispatchTool -> dispatchTool(state, effect, exec)
        is TurnEffect.DispatchToolBatch -> batchExecutor.dispatchBatch(state, effect.calls, exec)
        is TurnEffect.AwaitApproval -> InterpretResult(waits.awaitApproval(state, effect.approval, exec))
        is TurnEffect.AwaitAnswer -> InterpretResult(waits.awaitAnswer(state, effect.questionId, exec))
        is TurnEffect.EvaluateCompletionHooks -> InterpretResult(evaluateCompletionHooks(state, effect, exec))
        is TurnEffect.Finalize -> null
    }

    internal fun remainingMillis(state: TurnState): Long? = waits.remainingMillis(state)

    private suspend fun runModelRound(
        state: TurnState,
        round: Int,
        forceAggressiveCompaction: Boolean,
        exec: TurnExecCtx,
    ): TurnCommand {
        val remaining = waits.remainingMillis(state)
        if (remaining != null && remaining <= 0L) {
            return TurnCommand.BudgetExceeded(RuntimeErrorCode.MODEL_LOOP_TIMEOUT.wireCode, "Turn wall-clock budget expired before round $round.")
        }
        val initialProjected = directory.project(state.sessionId)
        val emittedBudgetNotice = maybeEmitBudgetReserveNotice(
            state,
            round,
            remaining,
            initialProjected.modelHistory.lastOrNull()?.role,
            exec,
        )
        val projected = if (emittedBudgetNotice) directory.project(state.sessionId) else initialProjected
        val workingHistory = projected.modelHistory
        val baseBudget = exec.maxHistoryCharsOverride ?: promptAssembler.maxHistoryChars
        val calibratedBudget = calibrateCharBudget(baseBudget, projected.lastObservedInputTokens, projected.lastObservedPromptChars)
        val roundBudget = if (forceAggressiveCompaction) (calibratedBudget / 2).coerceAtLeast(1) else calibratedBudget
        val assembled = promptAssembler.assembleDetailed(
            sessionId = state.sessionId, turnId = state.turnId, prefix = exec.prefix,
            // Challenge hints are persisted chronologically via NoticeRecorded.modelPromptHint
            // so they appear once at the challenged boundary without re-injecting on later rounds.
            history = workingHistory, challengeHints = emptyList(),
            tools = exec.toolDispatcher.modelTools(), modelRef = exec.modelRef,
            reasoningEffort = exec.reasoningEffort, compactionOverride = exec.compactionStrategy,
            budgetOverrideChars = roundBudget, forceCompact = forceAggressiveCompaction,
        )
        recordModelRequest(state, round, assembled, exec)
        val baseAttemptId = if (forceAggressiveCompaction) "${state.turnId.value}:r$round:compact" else "${state.turnId.value}:r$round"
        return modelRetrier.executeWithRetry(
            state = state,
            round = round,
            baseAttemptId = baseAttemptId,
            exec = exec,
            remainingMillis = waits::remainingMillis,
            commitRetryNotice = { notice -> commitEvents(state, listOf(notice), DurabilityMode.NO_SYNC, exec) },
        ) { attemptId ->
            val roundStartMs = coordinator.nowMillis()
            val bridge = TurnStreamBridge(
                turnId = state.turnId, attemptId = attemptId,
                redactor = coordinator.redactor, roundStartMillis = roundStartMs, nowMillis = coordinator.nowMillis,
            ) { ev -> emitBoth(state.sessionId, exec.handle, ev) }
            collectModelAttempt(state, assembled.request, bridge, roundStartMs, exec)
        }
    }

    private fun calibrateCharBudget(baseBudget: Int, lastInputTokens: Int?, lastPromptChars: Int?): Int {
        if (lastInputTokens == null || lastPromptChars == null) return baseBudget
        if (lastPromptChars < 6_000 || lastInputTokens < 2_000) return baseBudget
        val charsPerToken = lastPromptChars.toDouble() / lastInputTokens.toDouble()
        if (charsPerToken >= 2.6 || charsPerToken < 0.6) return baseBudget
        val scale = (charsPerToken / 3.5).coerceIn(0.45, 1.0)
        return (baseBudget * scale).toInt().coerceAtLeast(1)
    }

    private suspend fun recordModelRequest(state: TurnState, round: Int, assembled: AssembledPrompt, exec: TurnExecCtx) {
        val totalPromptChars = PromptAssembler.estimateChars(assembled.request.messages) +
            PromptAssembler.estimateToolChars(assembled.request.tools)
        val reqEvents = buildList<KernelEvent> {
            if (assembled.compacted) {
                add(
                    KernelEvent.CompactionCheckpoint(
                        turnId = state.turnId,
                        round = round,
                        mode = assembled.compactionMode ?: "COMPACTED",
                        messages = assembled.compactedHistory,
                        summaryChars = assembled.summaryChars,
                        beforeChars = assembled.beforeChars,
                        afterChars = assembled.afterChars,
                        summarizerUsage = assembled.summarizerUsage,
                    ),
                )
            }
            add(
                KernelEvent.ModelRequestRecorded(
                    turnId = state.turnId, round = round,
                    modelId = assembled.request.modelRef?.modelId, providerId = assembled.request.modelRef?.providerId,
                    headerDigest = assembled.headerDigest, compacted = assembled.compacted,
                    beforeMessages = assembled.beforeMessages, afterMessages = assembled.afterMessages,
                    summaryChars = assembled.summaryChars,
                    compactionMode = assembled.compactionMode,
                    beforeChars = assembled.beforeChars,
                    afterChars = assembled.afterChars,
                    promptChars = totalPromptChars,
                ),
            )
            if (assembled.compacted) {
                add(
                    KernelEvent.NoticeRecorded(
                        state.turnId, NoticeKind.COMPACTION,
                        "Compacted history ${assembled.beforeMessages} -> ${assembled.afterMessages} messages " +
                            "(mode=${assembled.compactionMode ?: "COMPACTED"}, chars=${assembled.beforeChars}->${assembled.afterChars}, summaryChars=${assembled.summaryChars}).",
                    ),
                )
            }
        }
        commitEvents(state, reqEvents, DurabilityMode.NO_SYNC, exec)
    }

    private suspend fun maybeEmitBudgetReserveNotice(
        state: TurnState,
        round: Int,
        remainingMillis: Long?,
        lastHistoryRole: String?,
        exec: TurnExecCtx,
    ): Boolean {
        if (round <= 0 || lastHistoryRole == "user" || remainingMillis == null || remainingMillis <= 0L || exec.budgetReserveNoticeSent || exec.completionHooks.isEmpty()) {
            return false
        }
        val hint = exec.completionHooks.firstNotNullOfOrNull { hook ->
            runCatching { hook.evaluateBudgetHint(remainingMillis, round) }.getOrNull()?.takeIf(String::isNotBlank)
        } ?: return false
        exec.budgetReserveNoticeSent = true
        val notice = KernelEvent.NoticeRecorded(
            turnId = state.turnId,
            kind = NoticeKind.BUDGET_LOW,
            message = "Turn entered cooperative wrap-up reserve window (${remainingMillis / 1000L}s remaining).",
            modelPromptHint = hint,
        )
        commitEvents(state, listOf(notice), DurabilityMode.NO_SYNC, exec)
        return true
    }

    private suspend fun collectModelAttempt(
        state: TurnState,
        request: ModelRequest,
        bridge: TurnStreamBridge,
        roundStartMs: Long,
        exec: TurnExecCtx,
    ): TurnCommand = try {
        val remaining = waits.remainingMillis(state)
        if (remaining != null && remaining <= 0L) {
            return TurnCommand.BudgetExceeded(RuntimeErrorCode.MODEL_LOOP_TIMEOUT.wireCode, "Turn deadline expired before model call.")
        }
        val streamed = runInterruptibleModelCall(request, bridge, remaining, exec)
        if (!streamed.completedCleanly) {
            bridge.invalidate("Model stream terminated without ModelEvent.Completed")
            TurnCommand.ModelFailed(
                RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED.wireCode,
                "Model stream ended prematurely without completion marker.",
                recoverable = true,
            )
        } else {
            TurnCommand.ModelProduced(
                text = streamed.text, reasoning = streamed.reasoning, thinkingSignature = streamed.thinkingSignature,
                toolCalls = streamed.toolCalls, usage = streamed.usage,
                durationMillis = (coordinator.nowMillis() - roundStartMs).coerceAtLeast(0L),
                firstEventMillis = streamed.firstEventMillis, modelId = request.modelRef?.modelId,
            )
        }
    } catch (_: TimeoutCancellationException) {
        bridge.invalidate("Model round timed out")
        TurnCommand.BudgetExceeded(RuntimeErrorCode.MODEL_LOOP_TIMEOUT.wireCode, "Model round timed out.")
    } catch (cancelled: CancellationException) {
        if (exec.active.interruptSignal.isCompleted) {
            bridge.invalidate("Turn interrupted")
            TurnCommand.InterruptRequested(exec.active.interruptSignal.await())
        } else {
            throw cancelled
        }
    } catch (error: ModelClientException) {
        val msg = error.message.ifBlank { error.code.wireCode }
        bridge.invalidate(msg)
        TurnCommand.ModelFailed(error.code.wireCode, msg, error.recoverable)
    } catch (error: Throwable) {
        bridge.invalidate(error.message ?: "MODEL_ERROR")
        TurnCommand.ModelFailed(RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED.wireCode, error.message ?: "Model error", recoverable = true)
    }

    private suspend fun runInterruptibleModelCall(
        request: ModelRequest,
        bridge: TurnStreamBridge,
        remaining: Long?,
        exec: TurnExecCtx,
    ): StreamedRoundResult = runInterruptible(exec.active.interruptSignal) {
        val client = exec.modelClient
        val concurrency = exec.modelConcurrency ?: client.providerConcurrency
        val invoke: suspend () -> StreamedRoundResult = {
            modelLimiter.withPermit(client, concurrency) {
                val prepared = client.prepare(request)
                client.complete(prepared).collect { ev -> bridge.onModelEvent(ev) }
                bridge.finishSuccess()
            }
        }
        if (remaining != null) withTimeout(remaining) { invoke() } else invoke()
    }

    internal fun buildToolRequest(
        state: TurnState,
        call: PendingToolCall,
        approvedSnapshot: cc.noharry.agent.runtime.tools.FrozenApprovedInvocation?,
        approvedBy: cc.noharry.agent.ApprovalSource?,
        exec: TurnExecCtx,
    ): ToolDispatchRequest = ToolDispatchRequest(
        sessionId = state.sessionId, turnId = state.turnId, spanId = state.spanId, callId = call.callId,
        toolName = call.toolName, argumentsJson = call.argumentsJson, round = state.round, approvalPolicy = state.approvalPolicy,
        rememberedDomains = state.rememberedDomains, deadlineEpochMillis = state.deadlineEpochMillis,
        approvedSnapshot = approvedSnapshot, approvedBy = approvedBy,
        policyEvaluator = exec.toolPolicyEvaluator,
        toolAccess = exec.toolAccess,
    )

    private suspend fun dispatchTool(state: TurnState, effect: TurnEffect.DispatchTool, exec: TurnExecCtx): InterpretResult {
        val call = effect.call
        val req = buildToolRequest(state, call, effect.approvedSnapshot, effect.approvedBy, exec)
        return when (val preflight = exec.toolDispatcher.preflight(req)) {
            is ToolPreflight.Rejected -> handleRejectedTool(state, call, preflight, exec)
            is ToolPreflight.NeedsApproval -> InterpretResult(
                TurnCommand.ToolRequiresApproval(
                    PendingApproval("apr-${randomHex8()}", call, preflight.domain, preflight.reason, preflight.frozen, preflight.alwaysAsk),
                ),
            )
            is ToolPreflight.Ready -> executeReadyTool(state, call, preflight, req, exec)
        }
    }

    internal suspend fun handleRejectedTool(
        state: TurnState,
        call: PendingToolCall,
        preflight: ToolPreflight.Rejected,
        exec: TurnExecCtx,
    ): InterpretResult {
        val outcomeEv = ToolOutcomeEvent(
            sessionId = state.sessionId, turnId = state.turnId, round = state.round,
            callId = call.callId, toolName = call.toolName, providerId = null, operationId = null,
            argumentsJson = call.argumentsJson, outputJson = preflight.resultJson,
            status = ItemStatus.FAILED, errorCode = preflight.errorCode, recordedAtEpochMillis = coordinator.nowMillis(),
        )
        return InterpretResult(
            command = TurnCommand.ToolCompleted(
                call.callId, call.toolName, preflight.resultJson, ItemStatus.FAILED,
                preflight.errorCode, "NOT_COMMITTED", synthesizedStart = call,
            ),
            postCommitEvent = null,
            postCommitOutcome = outcomeEv,
        )
    }

    internal suspend fun executeReadyTool(
        state: TurnState,
        call: PendingToolCall,
        ready: ToolPreflight.Ready,
        req: ToolDispatchRequest,
        exec: TurnExecCtx,
    ): InterpretResult {
        val remaining = waits.remainingMillis(state)
        if (remaining != null && remaining <= 0L) {
            return InterpretResult(
                TurnCommand.BudgetExceeded(RuntimeErrorCode.MODEL_LOOP_TIMEOUT.wireCode, "Turn budget expired before dispatching '${ready.tool.exposedName}'."),
            )
        }
        val startedItem = commitToolStart(state, call, ready, exec)
        @OptIn(ExperimentalAtomicApi::class)
        val dispatched = AtomicBoolean(false)
        val outcome = try {
            @OptIn(ExperimentalAtomicApi::class)
            runInterruptibleToolCall(ready, req, exec) { dispatched.store(true) }
        } catch (cancelled: CancellationException) {
            @OptIn(ExperimentalAtomicApi::class)
            val commit = cancelledCommitStatus(ready, dispatched.load())
            if (exec.active.interruptSignal.isCompleted) {
                val reason = exec.active.interruptSignal.await()
                val synth = settleCancelledOutcome(ready, exec, "TURN_INTERRUPTED", reason.ifBlank { "Turn interrupted." }, commit)
                withContext(NonCancellable) {
                    persistSettledToolResult(state, call, ready, startedItem, synth, exec)
                    notifySettledToolOutcome(state, call, ready, synth, exec)
                }
                return InterpretResult(TurnCommand.InterruptRequested(reason))
            }
            if (currentCoroutineContext().isActive) {
                settleCancelledOutcome(ready, exec, "TOOL_CANCELLED", cancelled.message ?: "Tool cancelled.", commit)
            } else {
                val synth = settleCancelledOutcome(ready, exec, "TURN_INTERRUPTED", cancelled.message ?: "Turn cancelled.", commit)
                withContext(NonCancellable) {
                    persistSettledToolResult(state, call, ready, startedItem, synth, exec)
                    notifySettledToolOutcome(state, call, ready, synth, exec)
                }
                throw cancelled
            }
        }
        return finishToolOutcome(state, call, ready, startedItem, outcome, exec)
    }

    internal suspend fun commitToolStart(
        state: TurnState,
        call: PendingToolCall,
        ready: ToolPreflight.Ready,
        exec: TurnExecCtx,
    ): SessionItem.ToolCall {
        val tool = ready.tool
        val startEv = KernelEvent.ToolStarted(
            turnId = state.turnId, callId = call.callId, tool = tool.exposedName, source = ToolSource.BACKEND,
            server = tool.provider.providerId, argumentsJson = ready.canonicalArgs, acting = tool.isActing,
            providerId = tool.provider.providerId, operationId = ready.operationId, requiredOnCall = tool.isRequiredOnCall,
            assistantText = call.assistantText, reasoning = call.reasoning, thinkingSignature = call.thinkingSignature,
            approvedBy = ready.approvedBy, aliasRemapped = ready.aliasRemappedCount, responseGroupId = call.responseGroupId,
        )
        val seq = commitEvents(state, listOf(startEv), if (tool.requiresDurabilityBarrier) DurabilityMode.BARRIER_SYNC else DurabilityMode.NO_SYNC, exec)
        val startedItem = SessionItem.ToolCall(
            id = ItemId(seq.toString()), turnId = state.turnId, tool = coordinator.redactor.redactHostView(tool.exposedName), source = ToolSource.BACKEND,
            server = coordinator.redactor.redactHostView(tool.provider.providerId), arguments = coordinator.redactor.redactHostView(ready.canonicalArgs),
            status = ItemStatus.IN_PROGRESS, approvedBy = ready.approvedBy,
        )
        emitBoth(state.sessionId, exec.handle, TurnEvent.ItemStarted(startedItem))
        return startedItem
    }

    internal suspend fun finishToolOutcome(
        state: TurnState,
        call: PendingToolCall,
        ready: ToolPreflight.Ready,
        startedItem: SessionItem.ToolCall,
        outcome: ToolExecutionOutcome,
        exec: TurnExecCtx,
    ): InterpretResult = when (outcome) {
        is ToolExecutionOutcome.BudgetExpiredBeforeDispatch -> {
            val synth = syntheticFailedOutcome(outcome.code, outcome.message, RuntimeCommitStatus.NOT_COMMITTED)
            withContext(NonCancellable) { persistSettledToolResult(state, call, ready, startedItem, synth, exec) }
            notifySettledToolOutcome(state, call, ready, synth, exec)
            InterpretResult(TurnCommand.BudgetExceeded(outcome.code, outcome.message))
        }
        is ToolExecutionOutcome.Completed -> {
            val tool = ready.tool
            val outcomeEv = ToolOutcomeEvent(
                sessionId = state.sessionId, turnId = state.turnId, round = state.round,
                callId = call.callId, toolName = tool.exposedName, providerId = tool.provider.providerId,
                operationId = ready.operationId, argumentsJson = ready.canonicalArgs,
                outputJson = outcome.output, status = outcome.status, errorCode = outcome.errorCode,
                recordedAtEpochMillis = coordinator.nowMillis(),
            )
            val doneItem = startedItem.copy(output = coordinator.redactor.redactHostView(outcome.output), status = outcome.status)
            InterpretResult(
                command = TurnCommand.ToolCompleted(
                    callId = call.callId, toolName = tool.exposedName, output = outcome.output, status = outcome.status,
                    errorCode = outcome.errorCode, commitStatus = outcome.commitStatus?.name,
                    providerId = tool.provider.providerId, operationId = ready.operationId,
                    proposeTurnCompletion = outcome.proposeTurnCompletion,
                    proposedCompletionText = outcome.proposedCompletionText,
                    modelOutput = outcome.modelOutput,
                    consumptionReceipts = outcome.consumptionReceipts,
                    reconciledOperations = outcome.reconciledOperations,
                ),
                postCommitEvent = TurnEvent.ItemCompleted(doneItem),
                postCommitOutcome = outcomeEv,
            )
        }
    }

    /** Commits one settled tool result independently (avoiding multi-call single-frame `.flog` size overflow). */
    internal suspend fun persistSettledToolResult(
        state: TurnState,
        call: PendingToolCall,
        ready: ToolPreflight.Ready,
        startedItem: SessionItem.ToolCall,
        outcome: ToolExecutionOutcome.Completed,
        exec: TurnExecCtx,
    ): ToolExecutionOutcome.Completed {
        val tool = ready.tool
        val resultEvent = KernelEvent.ToolResult(
            state.turnId, call.callId, tool.exposedName, outcome.output, outcome.status,
            outcome.errorCode, outcome.commitStatus?.name, tool.provider.providerId, ready.operationId, outcome.modelOutput,
        )
        val receipts = if (outcome.status == ItemStatus.COMPLETED) outcome.consumptionReceipts else emptyList()
        val durability = if (receipts.isNotEmpty()) DurabilityMode.BARRIER_SYNC else DurabilityMode.NO_SYNC
        val committed = commitEventsWithReceipts(state, listOf(resultEvent), receipts, tool.provider.providerId, durability, exec)
        if (committed && outcome.reconciledOperations.isNotEmpty()) {
            exec.reconciler.applyResolutions(tool.provider.providerId, outcome.reconciledOperations)
        }
        if (receipts.isNotEmpty() && tool.isRequiredOnCall) {
            exec.reconciler.recordOutcome(
                ready.operationId, tool.provider.providerId, committed,
                if (committed) (outcome.commitStatus ?: RuntimeCommitStatus.COMMITTED) else RuntimeCommitStatus.NOT_COMMITTED,
                if (committed) null else "CONSUMPTION_CONFLICT",
            )
        }
        val finalOutcome = if (committed) outcome else {
            val conflictJson = """{"ok":false,"code":"CONSUMPTION_CONFLICT","message":"Work consumption receipt conflicted with current work state."}"""
            val conflictEv = KernelEvent.ToolResult(
                state.turnId, call.callId, tool.exposedName, conflictJson, ItemStatus.FAILED,
                "CONSUMPTION_CONFLICT", RuntimeCommitStatus.NOT_COMMITTED.name, tool.provider.providerId, ready.operationId, null,
            )
            commitEvents(state, listOf(conflictEv), DurabilityMode.BARRIER_SYNC, exec)
            outcome.copy(output = conflictJson, status = ItemStatus.FAILED, errorCode = "CONSUMPTION_CONFLICT", commitStatus = RuntimeCommitStatus.NOT_COMMITTED, consumptionReceipts = emptyList())
        }
        val doneItem = startedItem.copy(output = coordinator.redactor.redactHostView(finalOutcome.output), status = finalOutcome.status)
        emitBoth(state.sessionId, exec.handle, TurnEvent.ItemCompleted(doneItem))
        return finalOutcome
    }

    internal suspend fun notifySettledToolOutcome(
        state: TurnState,
        call: PendingToolCall,
        ready: ToolPreflight.Ready,
        outcome: ToolExecutionOutcome.Completed,
        exec: TurnExecCtx,
    ) {
        val tool = ready.tool
        notifyToolOutcome(
            exec,
            ToolOutcomeEvent(
                sessionId = state.sessionId, turnId = state.turnId, round = state.round,
                callId = call.callId, toolName = tool.exposedName, providerId = tool.provider.providerId,
                operationId = ready.operationId, argumentsJson = ready.canonicalArgs,
                outputJson = outcome.output, status = outcome.status, errorCode = outcome.errorCode,
                recordedAtEpochMillis = coordinator.nowMillis(),
            ),
        )
    }

    private fun cancelledCommitStatus(ready: ToolPreflight.Ready, dispatched: Boolean): RuntimeCommitStatus =
        if (dispatched && ready.tool.isActing) RuntimeCommitStatus.UNKNOWN else RuntimeCommitStatus.NOT_COMMITTED

    private fun settleCancelledOutcome(
        ready: ToolPreflight.Ready,
        exec: TurnExecCtx,
        code: String,
        message: String,
        commitStatus: RuntimeCommitStatus,
    ): ToolExecutionOutcome.Completed {
        if (ready.tool.isRequiredOnCall) {
            exec.reconciler.recordOutcome(ready.operationId, ready.tool.provider.providerId, false, commitStatus, code)
        }
        return syntheticFailedOutcome(code, message, commitStatus)
    }

    private fun syntheticFailedOutcome(
        code: String,
        message: String,
        commitStatus: RuntimeCommitStatus = RuntimeCommitStatus.NOT_COMMITTED,
    ): ToolExecutionOutcome.Completed {
        val json = buildJsonObject { put("ok", false); put("code", code); put("message", message) }.toString()
        return ToolExecutionOutcome.Completed(json, ItemStatus.FAILED, code, commitStatus)
    }

    private suspend fun runInterruptibleToolCall(
        ready: ToolPreflight.Ready,
        req: ToolDispatchRequest,
        exec: TurnExecCtx,
        onDispatched: () -> Unit,
    ): ToolExecutionOutcome = runInterruptible(exec.active.interruptSignal) {
        exec.toolDispatcher.execute(ready, req, exec.reconciler, onDispatched)
    }

    internal companion object {
        internal suspend fun <T> runInterruptible(
            interruptSignal: Deferred<String?>,
            block: suspend () -> T,
        ): T = coroutineScope {
            if (interruptSignal.isCompleted) throw CancellationException("Turn interrupted")
            val work = async { block() }
            val watch = launch(start = CoroutineStart.UNDISPATCHED) {
                interruptSignal.await()
                work.cancel(CancellationException("Turn interrupted"))
            }
            try {
                work.await()
            } finally {
                watch.cancel()
                work.cancel()
            }
        }
    }

    private suspend fun evaluateCompletionHooks(
        state: TurnState,
        effect: TurnEffect.EvaluateCompletionHooks,
        exec: TurnExecCtx,
    ): TurnCommand {
        val remaining = waits.remainingMillis(state)
        val deadlineExpired = remaining != null && remaining <= 0L
        val hasUnresolved = exec.reconciler.hasUnresolvedRequired()
        val ctx = CompletionCheckContext(
            sessionId = state.sessionId, turnId = state.turnId, round = effect.round,
            proposedResponse = effect.proposedResponse, toolCallCount = state.toolCallCount,
            hasUnresolvedObligations = hasUnresolved, remainingBudgetMillis = remaining,
        )
        for (hook in exec.completionHooks) {
            val next: CompletionDecision = try {
                hook.check(ctx)
            } catch (c: CancellationException) {
                throw c
            } catch (t: Throwable) {
                CompletionDecision.Reject(t.message ?: "CompletionHook failed")
            }
            if (next !is CompletionDecision.Allow) {
                return TurnCommand.CompletionHookEvaluated(next, hasUnresolved, exec.reconciler.unresolvedCodes(), deadlineExpired)
            }
        }
        return TurnCommand.CompletionHookEvaluated(CompletionDecision.Allow, hasUnresolved, exec.reconciler.unresolvedCodes(), deadlineExpired)
    }

    internal suspend fun notifyToolOutcome(exec: TurnExecCtx, event: ToolOutcomeEvent) {
        for (listener in exec.toolOutcomeListeners) {
            try {
                listener.onToolOutcome(event)
            } catch (c: CancellationException) {
                if (!currentCoroutineContext().isActive) throw c
                // Listener-internal cancellation (e.g. awaiting an externally cancelled Deferred)
                // must never abort Ring-1 turn settlement.
            } catch (_: Throwable) {
                // Ring-2 observer errors never corrupt Ring-1 turn execution.
            }
        }
    }
}
