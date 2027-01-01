@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.ApprovalSource
import cc.noharry.agent.ApprovalState
import cc.noharry.agent.ItemStatus
import cc.noharry.agent.MessagePhase
import cc.noharry.agent.NoticeKind
import cc.noharry.agent.TurnError
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.Usage
import cc.noharry.agent.runtime.session.KernelEvent
import cc.noharry.agent.runtime.tools.REQUIRED_ACTION_UNRESOLVED_CODE
import cc.noharry.agent.session.CompletionDecision
import cc.noharry.agent.session.CompletionOrigin
import cc.noharry.agent.session.ConsumptionReceipt
import cc.noharry.agent.session.SessionApprovalScope
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ToolSource
import cc.noharry.agent.spi.reliability.RuntimeCompletionOutcome
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import cc.noharry.agent.store.DurabilityMode

/**
 * Pure functional Ring-1 turn state machine (`decide(state, cmd) -> TurnDecision`, ZERO I/O).
 *
 * Enforces commit-before-effect barriers (F4/F5/F6/F10), hard round/tool/wall budgets,
 * trusted standalone tool-proposed completion, and kernel precedence (interrupts, deadlines,
 * pending steers, and unresolved required obligations always outrank completion).
 */
internal object TurnStateMachine {
    fun decide(state: TurnState, cmd: TurnCommand): TurnDecision {
        if (state.phase == TurnPhase.TERMINAL) return TurnDecision(state)
        return when (cmd) {
            is TurnCommand.Start -> onStart(state, cmd)
            is TurnCommand.ModelProduced -> onModelProduced(state, cmd)
            is TurnCommand.ModelFailed -> onModelFailed(state, cmd)
            is TurnCommand.ToolRequiresApproval -> onToolRequiresApproval(state, cmd)
            is TurnCommand.ApprovalResolved -> onApprovalResolved(state, cmd)
            is TurnCommand.ToolCompleted -> onToolCompleted(state, cmd)
            is TurnCommand.ToolBatchCompleted -> onToolBatchCompleted(state, cmd)
            is TurnCommand.ToolBatchSettled -> onToolBatchSettled(state, cmd)
            is TurnCommand.QuestionAsked -> onQuestionAsked(state, cmd)
            is TurnCommand.QuestionAnswered -> onQuestionAnswered(state, cmd)
            is TurnCommand.SteerQueued -> onSteerQueued(state, cmd)
            is TurnCommand.CompletionHookEvaluated -> onCompletionEvaluated(state, cmd)
            is TurnCommand.BudgetExceeded -> onTerminalFailure(state, cmd.code, cmd.message, recoverable = false)
            is TurnCommand.InterruptRequested -> onInterrupt(state, cmd)
        }
    }

    private fun onStart(state: TurnState, cmd: TurnCommand.Start): TurnDecision {
        if (state.phase != TurnPhase.READY) return TurnDecision(state)
        val started = KernelEvent.TurnStarted(state.turnId, state.spanId, cmd.inputText, cmd.shown, cmd.requestId)
        return TurnDecision(state.copy(phase = TurnPhase.RUNNING, round = 1), DurabilityMode.BARRIER_SYNC, listOf(started), listOf(TurnEffect.RunModelRound(1)))
    }

    private fun onModelProduced(state: TurnState, cmd: TurnCommand.ModelProduced): TurnDecision {
        if (state.interrupted) return onInterrupt(state, TurnCommand.InterruptRequested())
        val base = if (state.pendingChallengeHints.isEmpty()) state else state.copy(pendingChallengeHints = emptyList())
        val updatedUsage = cmd.usage?.let { base.usage.plusUsage(it) } ?: base.usage
        val usageEvents = if (cmd.usage != null || cmd.durationMillis != null) {
            listOf(KernelEvent.UsageRecorded(base.turnId, cmd.usage ?: Usage(), false, base.round, cmd.durationMillis, cmd.firstEventMillis, cmd.modelId, "COMPLETED"))
        } else emptyList()
        if (cmd.toolCalls.isNotEmpty()) return scheduleToolCalls(base, cmd, updatedUsage, usageEvents)
        val phase = if (base.pendingSteers.isNotEmpty()) MessagePhase.COMMENTARY else MessagePhase.FINAL
        val assistantEv = KernelEvent.AssistantMessage(base.turnId, cmd.text, phase, cmd.reasoning, cmd.thinkingSignature)
        if (base.pendingSteers.isNotEmpty()) {
            return advanceRoundOrFail(base.copy(usage = updatedUsage, pendingSteers = emptyList()), usageEvents + assistantEv, DurabilityMode.NO_SYNC)
        }
        val verifying = base.copy(
            phase = TurnPhase.VERIFYING, proposedFinalText = cmd.text,
            proposedCompletionOrigin = CompletionOrigin.MODEL_FINAL, usage = updatedUsage, roundToolBatchSize = 0,
        )
        return TurnDecision(verifying, DurabilityMode.NO_SYNC, usageEvents + assistantEv, listOf(TurnEffect.EvaluateCompletionHooks(cmd.text, base.round)))
    }

    private fun onModelFailed(state: TurnState, cmd: TurnCommand.ModelFailed): TurnDecision {
        if (cmd.code == RuntimeErrorCode.PROVIDER_CONTEXT_WINDOW_EXCEEDED.wireCode && !state.contextOverflowRetried) {
            val notice = KernelEvent.NoticeRecorded(
                state.turnId,
                NoticeKind.COMPACTION,
                "Context window exceeded; forcing aggressive compaction and retrying round ${state.round}.",
            )
            val next = state.copy(phase = TurnPhase.RUNNING, contextOverflowRetried = true)
            return TurnDecision(
                next,
                DurabilityMode.NO_SYNC,
                listOf(notice),
                listOf(TurnEffect.RunModelRound(state.round, forceAggressiveCompaction = true)),
            )
        }
        return onTerminalFailure(state, cmd.code, cmd.message, cmd.recoverable)
    }

    private fun scheduleToolCalls(
        state: TurnState,
        cmd: TurnCommand.ModelProduced,
        updatedUsage: Usage,
        usageEvents: List<KernelEvent>,
    ): TurnDecision {
        val seenIds = HashSet<String>(cmd.toolCalls.size)
        val dupId = cmd.toolCalls.firstOrNull { !seenIds.add(it.callId) }?.callId
        if (dupId != null) {
            val failed = onTerminalFailure(
                state.copy(usage = updatedUsage), RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED.wireCode,
                "Duplicate tool call id '$dupId' in model round.", recoverable = false,
            )
            return failed.copy(eventsToCommit = usageEvents + failed.eventsToCommit)
        }
        val remainingBudget = state.budget.maxToolCalls - state.toolCallCount
        if (remainingBudget <= 0) {
            return onTerminalFailure(
                state.copy(usage = updatedUsage), RuntimeErrorCode.MODEL_LOOP_BUDGET_EXCEEDED.wireCode,
                "Exceeded maxToolCalls (${state.budget.maxToolCalls}).", recoverable = false,
            )
        }
        val base = state.copy(phase = TurnPhase.RUNNING, roundToolBatchSize = cmd.toolCalls.size, usage = updatedUsage)
        return dispatchNextToolStep(base, cmd.toolCalls, usageEvents, DurabilityMode.NO_SYNC)
    }

    private fun dispatchNextToolStep(
        state: TurnState,
        calls: List<PendingToolCall>,
        events: List<KernelEvent>,
        durability: DurabilityMode,
    ): TurnDecision {
        val remainingBudget = state.budget.maxToolCalls - state.toolCallCount
        if (remainingBudget <= 0) {
            val failed = onTerminalFailure(state, RuntimeErrorCode.MODEL_LOOP_BUDGET_EXCEEDED.wireCode, "Exceeded maxToolCalls (${state.budget.maxToolCalls}).", recoverable = false)
            return failed.copy(eventsToCommit = events + failed.eventsToCommit)
        }
        if (calls.size == 1 || remainingBudget == 1) {
            val next = state.copy(phase = TurnPhase.RUNNING, toolCallCount = state.toolCallCount + 1, pendingToolQueue = calls.drop(1))
            return TurnDecision(next, durability, events, listOf(TurnEffect.DispatchTool(calls.first())))
        }
        val batchSize = minOf(calls.size, remainingBudget)
        val next = state.copy(phase = TurnPhase.RUNNING, pendingToolQueue = calls.drop(batchSize))
        return TurnDecision(next, durability, events, listOf(TurnEffect.DispatchToolBatch(calls.take(batchSize))))
    }

    private fun onToolRequiresApproval(state: TurnState, cmd: TurnCommand.ToolRequiresApproval): TurnDecision {
        val a = cmd.approval
        val asked = KernelEvent.ApprovalAsked(
            state.turnId, a.approvalId, a.call.callId, a.call.toolName, a.call.argumentsJson,
            a.domain, a.reason, a.frozen.digest, a.alwaysAsk, a.expiresAtEpochMillis,
        )
        val nextCount = if (cmd.fromBatch) state.toolCallCount + 1 else state.toolCallCount
        val nextQueue = if (cmd.remainingCalls.isNotEmpty()) cmd.remainingCalls + state.pendingToolQueue else state.pendingToolQueue
        val next = state.copy(phase = TurnPhase.WAITING_APPROVAL, toolCallCount = nextCount, pendingToolQueue = nextQueue, activeApproval = a)
        return TurnDecision(next, DurabilityMode.BARRIER_SYNC, listOf(asked), listOf(TurnEffect.AwaitApproval(a)))
    }

    private fun onApprovalResolved(state: TurnState, cmd: TurnCommand.ApprovalResolved): TurnDecision {
        val pending = state.activeApproval ?: return TurnDecision(state)
        if (pending.approvalId != cmd.approvalId) return TurnDecision(state)
        val decided = KernelEvent.ApprovalDecided(
            state.turnId, cmd.approvalId, if (cmd.approved) ApprovalState.APPROVED else ApprovalState.DENIED,
            cmd.scope, cmd.decidedBy, cmd.reason,
        )
        if (cmd.approved) {
            val remembered = if (cmd.scope == SessionApprovalScope.SESSION && !pending.alwaysAsk) state.rememberedDomains + pending.domain else state.rememberedDomains
            val next = state.copy(phase = TurnPhase.RUNNING, activeApproval = null, rememberedDomains = remembered)
            return TurnDecision(next, DurabilityMode.BARRIER_SYNC, listOf(decided), listOf(TurnEffect.DispatchTool(pending.call, pending.frozen, ApprovalSource.USER)))
        }
        val deniedOutput = """{"ok":false,"code":"APPROVAL_DENIED","message":"${(cmd.reason ?: "Denied by user").replace("\"", "'")}"}"""
        val events = listOf(
            decided,
            synthesizedToolStart(state.turnId, pending.call),
            KernelEvent.ToolResult(state.turnId, pending.call.callId, pending.call.toolName, deniedOutput, ItemStatus.FAILED, "APPROVAL_DENIED", "NOT_COMMITTED"),
        )
        return continueAfterTool(state.copy(phase = TurnPhase.RUNNING, activeApproval = null), events, DurabilityMode.BARRIER_SYNC)
    }

    private fun onToolCompleted(state: TurnState, cmd: TurnCommand.ToolCompleted): TurnDecision {
        val events = toolResultEvents(state.turnId, cmd)
        val receipts = if (cmd.status == ItemStatus.COMPLETED) cmd.consumptionReceipts else emptyList()
        val durability = if (receipts.isNotEmpty()) DurabilityMode.BARRIER_SYNC else DurabilityMode.NO_SYNC
        val standaloneProposal = cmd.proposeTurnCompletion && state.roundToolBatchSize == 1 && state.pendingToolQueue.isEmpty()
        return continueAfterTool(state, events, durability, standaloneProposal, cmd.proposedCompletionText, receipts)
    }

    private fun onToolBatchCompleted(state: TurnState, cmd: TurnCommand.ToolBatchCompleted): TurnDecision {
        val events = cmd.results.flatMap { toolResultEvents(state.turnId, it) }
        val receipts = cmd.results.filter { it.status == ItemStatus.COMPLETED }.flatMap { it.consumptionReceipts }
        val durability = if (receipts.isNotEmpty()) DurabilityMode.BARRIER_SYNC else DurabilityMode.NO_SYNC
        val nextQueue = if (cmd.remainingCalls.isNotEmpty()) cmd.remainingCalls + state.pendingToolQueue else state.pendingToolQueue
        val next = state.copy(toolCallCount = state.toolCallCount + cmd.results.size, pendingToolQueue = nextQueue)
        val last = cmd.results.lastOrNull()
        val standaloneProposal = last != null && last.proposeTurnCompletion && state.roundToolBatchSize == 1 && nextQueue.isEmpty()
        return continueAfterTool(next, events, durability, standaloneProposal, last?.proposedCompletionText, receipts)
    }

    private fun onToolBatchSettled(state: TurnState, cmd: TurnCommand.ToolBatchSettled): TurnDecision {
        val nextQueue = if (cmd.remainingCalls.isNotEmpty()) cmd.remainingCalls + state.pendingToolQueue else state.pendingToolQueue
        val next = state.copy(toolCallCount = state.toolCallCount + cmd.settledCount, pendingToolQueue = nextQueue)
        if (cmd.interrupted) return onInterrupt(next, TurnCommand.InterruptRequested(cmd.interruptReason ?: "Interrupted"))
        if (cmd.budgetExpiredCode != null) {
            return onTerminalFailure(next, cmd.budgetExpiredCode, cmd.budgetExpiredMessage ?: "Turn budget expired.", recoverable = false)
        }
        return continueAfterTool(next, emptyList(), DurabilityMode.NO_SYNC, proposeTurnCompletion = false, proposedCompletionText = null)
    }

    private fun toolResultEvents(turnId: TurnId, cmd: TurnCommand.ToolCompleted): List<KernelEvent> = buildList {
        cmd.synthesizedStart?.let { add(synthesizedToolStart(turnId, it)) }
        add(
            KernelEvent.ToolResult(
                turnId, cmd.callId, cmd.toolName, cmd.output, cmd.status,
                cmd.errorCode, cmd.commitStatus, cmd.providerId, cmd.operationId, cmd.modelOutput,
            ),
        )
    }

    private fun synthesizedToolStart(turnId: TurnId, call: PendingToolCall): KernelEvent.ToolStarted =
        KernelEvent.ToolStarted(
            turnId, call.callId, call.toolName, ToolSource.BACKEND, argumentsJson = call.argumentsJson,
            acting = false, assistantText = call.assistantText, reasoning = call.reasoning,
            thinkingSignature = call.thinkingSignature, responseGroupId = call.responseGroupId,
        )

    private fun continueAfterTool(
        state: TurnState,
        events: List<KernelEvent>,
        durability: DurabilityMode,
        proposeTurnCompletion: Boolean = false,
        proposedCompletionText: String? = null,
        consumptionReceipts: List<ConsumptionReceipt> = emptyList(),
    ): TurnDecision {
        if (state.interrupted) {
            val finished = finishEvent(state, TurnStatus.INTERRUPTED, "", errorCode = "INTERRUPTED", errorMessage = "Interrupted", origin = CompletionOrigin.INTERRUPTED)
            val next = state.copy(phase = TurnPhase.TERMINAL, activeApproval = null, pendingToolQueue = emptyList(), finalStatus = TurnStatus.INTERRUPTED)
            return TurnDecision(next, DurabilityMode.BARRIER_SYNC, events + closeActiveApprovalEvent(state, "Interrupted") + finished, listOf(TurnEffect.Finalize(TurnStatus.INTERRUPTED, "")), consumptionReceipts)
        }
        if (state.pendingToolQueue.isNotEmpty()) {
            return dispatchNextToolStep(state, state.pendingToolQueue, events, durability).copy(consumptionReceipts = consumptionReceipts)
        }
        if (proposeTurnCompletion) {
            if (state.pendingSteers.isNotEmpty()) {
                return advanceRoundOrFail(state.copy(pendingSteers = emptyList(), roundToolBatchSize = 0), events, durability).copy(consumptionReceipts = consumptionReceipts)
            }
            val proposed = proposedCompletionText.orEmpty()
            val verifying = state.copy(
                phase = TurnPhase.VERIFYING, proposedFinalText = proposed,
                proposedCompletionOrigin = CompletionOrigin.TOOL_PROPOSED, roundToolBatchSize = 0,
            )
            return TurnDecision(verifying, durability, events, listOf(TurnEffect.EvaluateCompletionHooks(proposed, state.round)), consumptionReceipts)
        }
        return advanceRoundOrFail(state.copy(roundToolBatchSize = 0), events, durability).copy(consumptionReceipts = consumptionReceipts)
    }

    private fun onQuestionAsked(state: TurnState, cmd: TurnCommand.QuestionAsked): TurnDecision {
        val ev = KernelEvent.QuestionAsked(state.turnId, cmd.questionId, cmd.text, cmd.choices, cmd.async, cmd.expiresAtEpochMillis)
        if (cmd.async) return TurnDecision(state, DurabilityMode.BARRIER_SYNC, listOf(ev))
        return TurnDecision(state.copy(phase = TurnPhase.WAITING_ANSWER, activeQuestionId = cmd.questionId), DurabilityMode.BARRIER_SYNC, listOf(ev), listOf(TurnEffect.AwaitAnswer(cmd.questionId)))
    }

    private fun onQuestionAnswered(state: TurnState, cmd: TurnCommand.QuestionAnswered): TurnDecision {
        if (state.phase != TurnPhase.WAITING_ANSWER || state.activeQuestionId != cmd.questionId) return TurnDecision(state)
        val ev = KernelEvent.QuestionAnswered(state.turnId, cmd.questionId, cmd.answerText)
        return advanceRoundOrFail(state.copy(phase = TurnPhase.RUNNING, activeQuestionId = null), listOf(ev), DurabilityMode.BARRIER_SYNC)
    }

    private fun onSteerQueued(state: TurnState, cmd: TurnCommand.SteerQueued): TurnDecision {
        val steerEv = if (cmd.alreadyCommitted) null else KernelEvent.SteerReceived(state.turnId, cmd.requestId, cmd.text, cmd.answering, cmd.shown)
        if (state.phase == TurnPhase.WAITING_ANSWER && (cmd.answering == null || cmd.answering == state.activeQuestionId)) {
            val answered = state.activeQuestionId?.let { KernelEvent.QuestionAnswered(state.turnId, it, cmd.text) }
            return advanceRoundOrFail(state.copy(phase = TurnPhase.RUNNING, activeQuestionId = null), listOfNotNull(steerEv, answered), DurabilityMode.BARRIER_SYNC)
        }
        val queued = state.copy(pendingSteers = state.pendingSteers + QueuedSteer(cmd.requestId, cmd.text, cmd.answering, cmd.shown))
        return TurnDecision(queued, DurabilityMode.BARRIER_SYNC, listOfNotNull(steerEv))
    }

    private fun onCompletionEvaluated(state: TurnState, cmd: TurnCommand.CompletionHookEvaluated): TurnDecision {
        if (state.interrupted) return onInterrupt(state, TurnCommand.InterruptRequested())
        if (cmd.deadlineExpired) return onTerminalFailure(state, RuntimeErrorCode.MODEL_LOOP_TIMEOUT.wireCode, "Turn deadline expired.", recoverable = false)
        if (cmd.hasUnresolvedObligations) {
            return onTerminalFailure(state, REQUIRED_ACTION_UNRESOLVED_CODE, "One or more required mutating operations remain unresolved.", false, cmd.unresolvedCodes)
        }
        return when (val verdict = cmd.decision) {
            CompletionDecision.Allow -> finalizeSuccess(state)
            is CompletionDecision.Reject -> onTerminalFailure(state, "COMPLETION_REJECTED", verdict.reason, recoverable = false)
            is CompletionDecision.Challenge -> handleChallenge(state, verdict)
        }
    }

    private fun handleChallenge(state: TurnState, challenge: CompletionDecision.Challenge): TurnDecision {
        if (state.completionChallenges >= state.budget.maxCompletionChallenges) {
            return onTerminalFailure(state, "COMPLETION_REJECTED", challenge.reason, recoverable = false)
        }
        val willAdvance = state.round < state.budget.maxRounds
        val hint = challenge.promptHint.takeIf { willAdvance && it.isNotBlank() }
        val notice = KernelEvent.NoticeRecorded(state.turnId, NoticeKind.RETRY, challenge.reason, modelPromptHint = hint)
        val next = state.copy(
            phase = TurnPhase.RUNNING, completionChallenges = state.completionChallenges + 1,
            pendingChallengeHints = listOfNotNull(hint),
        )
        return advanceRoundOrFail(next, listOf(notice), DurabilityMode.NO_SYNC)
    }

    private fun finalizeSuccess(state: TurnState): TurnDecision {
        val finished = finishEvent(
            state, TurnStatus.COMPLETED, state.proposedFinalText,
            outcome = RuntimeCompletionOutcome.SUCCEEDED, origin = state.proposedCompletionOrigin,
        )
        return TurnDecision(
            state.copy(phase = TurnPhase.TERMINAL, finalStatus = TurnStatus.COMPLETED), DurabilityMode.BARRIER_SYNC,
            listOf(finished), listOf(TurnEffect.Finalize(TurnStatus.COMPLETED, state.proposedFinalText)),
        )
    }

    private fun onInterrupt(state: TurnState, cmd: TurnCommand.InterruptRequested): TurnDecision {
        val error = TurnError("INTERRUPTED", cmd.reason, recoverable = true)
        val finished = finishEvent(state, TurnStatus.INTERRUPTED, state.proposedFinalText, error.code, error.message, true, RuntimeCompletionOutcome.BLOCKED, origin = CompletionOrigin.INTERRUPTED)
        val next = state.copy(
            phase = TurnPhase.TERMINAL, interrupted = true, activeApproval = null, activeQuestionId = null,
            pendingToolQueue = emptyList(), pendingChallengeHints = emptyList(), finalStatus = TurnStatus.INTERRUPTED, error = error,
        )
        return TurnDecision(next, DurabilityMode.BARRIER_SYNC, closeActiveApprovalEvent(state, cmd.reason) + finished, listOf(TurnEffect.Finalize(TurnStatus.INTERRUPTED, state.proposedFinalText, error)))
    }

    private fun onTerminalFailure(
        state: TurnState,
        code: String,
        message: String,
        recoverable: Boolean,
        unresolvedCodes: List<String> = emptyList(),
    ): TurnDecision {
        val error = TurnError(code, message, recoverable)
        val finished = finishEvent(state, TurnStatus.FAILED, state.proposedFinalText, code, message, recoverable, RuntimeCompletionOutcome.FAILED, unresolvedCodes, CompletionOrigin.FAILED)
        val next = state.copy(
            phase = TurnPhase.TERMINAL, activeApproval = null, activeQuestionId = null,
            pendingToolQueue = emptyList(), pendingChallengeHints = emptyList(), finalStatus = TurnStatus.FAILED, error = error,
        )
        return TurnDecision(next, DurabilityMode.BARRIER_SYNC, closeActiveApprovalEvent(state, message) + finished, listOf(TurnEffect.Finalize(TurnStatus.FAILED, state.proposedFinalText, error, unresolvedCodes)))
    }

    private fun closeActiveApprovalEvent(state: TurnState, reason: String): List<KernelEvent> =
        state.activeApproval?.let { pending ->
            listOf(KernelEvent.ApprovalDecided(state.turnId, pending.approvalId, ApprovalState.DENIED, decidedBy = "SYSTEM", reason = reason))
        } ?: emptyList()

    private fun advanceRoundOrFail(state: TurnState, events: List<KernelEvent>, durability: DurabilityMode): TurnDecision {
        if (state.round >= state.budget.maxRounds) {
            val err = TurnError(RuntimeErrorCode.MODEL_LOOP_BUDGET_EXCEEDED.wireCode, "Exceeded maxRounds (${state.budget.maxRounds}).", false)
            val finished = finishEvent(state, TurnStatus.FAILED, state.proposedFinalText, err.code, err.message, outcome = RuntimeCompletionOutcome.FAILED, origin = CompletionOrigin.FAILED)
            val terminal = state.copy(
                phase = TurnPhase.TERMINAL, activeApproval = null, pendingChallengeHints = emptyList(),
                finalStatus = TurnStatus.FAILED, error = err,
            )
            return TurnDecision(terminal, DurabilityMode.BARRIER_SYNC, events + closeActiveApprovalEvent(state, err.message) + finished, listOf(TurnEffect.Finalize(TurnStatus.FAILED, state.proposedFinalText, err)))
        }
        val nextRound = state.round + 1
        return TurnDecision(state.copy(phase = TurnPhase.RUNNING, round = nextRound), durability, events, listOf(TurnEffect.RunModelRound(nextRound)))
    }

    private fun finishEvent(
        state: TurnState,
        status: TurnStatus,
        finalResponse: String,
        errorCode: String? = null,
        errorMessage: String? = null,
        recoverable: Boolean = false,
        outcome: RuntimeCompletionOutcome? = null,
        unresolvedCodes: List<String> = emptyList(),
        origin: CompletionOrigin? = null,
    ): KernelEvent.TurnFinished = KernelEvent.TurnFinished(
        state.turnId, state.spanId, status, finalResponse, errorCode, errorMessage, recoverable, state.usage, outcome, unresolvedCodes, origin,
    )
}
