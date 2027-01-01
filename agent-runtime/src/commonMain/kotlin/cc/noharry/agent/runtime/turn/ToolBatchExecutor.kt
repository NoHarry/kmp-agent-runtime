@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.ItemStatus
import cc.noharry.agent.runtime.tools.ToolDispatchRequest
import cc.noharry.agent.runtime.tools.ToolExecutionOutcome
import cc.noharry.agent.runtime.tools.ToolPreflight
import cc.noharry.agent.session.SessionItem
import cc.noharry.agent.spi.RuntimeCommitStatus
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

/**
 * Executes consecutive independent `parallelReadOnlySafe` tool calls (capped at [MAX_PARALLEL_READ_ONLY_TOOLS])
 * concurrently without touching shared mutable reconciler state, then settles reconciler updates, observer
 * notifications, and individual `.flog` `ToolResult` commits strictly in original call order.
 */
internal class ToolBatchExecutor(
    private val executor: TurnEffectExecutor,
) {
    private data class ReadyEntry(
        val call: PendingToolCall,
        val ready: ToolPreflight.Ready,
        val req: ToolDispatchRequest,
    )

    suspend fun dispatchBatch(state: TurnState, calls: List<PendingToolCall>, exec: TurnExecCtx): InterpretResult {
        val first = calls.first()
        val firstReq = executor.buildToolRequest(state, first, null, null, exec)
        val rest = calls.drop(1)
        return when (val pre = exec.toolDispatcher.preflight(firstReq)) {
            is ToolPreflight.Rejected -> wrapSingleResult(executor.handleRejectedTool(state, first, pre, exec), rest)
            is ToolPreflight.NeedsApproval -> InterpretResult(
                TurnCommand.ToolRequiresApproval(
                    PendingApproval("apr-${randomHex8()}", first, pre.domain, pre.reason, pre.frozen, pre.alwaysAsk),
                    fromBatch = true,
                    remainingCalls = rest,
                ),
            )
            is ToolPreflight.Ready -> {
                if (!pre.tool.parallelReadOnlySafe) {
                    wrapSingleResult(executor.executeReadyTool(state, first, pre, firstReq, exec), rest)
                } else {
                    dispatchReadOnlyPrefix(state, ReadyEntry(first, pre, firstReq), rest, exec)
                }
            }
        }
    }

    private suspend fun dispatchReadOnlyPrefix(
        state: TurnState,
        firstEntry: ReadyEntry,
        tail: List<PendingToolCall>,
        exec: TurnExecCtx,
    ): InterpretResult {
        val batch = mutableListOf(firstEntry)
        var consumed = 1
        for (call in tail) {
            if (batch.size >= MAX_PARALLEL_READ_ONLY_TOOLS) break
            val req = executor.buildToolRequest(state, call, null, null, exec)
            val pre = exec.toolDispatcher.preflight(req)
            if (pre is ToolPreflight.Ready && pre.tool.parallelReadOnlySafe) {
                batch += ReadyEntry(call, pre, req)
                consumed++
            } else {
                break
            }
        }
        val remainingCalls = tail.drop(consumed - 1)
        if (batch.size == 1) {
            return wrapSingleResult(
                executor.executeReadyTool(state, firstEntry.call, firstEntry.ready, firstEntry.req, exec),
                remainingCalls,
            )
        }
        return executeParallelReadOnly(state, batch, remainingCalls, exec)
    }

    private suspend fun executeParallelReadOnly(
        state: TurnState,
        batch: List<ReadyEntry>,
        remainingCalls: List<PendingToolCall>,
        exec: TurnExecCtx,
    ): InterpretResult {
        val remaining = executor.remainingMillis(state)
        if (remaining != null && remaining <= 0L) {
            return InterpretResult(
                TurnCommand.BudgetExceeded(
                    RuntimeErrorCode.MODEL_LOOP_TIMEOUT.wireCode,
                    "Turn budget expired before dispatching read-only batch.",
                ),
            )
        }
        val startedItems = batch.map { entry -> executor.commitToolStart(state, entry.call, entry.ready, exec) }
        val outcomes = arrayOfNulls<ToolExecutionOutcome>(batch.size)
        var interruptReason: String? = null
        var interrupted = false
        try {
            runBoundedParallel(batch, outcomes, exec)
        } catch (cancelled: CancellationException) {
            if (exec.active.interruptSignal.isCompleted) {
                interrupted = true
                interruptReason = exec.active.interruptSignal.await()
            } else {
                withContext(NonCancellable) {
                    settleBatchSerially(
                        state, batch, startedItems, outcomes, remainingCalls,
                        interrupted = true, interruptReason = cancelled.message ?: "Turn cancelled.", exec = exec,
                    )
                }
                throw cancelled
            }
        }
        return settleBatchSerially(state, batch, startedItems, outcomes, remainingCalls, interrupted, interruptReason, exec)
    }

    private suspend fun runBoundedParallel(
        batch: List<ReadyEntry>,
        outcomes: Array<ToolExecutionOutcome?>,
        exec: TurnExecCtx,
    ) {
        val parentContext = currentCoroutineContext()
        TurnEffectExecutor.runInterruptible(exec.active.interruptSignal) {
            supervisorScope {
                val jobs = batch.mapIndexed { idx, entry ->
                    async {
                        outcomes[idx] = try {
                            exec.toolDispatcher.executeIsolated(entry.ready, entry.req)
                        } catch (cancelled: CancellationException) {
                            if (parentContext.isActive && !exec.active.interruptSignal.isCompleted) {
                                syntheticFailedOutcome("TOOL_CANCELLED", cancelled.message ?: "Tool cancelled.")
                            } else {
                                throw cancelled
                            }
                        }
                    }
                }
                for (idx in jobs.indices) {
                    try {
                        jobs[idx].await()
                    } catch (cancelled: CancellationException) {
                        if (parentContext.isActive && !exec.active.interruptSignal.isCompleted) {
                            if (outcomes[idx] == null) {
                                outcomes[idx] = syntheticFailedOutcome("TOOL_CANCELLED", cancelled.message ?: "Tool cancelled.")
                            }
                        } else {
                            jobs.forEach { it.cancel() }
                            throw cancelled
                        }
                    }
                }
            }
        }
    }

    private suspend fun settleBatchSerially(
        state: TurnState,
        batch: List<ReadyEntry>,
        startedItems: List<SessionItem.ToolCall>,
        outcomes: Array<ToolExecutionOutcome?>,
        remainingCalls: List<PendingToolCall>,
        interrupted: Boolean,
        interruptReason: String?,
        exec: TurnExecCtx,
    ): InterpretResult {
        var budgetExpired: ToolExecutionOutcome.BudgetExpiredBeforeDispatch? = null
        val settledOutcomes = ArrayList<ToolExecutionOutcome.Completed>(batch.size)
        for (i in batch.indices) {
            val settled = when (val raw = outcomes[i]) {
                is ToolExecutionOutcome.Completed -> raw
                is ToolExecutionOutcome.BudgetExpiredBeforeDispatch -> {
                    if (budgetExpired == null) budgetExpired = raw
                    syntheticFailedOutcome(raw.code, raw.message)
                }
                null -> syntheticFailedOutcome(
                    code = "TURN_INTERRUPTED",
                    message = interruptReason?.takeIf { it.isNotBlank() } ?: "Turn interrupted before tool completed.",
                )
            }
            val persisted = withContext(NonCancellable) {
                executor.persistSettledToolResult(state, batch[i].call, batch[i].ready, startedItems[i], settled, exec)
            }
            settledOutcomes += persisted
        }
        for (i in batch.indices) {
            executor.notifySettledToolOutcome(state, batch[i].call, batch[i].ready, settledOutcomes[i], exec)
        }
        return InterpretResult(
            TurnCommand.ToolBatchSettled(
                settledCount = batch.size,
                remainingCalls = remainingCalls,
                interrupted = interrupted,
                interruptReason = interruptReason,
                budgetExpiredCode = budgetExpired?.code,
                budgetExpiredMessage = budgetExpired?.message,
            ),
        )
    }

    private fun syntheticFailedOutcome(code: String, message: String): ToolExecutionOutcome.Completed {
        val json = buildJsonObject { put("ok", false); put("code", code); put("message", message) }.toString()
        return ToolExecutionOutcome.Completed(json, ItemStatus.FAILED, code, RuntimeCommitStatus.NOT_COMMITTED)
    }

    private fun wrapSingleResult(step: InterpretResult, remainingCalls: List<PendingToolCall>): InterpretResult {
        val cmd = step.command
        return if (cmd is TurnCommand.ToolCompleted) {
            InterpretResult(TurnCommand.ToolBatchCompleted(listOf(cmd), remainingCalls), step.postCommitEvents, step.postCommitOutcomes)
        } else {
            step
        }
    }

    companion object {
        const val MAX_PARALLEL_READ_ONLY_TOOLS: Int = 8
    }
}
