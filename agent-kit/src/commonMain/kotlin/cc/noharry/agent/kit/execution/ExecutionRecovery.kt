@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.execution

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.session.CommittedTurnOutcome
import cc.noharry.agent.session.CompletionOrigin
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionLifecycle
import cc.noharry.agent.session.TurnLookup
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.store.TreeId

/** Recovery plan item produced by [ExecutionRecovery] when an unstarted assignment attempt needs relaunch. */
internal data class PlannedAttemptRecovery(
    val treeId: TreeId,
    val assignment: AssignmentRecord,
    val attemptId: String,
    val requestId: String,
    val prompt: String,
)

/**
 * Pure Ring-2 crash-recovery reconciler built SOLELY over Ring-1 public `TurnOutcomeReader` and `SessionTree`.
 * Zero raw `v2.*` parsing and zero copied TurnId hashing.
 */
@ExperimentalAgentRuntimeApi
internal object ExecutionRecovery {
    fun outcomeToAssignmentResult(
        assignment: AssignmentRecord,
        attemptId: String,
        outcome: CommittedTurnOutcome,
        settledAtMillis: Long,
        explicitSummary: String? = null,
        boardMessageSeq: Long? = null,
    ): AssignmentResult {
        val text = outcome.finalResponse.trim()
        val effectiveSummary = explicitSummary?.trim().orEmpty()
        val (status, missingReason) = classifyStatus(outcome, effectiveSummary, text, boardMessageSeq)
        return AssignmentResult(
            assignmentId = assignment.assignmentId,
            attemptId = attemptId,
            childSessionId = assignment.childSessionId,
            turnId = outcome.turnId.value,
            status = status,
            summary = effectiveSummary.ifBlank { text },
            finalResponse = outcome.finalResponse,
            completionOrigin = outcome.origin.name,
            errorCode = outcome.error?.code,
            errorMessage = outcome.error?.message,
            usage = AssignmentUsage.from(outcome.usage),
            boardMessageSeq = boardMessageSeq,
            missingResultReason = missingReason,
            settledAtEpochMillis = settledAtMillis,
        )
    }

    private fun classifyStatus(
        outcome: CommittedTurnOutcome,
        explicitSummary: String,
        finalText: String,
        boardMessageSeq: Long?,
    ): Pair<AssignmentResultStatus, String?> = when (outcome.status) {
        TurnStatus.COMPLETED -> {
            val hasSubstantiveOutput = explicitSummary.isNotBlank() || boardMessageSeq != null ||
                (finalText.isNotBlank() && outcome.origin != CompletionOrigin.TOOL_PROPOSED)
            if (hasSubstantiveOutput) {
                AssignmentResultStatus.SUCCEEDED to null
            } else {
                AssignmentResultStatus.MISSING_RESULT to "Child turn completed (${outcome.origin.name}) without reporting a result or producing a final answer."
            }
        }
        TurnStatus.WAITING_FOR_ANSWER -> AssignmentResultStatus.MISSING_RESULT to "Child turn paused waiting for answer."
        TurnStatus.INTERRUPTED -> AssignmentResultStatus.INTERRUPTED to null
        TurnStatus.FAILED -> AssignmentResultStatus.FAILED to null
    }

    suspend fun inspectAndReconcile(
        runtime: AgentRuntime,
        treeId: TreeId,
        snapshot: ExecutionSnapshot,
        isLiveInMemory: suspend (String) -> Boolean,
        settleRecovered: suspend (AssignmentRecord, String, AssignmentResult) -> Boolean,
        cancelRecovered: suspend (AssignmentRecord, String) -> Boolean,
        nowMillis: () -> Long,
    ): List<PlannedAttemptRecovery> = buildList {
        for (a in snapshot.assignments.values) {
            if (!a.isActive || isLiveInMemory(a.assignmentId)) continue
            reconcileOne(runtime, treeId, a, settleRecovered, cancelRecovered, nowMillis)?.let(::add)
        }
    }

    private suspend fun reconcileOne(
        runtime: AgentRuntime,
        treeId: TreeId,
        a: AssignmentRecord,
        settleRecovered: suspend (AssignmentRecord, String, AssignmentResult) -> Boolean,
        cancelRecovered: suspend (AssignmentRecord, String) -> Boolean,
        nowMillis: () -> Long,
    ): PlannedAttemptRecovery? {
        val childId = SessionId(a.childSessionId)
        val node = try {
            runtime.sessionTree.inspect(childId)
        } catch (_: NoSuchElementException) {
            null
        }
        if (node == null || node.lifecycle != SessionLifecycle.ACTIVE) {
            check(cancelRecovered(a, "Child session is no longer active after restart.")) { "Failed to persist recovery cancellation for '${a.assignmentId}'." }
            return null
        }
        val attemptId = a.activeAttemptId ?: "a1"
        val reqId = a.activeRequestId ?: defaultRequestId(a.assignmentId, attemptId)
        return when (val lookup = runtime.turnOutcomes.resolveRequest(childId, reqId)) {
            is TurnLookup.Finished -> {
                val res = if (lookup.outcome.turnId.value in a.settledTurnIds) {
                    requestConflictResult(a, attemptId, reqId, lookup.outcome.turnId.value, nowMillis())
                } else {
                    val expSummary = if (a.explicitReportAttemptId == attemptId) a.explicitReportSummary else null
                    val expSeq = if (a.explicitReportAttemptId == attemptId) a.explicitReportBoardSeq else null
                    outcomeToAssignmentResult(a, attemptId, lookup.outcome, nowMillis(), expSummary, expSeq)
                }
                check(settleRecovered(a, attemptId, res)) { "Failed to persist recovery settlement for '${a.assignmentId}'." }
                null
            }
            is TurnLookup.Running -> null
            is TurnLookup.Indeterminate -> {
                val res = AssignmentResult(
                    assignmentId = a.assignmentId, attemptId = attemptId, childSessionId = a.childSessionId,
                    turnId = lookup.turnId?.value, status = AssignmentResultStatus.INTERRUPTED,
                    completionOrigin = CompletionOrigin.CRASH_REPAIRED.name, errorCode = "PROCESS_ENDED",
                    errorMessage = lookup.reason, settledAtEpochMillis = nowMillis(),
                )
                check(settleRecovered(a, attemptId, res)) { "Failed to persist indeterminate settlement for '${a.assignmentId}'." }
                null
            }
            TurnLookup.NotStarted -> a.initialPrompt.ifBlank { a.brief }.takeIf { a.mode == ExecutionMode.ONE_SHOT && it.isNotBlank() }
                ?.let { PlannedAttemptRecovery(treeId, a, attemptId, reqId, it) }
        }
    }

    internal fun defaultRequestId(assignmentId: String, attemptId: String): String =
        "assign:$assignmentId:$attemptId"

    private fun requestConflictResult(
        a: AssignmentRecord,
        attemptId: String,
        reqId: String,
        priorTurnId: String,
        nowMillis: Long,
    ): AssignmentResult = AssignmentResult(
        assignmentId = a.assignmentId, attemptId = attemptId, childSessionId = a.childSessionId,
        status = AssignmentResultStatus.FAILED, completionOrigin = CompletionOrigin.FAILED.name,
        errorCode = "REQUEST_ID_CONFLICT",
        errorMessage = "Recovered requestId '$reqId' resolved to already-settled turn '$priorTurnId'.",
        settledAtEpochMillis = nowMillis,
    )
}
