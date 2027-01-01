@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.ApprovalState
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.runtime.session.KernelEvent
import cc.noharry.agent.runtime.session.OpenApprovalState
import cc.noharry.agent.runtime.session.ProjectedSession
import cc.noharry.agent.runtime.session.RecordRedactor
import cc.noharry.agent.runtime.session.SessionEventCodec
import cc.noharry.agent.runtime.session.SessionProjector
import cc.noharry.agent.runtime.session.TreeCommitRequest
import cc.noharry.agent.runtime.session.TreeCoordinator
import cc.noharry.agent.runtime.session.TreePin
import cc.noharry.agent.session.CompletionOrigin
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.reliability.RuntimeCompletionOutcome
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.PendingEvent
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.SummaryPatch
import cc.noharry.agent.store.TreeId

/** Summary of durable crash-takeover recovery actions performed on a session tree (`BC-2`). */
internal data class RepairReport(
    val repairedTurnId: TurnId? = null,
    val repairedCallIds: List<String> = emptyList(),
    val repairedApprovalIds: List<String> = emptyList(),
) {
    val didRepair: Boolean
        get() = repairedTurnId != null || repairedCallIds.isNotEmpty() || repairedApprovalIds.isNotEmpty()
}

/**
 * Owner-only crash/takeover recovery enforcing `BC-2`:
 * - Resolves cut approvals as `PROCESS_ENDED`.
 * - Records `TurnRepaired` so open acting tool calls project `TOOL_OUTCOME_UNKNOWN` and `callId`s stay reusable.
 * - Closes open turn spans as `INTERRUPTED` (`PROCESS_ENDED`), restoring `IDLE` with zero pending requests.
 */
internal object TurnRepair {
    const val REASON_PROCESS_ENDED: String = "PROCESS_ENDED"

    suspend fun repairIfNeeded(
        treeId: TreeId,
        sessionId: SessionId,
        pin: TreePin,
        coordinator: TreeCoordinator,
    ): RepairReport {
        val record = coordinator.store.getSummary(sessionId, includeDeleted = false) ?: return RepairReport()
        val storedEvents = coordinator.store.loadEvents(treeId, StreamId.forSession(sessionId))
        val projected = SessionProjector.project(record, storedEvents, coordinator.redactor)
        return repairOpenTurn(treeId, sessionId, pin, coordinator, projected)
    }

    private suspend fun repairOpenTurn(
        treeId: TreeId,
        sessionId: SessionId,
        pin: TreePin,
        coordinator: TreeCoordinator,
        projected: ProjectedSession,
    ): RepairReport {
        val activeTurnId = projected.activeTurnId
        val openCalls = projected.openToolCalls.keys.toList()
        val openApprovals = projected.openApprovals.values.toList()
        if (activeTurnId == null && openCalls.isEmpty() && openApprovals.isEmpty()) return RepairReport()
        val turnId = activeTurnId ?: openCalls.firstOrNull()?.let { projected.openToolCalls[it]?.turnId }
            ?: openApprovals.first().turnId
        val spanId = projected.openSpanId ?: "repaired:${turnId.value}"
        val now = coordinator.nowMillis()
        val events = buildRepairEvents(sessionId, turnId, spanId, openCalls, openApprovals, now, coordinator.redactor)
        val req = TreeCommitRequest(
            OperationId("k:repair:${sessionId.value}:${turnId.value}:$spanId:${projected.cursor.seq}"),
            durability = DurabilityMode.BARRIER_SYNC, events = events,
            summaryPatch = SummaryPatch(sessionId = sessionId, updatedAtEpochMillis = now),
            expectedHeads = mapOf(StreamId.forSession(sessionId) to projected.cursor.seq),
            epoch = pin.epoch,
        )
        val res = coordinator.commit(treeId, req)
        if (res is CommitResult.Conflict) return RepairReport()
        if (res !is CommitResult.Committed && res !is CommitResult.Duplicate) {
            throw IllegalStateException("TurnRepair commit failed for '${sessionId.value}': $res")
        }
        return RepairReport(turnId, openCalls, openApprovals.map { it.approvalId })
    }

    private fun buildRepairEvents(
        sessionId: SessionId,
        turnId: TurnId,
        spanId: String,
        openCalls: List<String>,
        openApprovals: List<OpenApprovalState>,
        now: Long,
        redactor: RecordRedactor,
    ): List<PendingEvent> = buildList {
        val stream = StreamId.forSession(sessionId)
        for (a in openApprovals) {
            add(
                SessionEventCodec.encode(
                    stream, KernelEvent.ApprovalDecided(a.turnId, a.approvalId, ApprovalState.DENIED, decidedBy = REASON_PROCESS_ENDED, reason = "Process ended before approval decision."),
                    a.turnId, spanId, now, redactor,
                ),
            )
        }
        add(SessionEventCodec.encode(stream, KernelEvent.TurnRepaired(turnId, spanId, REASON_PROCESS_ENDED, openCalls, openApprovals.map { it.approvalId }), turnId, spanId, now, redactor))
        add(
            SessionEventCodec.encode(
                stream,
                KernelEvent.TurnFinished(
                    turnId, spanId, TurnStatus.INTERRUPTED, "", REASON_PROCESS_ENDED,
                    "Turn interrupted by process termination.", true,
                    outcome = RuntimeCompletionOutcome.BLOCKED, origin = CompletionOrigin.CRASH_REPAIRED,
                ),
                turnId, spanId, now, redactor,
            ),
        )
    }
}
