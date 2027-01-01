@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.swarm

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.kit.board.BoardMemberRecord
import cc.noharry.agent.kit.board.BoardMemberState
import cc.noharry.agent.kit.board.BoardMessage
import cc.noharry.agent.kit.board.BoardMutationResult
import cc.noharry.agent.kit.board.BoardService
import cc.noharry.agent.kit.board.BoardSnapshot
import cc.noharry.agent.kit.board.BoardWakeReservation
import cc.noharry.agent.kit.execution.AssignmentResultStatus
import cc.noharry.agent.kit.execution.ExecutionSnapshot
import cc.noharry.agent.kit.subagent.AgentProfilePolicy
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnLookup
import cc.noharry.agent.store.TreeId

/** Planned wake launch constructed during recovery or reconciliation to run outside locks. */
internal data class PlannedWakeLaunch(
    val treeId: TreeId,
    val member: BoardMemberRecord,
    val policy: AgentProfilePolicy,
    val prompt: String,
    val reservation: BoardWakeReservation?,
    val messages: List<BoardMessage>,
    val expectedGeneration: Long,
    val initialRequestId: String? = null,
)

/**
 * Pure Ring-2 crash recovery engine for [SwarmCoordinator] built SOLELY over Ring-1 public
 * `TurnOutcomeReader` (zero raw `v2.turn.*` parsing and zero copied TurnId hashing).
 */
internal object SwarmRecovery {
    internal suspend fun recoverPendingWakes(
        treeId: TreeId,
        snap: BoardSnapshot,
        execSnap: ExecutionSnapshot,
        runtime: AgentRuntime,
        board: BoardService,
        config: SwarmConfig,
        resolvePolicy: suspend (TreeId, BoardMemberRecord) -> AgentProfilePolicy,
        isBusy: suspend (String) -> Boolean = { false },
    ): List<PlannedWakeLaunch> {
        val launches = mutableListOf<PlannedWakeLaunch>()
        for (resv in snap.pendingWakes()) {
            if (isBusy(resv.memberId)) continue
            val member = snap.members[resv.memberId]
            if (member == null || member.state == BoardMemberState.CLOSED || member.generation > resv.generation) {
                requireApplied("complete stale wake '${resv.wakeId}'", board.completeWake(treeId, resv.wakeId, resv.memberId, resv.generation))
                continue
            }
            when (val lookup = runtime.turnOutcomes.resolveRequest(SessionId(member.sessionId), resv.wakeId)) {
                is TurnLookup.Finished -> {
                    val failed = lookup.outcome.status == TurnStatus.FAILED
                    settleRecoveredWake(treeId, resv, lookup.outcome.turnId.value, failed, board)
                }
                is TurnLookup.Running -> continue
                is TurnLookup.Indeterminate -> {
                    settleRecoveredWake(treeId, resv, lookup.turnId?.value, failed = false, board = board)
                }
                TurnLookup.NotStarted -> {
                    val attemptId = "g${resv.generation}"
                    val assign = execSnap.assignments["asg:${member.sessionId}"]
                    if (assign != null && attemptId in assign.settledAttemptIds) {
                        val res = assign.latestResult?.takeIf { it.attemptId == attemptId }
                        settleRecoveredWake(treeId, resv, res?.turnId, res?.status == AssignmentResultStatus.FAILED, board)
                    } else {
                        val messages = snap.messagesBySeqs(member.memberId, resv.messageSeqs)
                        val remaining = snap.unreadWakeMessagesFor(member.copy(parkedSinceSeq = resv.upToSeq)).size
                        val prompt = SwarmPromptFormatter.formatReservedWake(member, messages, config.maxWakeBatchChars, remaining)
                        launches += PlannedWakeLaunch(treeId, member, resolvePolicy(treeId, member), prompt, resv, messages, resv.generation)
                    }
                }
            }
        }
        launches += recoverOrSettleStrandedMembers(treeId, execSnap, runtime, board, resolvePolicy, isBusy)
        return launches
    }

    private suspend fun settleRecoveredWake(
        treeId: TreeId,
        resv: BoardWakeReservation,
        turnId: String?,
        failed: Boolean,
        board: BoardService,
    ) {
        val latest = board.snapshot(treeId).members[resv.memberId]
        if (latest != null && latest.state != BoardMemberState.CLOSED) {
            val settledSeq = maxOf(latest.deliveredThroughSeq, resv.upToSeq)
            val nextGen = maxOf(latest.generation, resv.generation) + 1L
            if (failed) {
                if (latest.state != BoardMemberState.FAILED) {
                    requireApplied("fail recovered member '${latest.memberId}'", board.failMember(treeId, latest.memberId, nextGen, "Recovered failed wake turn $turnId", turnId, settledSeq))
                }
            } else if (latest.state != BoardMemberState.PARKED) {
                requireApplied("park recovered member '${latest.memberId}'", board.parkMember(treeId, latest.memberId, nextGen, settledSeq, latest.mentionsOnly, turnId))
            }
        }
        requireApplied("complete recovered wake '${resv.wakeId}'", board.completeWake(treeId, resv.wakeId, resv.memberId, resv.generation, turnId = turnId))
    }

    private suspend fun recoverOrSettleStrandedMembers(
        treeId: TreeId,
        execSnap: ExecutionSnapshot,
        runtime: AgentRuntime,
        board: BoardService,
        resolvePolicy: suspend (TreeId, BoardMemberRecord) -> AgentProfilePolicy,
        isBusy: suspend (String) -> Boolean,
    ): List<PlannedWakeLaunch> {
        val snap = board.snapshot(treeId)
        val pendingMemberIds = snap.pendingWakes().mapTo(HashSet()) { it.memberId }
        val launches = mutableListOf<PlannedWakeLaunch>()
        for (m in snap.members.values) {
            if (isBusy(m.memberId) || m.memberId in pendingMemberIds) continue
            if (m.state != BoardMemberState.REGISTERED && m.state != BoardMemberState.READY) continue
            val wakeReqId = snap.wakeReservations.values.lastOrNull { it.memberId == m.memberId && it.generation == m.generation }?.wakeId
            val reqId = wakeReqId ?: initialLaunchRequestId(m.memberId, m.generation)
            when (val lookup = runtime.turnOutcomes.resolveRequest(SessionId(m.sessionId), reqId)) {
                TurnLookup.NotStarted -> recoverNotStartedStrandedMember(treeId, m, reqId, execSnap, board, resolvePolicy)?.let(launches::add)
                is TurnLookup.Running -> continue
                is TurnLookup.Finished -> {
                    val nextGen = m.generation + 1L
                    val res = if (lookup.outcome.status == TurnStatus.FAILED) {
                        board.failMember(treeId, m.memberId, nextGen, lookup.outcome.error?.message ?: "Recovered failed turn", lookup.outcome.turnId.value, m.deliveredThroughSeq)
                    } else {
                        board.parkMember(treeId, m.memberId, nextGen, m.deliveredThroughSeq, m.mentionsOnly, lookup.outcome.turnId.value)
                    }
                    requireSettled(treeId, board, m.memberId, m.generation, "settle stranded member '${m.memberId}'", res)
                }
                is TurnLookup.Indeterminate -> {
                    requireSettled(treeId, board, m.memberId, m.generation, "park indeterminate member '${m.memberId}'", board.parkMember(treeId, m.memberId, m.generation + 1L, m.deliveredThroughSeq, m.mentionsOnly, lookup.turnId?.value))
                }
            }
        }
        return launches
    }

    private suspend fun recoverNotStartedStrandedMember(
        treeId: TreeId,
        m: BoardMemberRecord,
        reqId: String,
        execSnap: ExecutionSnapshot,
        board: BoardService,
        resolvePolicy: suspend (TreeId, BoardMemberRecord) -> AgentProfilePolicy,
    ): PlannedWakeLaunch? {
        val attemptId = "g${m.generation}"
        val assign = execSnap.assignments["asg:${m.sessionId}"]
        if (assign != null && attemptId in assign.settledAttemptIds) {
            val res = assign.latestResult?.takeIf { it.attemptId == attemptId }
            val mutation = if (res?.status == AssignmentResultStatus.FAILED) {
                board.failMember(treeId, m.memberId, m.generation + 1L, res.errorMessage ?: "Recovered failed attempt", res.turnId, m.deliveredThroughSeq)
            } else {
                board.parkMember(treeId, m.memberId, m.generation + 1L, m.deliveredThroughSeq, m.mentionsOnly, res?.turnId)
            }
            requireSettled(treeId, board, m.memberId, m.generation, "settle pre-settled member '${m.memberId}'", mutation)
            return null
        }
        val initPrompt = m.initialPrompt?.takeIf(String::isNotBlank)
        if (m.state == BoardMemberState.REGISTERED && initPrompt != null) {
            return PlannedWakeLaunch(treeId, m, resolvePolicy(treeId, m), initPrompt, null, emptyList(), m.generation, reqId)
        }
        requireSettled(treeId, board, m.memberId, m.generation, "park stranded member '${m.memberId}'", board.parkMember(treeId, m.memberId, m.generation + 1L, m.deliveredThroughSeq, m.mentionsOnly, null))
        return null
    }

    private suspend fun requireSettled(
        treeId: TreeId,
        board: BoardService,
        memberId: String,
        priorGeneration: Long,
        action: String,
        result: BoardMutationResult,
    ) {
        if (result is BoardMutationResult.Applied) return
        val current = board.snapshot(treeId).members[memberId]
        if (current != null && (current.generation > priorGeneration || current.state == BoardMemberState.CLOSED)) return
        requireApplied(action, result)
    }

    private fun requireApplied(action: String, result: BoardMutationResult) {
        check(result is BoardMutationResult.Applied) { "SwarmRecovery failed to $action: $result" }
    }

    internal fun initialLaunchRequestId(memberId: String, generation: Long = 0L): String = "init:$memberId:$generation"

    internal fun computeStall(treeId: TreeId, snap: BoardSnapshot, st: SwarmStatusSnapshot, config: SwarmConfig, now: Long): SwarmStallReport? {
        val nonClosed = st.members.filter { it.state != BoardMemberState.CLOSED }
        if (nonClosed.isEmpty() || st.activeRunningCount > 0 || st.pendingWakeCount > 0) return null
        val openTasks = snap.activeTasks().map { it.taskId }
        val hasFailed = nonClosed.any { it.state == BoardMemberState.FAILED || it.state == BoardMemberState.BLOCKED }
        if (!hasFailed && !(nonClosed.all { it.state == BoardMemberState.PARKED } && openTasks.isNotEmpty())) return null
        val lastTs = maxOf(snap.messages.maxOfOrNull { it.recordedAtEpochMillis } ?: 0L, nonClosed.maxOfOrNull { it.lastActivityEpochMillis } ?: 0L)
        if (now - lastTs < config.stallTimeoutMillis) return null
        val reason = if (hasFailed) "Swarm has failed/blocked member(s) with no active workers." else "All ${nonClosed.size} member(s) parked with ${openTasks.size} open task(s) for ${now - lastTs}ms."
        return SwarmStallReport(treeId.value, snap.headSeq, now, reason, nonClosed.map { it.memberId }, openTasks)
    }
}
