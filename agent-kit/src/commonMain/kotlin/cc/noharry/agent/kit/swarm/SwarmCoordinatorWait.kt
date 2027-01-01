@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.swarm

import cc.noharry.agent.kit.board.BoardMessage
import cc.noharry.agent.kit.execution.AssignmentResult
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.merge
import kotlinx.coroutines.withTimeoutOrNull

@ExperimentalAgentRuntimeApi
internal data class SwarmCoordinatorWaitResult(
    val headSeq: Long,
    val timedOut: Boolean,
    val activeRunningCount: Int,
    val parkedCount: Int,
    val messages: List<BoardMessage>,
    val settledResults: List<AssignmentResult> = emptyList(),
)

/**
 * Pure-KMP read-only coordinator waiter returning immediately once new visible board messages
 * (`seq > sinceSeq`), newly settled assignment results, or full swarm quiescence arrive.
 */
@ExperimentalAgentRuntimeApi
internal suspend fun awaitCoordinatorSwarmUpdate(
    coordinator: SwarmCoordinator,
    treeId: TreeId,
    sinceSeq: Long?,
    timeoutMillis: Long = DEFAULT_COORDINATOR_WAIT_MS,
): SwarmCoordinatorWaitResult {
    val effectiveSince = sinceSeq?.coerceAtLeast(0L) ?: 0L
    val boundedTimeout = timeoutMillis.coerceIn(MIN_COORDINATOR_WAIT_MS, MAX_COORDINATOR_WAIT_MS)
    pollCoordinatorState(coordinator, treeId, effectiveSince)?.let { return it }
    val ticker = flow {
        while (true) {
            delay(POLL_FALLBACK_MS)
            emit(treeId)
        }
    }
    var settled: SwarmCoordinatorWaitResult? = null
    val completed = withTimeoutOrNull(boundedTimeout) {
        merge(coordinator.treeSignals.filter { it == treeId }, ticker).first {
            settled = pollCoordinatorState(coordinator, treeId, effectiveSince)
            settled != null
        }
        true
    } != null
    settled?.let { return it }
    return snapshotCoordinatorResult(coordinator, treeId, effectiveSince, allowTimeout = !completed)
}

@ExperimentalAgentRuntimeApi
private suspend fun pollCoordinatorState(
    coordinator: SwarmCoordinator,
    treeId: TreeId,
    sinceSeq: Long,
): SwarmCoordinatorWaitResult? {
    val st = coordinator.status(treeId)
    val snap = coordinator.board.snapshot(treeId)
    val visible = snap.messages.filter { it.seq > sinceSeq && it.isVisibleTo("coordinator") }
    val results = coordinator.unconsumedSettledResults(treeId)
    if (visible.isEmpty() && results.isEmpty() && st.activeRunningCount > 0) return null
    val page = selectPage(visible)
    val cursorSeq = computeCursorSeq(snap.headSeq, visible, page)
    return SwarmCoordinatorWaitResult(cursorSeq, timedOut = false, st.activeRunningCount, st.parkedCount, page, results)
}

@ExperimentalAgentRuntimeApi
private suspend fun snapshotCoordinatorResult(
    coordinator: SwarmCoordinator,
    treeId: TreeId,
    sinceSeq: Long,
    allowTimeout: Boolean,
): SwarmCoordinatorWaitResult {
    val st = coordinator.status(treeId)
    val snap = coordinator.board.snapshot(treeId)
    val visible = snap.messages.filter { it.seq > sinceSeq && it.isVisibleTo("coordinator") }
    val results = coordinator.unconsumedSettledResults(treeId)
    val page = selectPage(visible)
    val cursorSeq = computeCursorSeq(snap.headSeq, visible, page)
    return SwarmCoordinatorWaitResult(
        headSeq = cursorSeq,
        timedOut = allowTimeout && page.isEmpty() && results.isEmpty() && st.activeRunningCount > 0,
        activeRunningCount = st.activeRunningCount,
        parkedCount = st.parkedCount,
        messages = page,
        settledResults = results,
    )
}

private fun selectPage(visible: List<BoardMessage>): List<BoardMessage> =
    visible.take(MAX_WAIT_MESSAGES)

private fun computeCursorSeq(
    boardHeadSeq: Long,
    visible: List<BoardMessage>,
    page: List<BoardMessage>,
): Long = if (visible.size > MAX_WAIT_MESSAGES && page.isNotEmpty()) page.last().seq else boardHeadSeq

internal const val DEFAULT_COORDINATOR_WAIT_MS: Long = 60_000L
private const val MIN_COORDINATOR_WAIT_MS: Long = 1_000L
private const val MAX_COORDINATOR_WAIT_MS: Long = 600_000L
private const val POLL_FALLBACK_MS: Long = 500L
private const val MAX_WAIT_MESSAGES: Int = 50
