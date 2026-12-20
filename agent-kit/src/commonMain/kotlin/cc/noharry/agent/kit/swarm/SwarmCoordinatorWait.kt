package cc.noharry.agent.kit.swarm

import cc.noharry.agent.kit.board.BoardMessage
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
)

/**
 * Pure-KMP coroutine waiter allowing the root coordinator session (`caller == treeId`) to call
 * `swarm_wait` cleanly without bash `sleep` loops. Returns immediately once any new visible board
 * message (`seq > sinceSeq`) arrives or all active swarm members settle (parked/closed/failed).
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
    // Read roster status BEFORE board snapshot so any message posted right as a worker finishes is visible.
    val st = coordinator.status(treeId)
    val snap = coordinator.board.snapshot(treeId)
    val visible = snap.messages.filter { it.seq > sinceSeq && it.isVisibleTo("coordinator") }
    if (visible.isEmpty() && st.activeRunningCount > 0) return null
    val page = selectPage(visible)
    val cursorSeq = computeCursorSeq(snap.headSeq, visible, page)
    return SwarmCoordinatorWaitResult(cursorSeq, timedOut = false, st.activeRunningCount, st.parkedCount, page)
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
    val page = selectPage(visible)
    val cursorSeq = computeCursorSeq(snap.headSeq, visible, page)
    return SwarmCoordinatorWaitResult(
        headSeq = cursorSeq,
        timedOut = allowTimeout && page.isEmpty() && st.activeRunningCount > 0,
        activeRunningCount = st.activeRunningCount,
        parkedCount = st.parkedCount,
        messages = page,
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
