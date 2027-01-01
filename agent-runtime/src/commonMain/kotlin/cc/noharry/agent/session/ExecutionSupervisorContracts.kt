@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.session

import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.store.TreeId

/** Host-configurable Ring-1 tree execution guardrails (depth and active child concurrency). */
data class ExecutionLimits(
    val maxDepth: Int = DEFAULT_MAX_DEPTH,
    val maxConcurrentChildTurns: Int = DEFAULT_MAX_CONCURRENT_CHILD_TURNS,
) {
    init {
        require(maxDepth in 1..SAFETY_MAX_DEPTH) {
            "ExecutionLimits.maxDepth must be in 1..$SAFETY_MAX_DEPTH."
        }
        require(maxConcurrentChildTurns >= 1) {
            "ExecutionLimits.maxConcurrentChildTurns must be >= 1."
        }
    }

    companion object {
        const val DEFAULT_MAX_DEPTH: Int = 1
        const val SAFETY_MAX_DEPTH: Int = 32
        const val DEFAULT_MAX_CONCURRENT_CHILD_TURNS: Int = 6
    }
}

/** Structured resource telemetry for a session's tree (single source of truth from Ring-1). */
@ExperimentalAgentRuntimeApi
data class ResourceSnapshot(
    val treeId: TreeId,
    val depth: Int,
    val maxDepth: Int,
    val runningTurns: Int,
    val runningChildTurns: Int,
    val reservedSlots: Int,
    val queuedTurns: Int,
    val maxConcurrentChildTurns: Int,
)

/** Outcome of interrupting one session's active and queued turns. */
@ExperimentalAgentRuntimeApi
data class InterruptResult(
    val sessionId: SessionId,
    val wasRunning: Boolean,
)

/** Outcome of cancelling active/queued execution across a session subtree. */
@ExperimentalAgentRuntimeApi
data class CancelResult(
    val cancelledSessionIds: List<SessionId>,
)

/** Typed capacity rejection thrown when a tree's concurrent child execution limit is exhausted. */
@ExperimentalAgentRuntimeApi
class CapacityExhaustedException(message: String) : IllegalStateException(message)

/**
 * Ring-1 execution supervision primitive exposing authoritative tree resource snapshots and
 * cascading turn cancellation without coupling to Ring-2 scheduling policies.
 */
@ExperimentalAgentRuntimeApi
interface ExecutionSupervisor {
    suspend fun resources(sessionId: SessionId): ResourceSnapshot

    /** Non-blocking interruption signal (safe even from inside lifecycle hooks). */
    suspend fun requestInterrupt(sessionId: SessionId, reason: String = "Interrupted"): InterruptResult

    /** Signals interruption and awaits termination unless invoked reentrantly from inside the same execution. */
    suspend fun interrupt(sessionId: SessionId, reason: String = "Interrupted"): InterruptResult

    suspend fun cancelSubtree(sessionId: SessionId, reason: String = "Cancelled"): CancelResult
}
