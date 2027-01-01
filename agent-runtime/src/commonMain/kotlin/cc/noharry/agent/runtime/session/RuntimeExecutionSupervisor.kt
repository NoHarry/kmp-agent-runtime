@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.session

import cc.noharry.agent.session.CancelResult
import cc.noharry.agent.session.ExecutionLimits
import cc.noharry.agent.session.ExecutionSupervisor
import cc.noharry.agent.session.InterruptResult
import cc.noharry.agent.session.ResourceSnapshot
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.store.TreeId

internal data class TreeTurnCounts(
    val runningTurns: Int,
    val runningChildTurns: Int,
    val reservedSlots: Int,
    val queuedTurns: Int,
)

/** Authoritative Ring-1 implementation of [ExecutionSupervisor]. */
internal class RuntimeExecutionSupervisor(
    private val directory: SessionDirectory,
    private val sessionTree: RuntimeSessionTree,
    private val limits: ExecutionLimits,
    private val treeTurnCounts: suspend (TreeId) -> TreeTurnCounts,
    private val requestInterruptSession: suspend (SessionId, String) -> Boolean,
    private val interruptSession: suspend (SessionId, String) -> Boolean,
) : ExecutionSupervisor {
    override suspend fun resources(sessionId: SessionId): ResourceSnapshot {
        val record = directory.resolveSummaryRecord(sessionId)
        val depth = directory.depthOf(sessionId)
        val counts = treeTurnCounts(record.treeId)
        return ResourceSnapshot(
            treeId = record.treeId,
            depth = depth,
            maxDepth = limits.maxDepth,
            runningTurns = counts.runningTurns,
            runningChildTurns = counts.runningChildTurns,
            reservedSlots = counts.reservedSlots,
            queuedTurns = counts.queuedTurns,
            maxConcurrentChildTurns = limits.maxConcurrentChildTurns,
        )
    }

    override suspend fun requestInterrupt(sessionId: SessionId, reason: String): InterruptResult {
        directory.resolveSummaryRecord(sessionId)
        return InterruptResult(sessionId, requestInterruptSession(sessionId, reason))
    }

    override suspend fun interrupt(sessionId: SessionId, reason: String): InterruptResult {
        directory.resolveSummaryRecord(sessionId)
        return InterruptResult(sessionId, interruptSession(sessionId, reason))
    }

    override suspend fun cancelSubtree(sessionId: SessionId, reason: String): CancelResult {
        val record = directory.resolveSummaryRecord(sessionId)
        val subtree = sessionTree.collectSubtree(record.treeId, sessionId)
        val cancelled = mutableListOf<SessionId>()
        for (node in subtree.asReversed()) {
            if (interruptSession(node.sessionId, reason)) cancelled += node.sessionId
        }
        return CancelResult(cancelled)
    }
}
