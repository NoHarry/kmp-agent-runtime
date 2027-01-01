@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.execution

import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnHandle
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Job

internal class LiveAttempt(
    val treeId: TreeId,
    val record: AssignmentRecord,
    val attemptId: String,
    val onFinished: (suspend (AssignmentResult) -> Unit)?,
) {
    val assignmentId = record.assignmentId
    val childSessionId = SessionId(record.childSessionId)
    val admitted = CompletableDeferred<Boolean>()
    val settled = CompletableDeferred<AssignmentResult>()
    var handle: TurnHandle? = null
    var job: Job? = null

    // Protected by the assignment lock. A pending cancellation owns this outcome until it commits or fails.
    var deferredOutcome: AssignmentResult? = null
}

/** Deliver only once the runner is detached and all assignment and cancellation locks have been released. */
internal class AttemptCompletion(
    private val live: LiveAttempt,
    private val result: AssignmentResult,
    private val updated: AssignmentRecord?,
) {
    suspend fun deliver(listener: ExecutionEventListener?) {
        live.settled.complete(result)
        if (updated != null) listener?.notifySettlement(live.treeId, updated, result)
        runCatching { live.onFinished?.invoke(result) }
    }
}

internal suspend fun ExecutionEventListener.notifySettlement(treeId: TreeId, record: AssignmentRecord, result: AssignmentResult) {
    runCatching { onAssignmentUpdated(treeId, record) }
    runCatching { onResultSettled(treeId, record, result) }
}
