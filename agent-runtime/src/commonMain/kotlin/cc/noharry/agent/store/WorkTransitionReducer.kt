package cc.noharry.agent.store

/** Distinguishes strict validation of new transactions from lossless replay of already-committed WAL frames. */
internal enum class WorkTransitionMode {
    LIVE_COMMIT,
    HISTORICAL_REPLAY,
}

/**
 * Shared pure-Kotlin durable work-item state reducer used identically by [MemorySessionStore] and
 * [cc.noharry.agent.store.file.engine.FlogSessionStore].
 *
 * - Under [WorkTransitionMode.LIVE_COMMIT], enforces strict claim exclusivity, token ownership, and
 *   explicit conditional takeover inside the atomic single-writer transaction overlay.
 * - Under [WorkTransitionMode.HISTORICAL_REPLAY], faithfully replays historically committed `1.0.x`
 *   frames (such as null-token `Complete`/`Consume` or direct `PENDING -> Consume`) without resurrecting work.
 */
internal object WorkTransitionReducer {
    private val PENDING_OR_CLAIMED = setOf(WorkStatus.PENDING, WorkStatus.CLAIMED)
    private val COMPLETABLE = setOf(WorkStatus.PENDING, WorkStatus.CLAIMED, WorkStatus.CONSUMED)
    private val TERMINAL = setOf(WorkStatus.COMPLETED, WorkStatus.CANCELLED)

    fun reduce(
        treeId: TreeId,
        current: WorkItem?,
        change: WorkChange,
        mode: WorkTransitionMode,
        allowedWorkNamespaces: Set<String>? = null,
    ): WorkItem? {
        if (mode == WorkTransitionMode.LIVE_COMMIT && allowedWorkNamespaces != null) {
            val targetStream = if (change is WorkChange.Enqueue) change.targetStreamId else current?.targetStreamId
            if (targetStream == null || !isPhysicalStreamInNamespaces(targetStream, allowedWorkNamespaces)) return null
        }
        return when (change) {
            is WorkChange.Enqueue -> reduceEnqueue(treeId, current, change, mode)
            is WorkChange.Claim -> reduceClaim(current, change, mode)
            is WorkChange.Consume -> reduceConsume(current, change, mode)
            is WorkChange.Complete -> reduceComplete(current, change, mode)
            is WorkChange.Cancel -> reduceCancel(current, change)
        }
    }

    /** Exact namespace-scope check for physical `ext:<name>` streams (dot-delimited prefix). */
    fun isPhysicalStreamInNamespaces(streamId: StreamId, allowedNamespaces: Set<String>): Boolean {
        if (!streamId.value.startsWith("ext:")) return false
        val logical = streamId.value.removePrefix("ext:")
        if (logical.isBlank() || ':' in logical) return false
        val prefix = logical.substringBefore('.')
        return logical in allowedNamespaces || prefix in allowedNamespaces
    }

    private fun reduceEnqueue(
        treeId: TreeId,
        current: WorkItem?,
        change: WorkChange.Enqueue,
        mode: WorkTransitionMode,
    ): WorkItem? {
        if (current != null && mode == WorkTransitionMode.LIVE_COMMIT) return null
        return WorkItem(
            deliveryId = change.deliveryId,
            treeId = treeId,
            targetStreamId = change.targetStreamId,
            kind = change.kind,
            payloadJson = change.payloadJson,
            status = WorkStatus.PENDING,
            createdAtEpochMillis = change.recordedAtEpochMillis,
            updatedAtEpochMillis = change.recordedAtEpochMillis,
        )
    }

    private fun reduceClaim(
        current: WorkItem?,
        change: WorkChange.Claim,
        mode: WorkTransitionMode,
    ): WorkItem? {
        if (current == null || current.status !in PENDING_OR_CLAIMED) return null
        if (mode == WorkTransitionMode.LIVE_COMMIT) {
            when (current.status) {
                WorkStatus.PENDING -> if (change.expectedPreviousToken != null) return null
                WorkStatus.CLAIMED -> {
                    if (!change.allowTakeover) return null
                    if (change.expectedPreviousToken != null && change.expectedPreviousToken != current.claimToken) {
                        return null
                    }
                }
                else -> return null
            }
        }
        return current.copy(
            status = WorkStatus.CLAIMED,
            claimToken = change.claimToken,
            claimedBy = change.claimedBy,
            updatedAtEpochMillis = change.recordedAtEpochMillis,
        )
    }

    private fun reduceConsume(
        current: WorkItem?,
        change: WorkChange.Consume,
        mode: WorkTransitionMode,
    ): WorkItem? {
        if (current == null || current.status !in PENDING_OR_CLAIMED) return null
        if (mode == WorkTransitionMode.LIVE_COMMIT) {
            if (current.status != WorkStatus.CLAIMED) return null
            if (change.claimToken == null || change.claimToken != current.claimToken) return null
        } else if (current.status == WorkStatus.CLAIMED && change.claimToken != null && change.claimToken != current.claimToken) {
            return null
        }
        return current.copy(status = WorkStatus.CONSUMED, updatedAtEpochMillis = change.recordedAtEpochMillis)
    }

    private fun reduceComplete(
        current: WorkItem?,
        change: WorkChange.Complete,
        mode: WorkTransitionMode,
    ): WorkItem? {
        if (current == null || current.status !in COMPLETABLE) return null
        if (mode == WorkTransitionMode.LIVE_COMMIT) {
            when (current.status) {
                WorkStatus.PENDING -> if (change.claimToken != null) return null
                WorkStatus.CLAIMED -> if (change.claimToken == null || change.claimToken != current.claimToken) return null
                WorkStatus.CONSUMED -> if (change.claimToken != null && current.claimToken != null && change.claimToken != current.claimToken) return null
                else -> return null
            }
        } else if (current.status == WorkStatus.CLAIMED && change.claimToken != null && change.claimToken != current.claimToken) {
            return null
        }
        return current.copy(status = WorkStatus.COMPLETED, updatedAtEpochMillis = change.recordedAtEpochMillis)
    }

    private fun reduceCancel(current: WorkItem?, change: WorkChange.Cancel): WorkItem? {
        if (current == null || current.status in TERMINAL) return null
        return current.copy(status = WorkStatus.CANCELLED, updatedAtEpochMillis = change.recordedAtEpochMillis)
    }
}
