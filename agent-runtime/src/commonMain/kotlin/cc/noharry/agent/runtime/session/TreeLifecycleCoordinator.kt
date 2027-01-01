@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.session

import cc.noharry.agent.session.SessionId
import cc.noharry.agent.store.SessionStore
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * Linearization boundary for tree lifecycle mutations (`createChild`, `closeSubtree`) and per-session
 * turn admission/repair, ensuring zero TOCTOU windows without holding locks across model or tool I/O.
 */
internal class TreeLifecycleCoordinator(private val store: SessionStore) {
    private val mapMutex = Mutex()
    private val treeLocks = hashMapOf<TreeId, Mutex>()
    private val sessionLocks = hashMapOf<SessionId, Mutex>()

    suspend fun <T> withTreeLock(treeId: TreeId, block: suspend () -> T): T {
        val lock = mapMutex.withLock { treeLocks.getOrPut(treeId) { Mutex() } }
        return lock.withLock { block() }
    }

    suspend fun <T> withSessionAdmissionLock(sessionId: SessionId, block: suspend () -> T): T {
        val lock = mapMutex.withLock { sessionLocks.getOrPut(sessionId) { Mutex() } }
        return lock.withLock { block() }
    }

    suspend fun isSessionClosed(treeId: TreeId, sessionId: SessionId): Boolean {
        val rec = store.getSummary(sessionId, includeDeleted = true) ?: return true
        if (rec.deleted) return true
        return store.loadEvents(treeId, StreamId.forSession(sessionId)).any { it.type == EventTypes.SESSION_CLOSED }
    }

    /** Returns true if [sessionId] or any of its ancestors up to root is deleted or durably closed. */
    suspend fun isAncestorOrSelfClosed(treeId: TreeId, sessionId: SessionId): Boolean {
        var cur: SessionId? = sessionId
        val visited = hashSetOf<SessionId>()
        while (cur != null && visited.add(cur)) {
            val rec = store.getSummary(cur, includeDeleted = true) ?: return true
            if (rec.deleted) return true
            if (store.loadEvents(treeId, StreamId.forSession(cur)).any { it.type == EventTypes.SESSION_CLOSED }) {
                return true
            }
            cur = rec.parentSessionId
        }
        return false
    }
}
