package cc.noharry.agent.appserver.core

import cc.noharry.agent.appserver.rpc.RpcErrorMapper
import kotlin.concurrent.atomics.AtomicInt
import kotlin.concurrent.atomics.AtomicReference
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull

/** Each transition fences admission immediately. Hooks and teardown run under one serial owner. */
@OptIn(ExperimentalAtomicApi::class)
internal class ServerLifecycle {
    private enum class Phase { ACTIVE, SUSPENDING, SUSPENDED, RESUMING, SHUTDOWN }
    private class State(val phase: Phase, val resumeJob: Job? = null)
    private val state = AtomicReference(State(Phase.ACTIVE))
    private val inFlightAdmissions = AtomicInt(0)
    private val lifecycleMutex = Mutex()
    private val stopped = CompletableDeferred<Unit>()

    private fun transition(next: State): Boolean {
        while (true) {
            val prev = state.load()
            if (prev.phase == Phase.SHUTDOWN) return false
            if (state.compareAndSet(prev, next)) {
                prev.resumeJob?.cancel()
                return true
            }
        }
    }

    fun isAcceptingTurns(): Boolean = state.load().phase == Phase.ACTIVE

    fun requireActive() {
        if (!isAcceptingTurns()) throw RpcErrorMapper.rejected("SERVER_SUSPENDING", "Server is draining for background suspension.")
    }

    suspend fun <T> admit(block: suspend () -> T): T {
        // Detached recovery runners may be scheduled by a resume hook before all hooks have returned.
        state.load().resumeJob?.takeUnless { it === currentCoroutineContext()[Job] }?.join()
        inFlightAdmissions.fetchAndAdd(1)
        try {
            requireActive()
            return block()
        } finally {
            inFlightAdmissions.fetchAndAdd(-1)
        }
    }

    suspend fun prepare(timeoutMillis: Long, prepareHooks: suspend () -> Unit, drain: suspend () -> Boolean): Boolean {
        val mine = State(Phase.SUSPENDING)
        if (!transition(mine)) return stopped.isCompleted
        return withTimeoutOrNull(timeoutMillis.coerceAtLeast(1L)) {
            lifecycleMutex.withLock {
                if (state.load() !== mine) return@withLock false
                prepareHooks()
                while (state.load() === mine) {
                    if (inFlightAdmissions.load() == 0 && drain()) {
                        return@withLock state.compareAndSet(mine, State(Phase.SUSPENDED))
                    }
                    delay(10L)
                }
                false
            }
        } ?: false
    }

    fun resume(scope: CoroutineScope, hooks: suspend () -> Unit) {
        scope.launch(start = CoroutineStart.UNDISPATCHED) {
            val mine = State(Phase.RESUMING, currentCoroutineContext()[Job])
            if (!transition(mine)) return@launch
            lifecycleMutex.withLock {
                if (state.load() !== mine) return@withLock
                val next = if (runCatching { hooks() }.isSuccess) Phase.ACTIVE else Phase.SUSPENDED
                state.compareAndSet(mine, State(next))
            }
        }
    }

    suspend fun shutdown(stop: suspend () -> Unit) = withContext(NonCancellable) {
        if (!transition(State(Phase.SHUTDOWN))) return@withContext stopped.await()
        try {
            lifecycleMutex.withLock {
                while (inFlightAdmissions.load() > 0) delay(5L)
                stop()
            }
            stopped.complete(Unit)
            Unit
        } catch (error: Throwable) {
            stopped.completeExceptionally(error)
            throw error
        }
    }
}
