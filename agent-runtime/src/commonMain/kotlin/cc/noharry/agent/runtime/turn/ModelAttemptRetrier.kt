@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.NoticeKind
import cc.noharry.agent.runtime.session.KernelEvent
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import kotlin.math.roundToLong
import kotlin.random.Random
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout

/**
 * Frontier-aligned exponential-backoff retry loop for transient recoverable model failures:
 * - Transport drops / premature stream EOF / provider timeouts: up to 4 retries (5 attempts, 0.5s..4s).
 * - HTTP 429 rate limits / HTTP 5xx server overload: up to 5 retries (6 attempts, 2s..24s, ~54s window).
 * - Applies ±20% anti-thundering-herd jitter and honors server `Retry-After` hints bounded by turn deadline.
 */
internal class ModelAttemptRetrier(
    private val maxTransportRetries: Int = DEFAULT_MAX_TRANSPORT_RETRIES,
    private val maxOverloadRetries: Int = DEFAULT_MAX_OVERLOAD_RETRIES,
    private val sleepMillis: suspend (Long) -> Unit = { ms -> delay(ms) },
    private val jitterFactor: () -> Double = { Random.nextDouble(MIN_JITTER_FACTOR, MAX_JITTER_FACTOR) },
) {
    init {
        require(maxTransportRetries >= 0 && maxOverloadRetries >= 0) { "Retry limits must not be negative." }
    }

    suspend fun executeWithRetry(
        state: TurnState,
        round: Int,
        baseAttemptId: String,
        exec: TurnExecCtx,
        remainingMillis: (TurnState) -> Long?,
        commitRetryNotice: suspend (KernelEvent.NoticeRecorded) -> Unit,
        runSingleAttempt: suspend (attemptId: String) -> TurnCommand,
    ): TurnCommand {
        var retryOrdinal = 0
        while (true) {
            val attemptId = if (retryOrdinal == 0) baseAttemptId else "$baseAttemptId:retry$retryOrdinal"
            val result = runSingleAttempt(attemptId)
            if (result !is TurnCommand.ModelFailed || !isRetryableTransientFailure(result)) return result
            val limit = maxRetriesFor(result.code)
            if (retryOrdinal >= limit) return result
            val nextRetry = retryOrdinal + 1
            val backoffMs = computeDelayMillis(result.code, nextRetry, result.message)
            val remaining = remainingMillis(state)
            if (remaining != null && remaining <= backoffMs + MIN_RETRY_HEADROOM_MILLIS) return result
            commitRetryNotice(
                KernelEvent.NoticeRecorded(
                    turnId = state.turnId,
                    kind = NoticeKind.RETRY,
                    message = "Transient model failure (${result.code}); retrying round $round " +
                        "(attempt $nextRetry/$limit) in ${backoffMs}ms: ${result.message}",
                ),
            )
            val aborted = awaitRetryBackoff(backoffMs, remaining, exec)
            if (aborted != null) return aborted
            retryOrdinal = nextRetry
        }
    }

    private fun maxRetriesFor(errorCode: String): Int =
        if (isOverloadOrRateLimit(errorCode)) maxOverloadRetries else maxTransportRetries

    internal fun computeDelayMillis(errorCode: String, retryOrdinal: Int, message: String): Long {
        val baseMs = baseBackoffMillis(errorCode, retryOrdinal)
        val factor = jitterFactor().coerceIn(MIN_JITTER_FACTOR, MAX_JITTER_FACTOR)
        val jittered = (baseMs * factor).roundToLong().coerceAtLeast(MIN_BACKOFF_MILLIS)
        val retryAfter = parseRetryAfterMillis(message)
        return if (retryAfter != null) maxOf(jittered, retryAfter) else jittered
    }

    private suspend fun awaitRetryBackoff(
        backoffMs: Long,
        remaining: Long?,
        exec: TurnExecCtx,
    ): TurnCommand? = try {
        TurnEffectExecutor.runInterruptible(exec.active.interruptSignal) {
            if (remaining != null) withTimeout(remaining) { sleepMillis(backoffMs) } else sleepMillis(backoffMs)
        }
        null
    } catch (_: TimeoutCancellationException) {
        TurnCommand.BudgetExceeded(RuntimeErrorCode.MODEL_LOOP_TIMEOUT.wireCode, "Turn deadline expired during model retry backoff.")
    } catch (cancelled: CancellationException) {
        if (exec.active.interruptSignal.isCompleted) {
            TurnCommand.InterruptRequested(exec.active.interruptSignal.await())
        } else {
            throw cancelled
        }
    }

    companion object {
        const val DEFAULT_MAX_TRANSPORT_RETRIES: Int = 4
        const val DEFAULT_MAX_OVERLOAD_RETRIES: Int = 5
        private const val MIN_RETRY_HEADROOM_MILLIS: Long = 1_000L
        private const val MIN_BACKOFF_MILLIS: Long = 200L
        private const val TRANSPORT_BASE_BACKOFF_MILLIS: Long = 500L
        private const val TRANSPORT_MAX_BACKOFF_MILLIS: Long = 8_000L
        private const val OVERLOAD_BASE_BACKOFF_MILLIS: Long = 2_000L
        private const val OVERLOAD_MAX_BACKOFF_MILLIS: Long = 24_000L
        private const val MIN_RETRY_AFTER_MILLIS: Long = 500L
        private const val MAX_RETRY_AFTER_MILLIS: Long = 60_000L
        private const val MIN_JITTER_FACTOR: Double = 0.8
        private const val MAX_JITTER_FACTOR: Double = 1.2

        private val RETRY_AFTER_MS_PATTERN = Regex("""Retry-After:\s*(\d+)ms""", RegexOption.IGNORE_CASE)

        private val RETRYABLE_TRANSIENT_CODES: Set<String> = setOf(
            RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED.wireCode,
            RuntimeErrorCode.PROVIDER_RATE_LIMITED.wireCode,
            RuntimeErrorCode.PROVIDER_SERVER_ERROR.wireCode,
            RuntimeErrorCode.PROVIDER_TIMEOUT.wireCode,
        )

        internal fun isRetryableTransientFailure(cmd: TurnCommand.ModelFailed): Boolean =
            cmd.recoverable && cmd.code in RETRYABLE_TRANSIENT_CODES

        internal fun isOverloadOrRateLimit(errorCode: String): Boolean =
            errorCode == RuntimeErrorCode.PROVIDER_RATE_LIMITED.wireCode ||
                errorCode == RuntimeErrorCode.PROVIDER_SERVER_ERROR.wireCode

        internal fun baseBackoffMillis(errorCode: String, retryOrdinal: Int): Long {
            val shift = (retryOrdinal - 1).coerceIn(0, 5)
            return if (isOverloadOrRateLimit(errorCode)) {
                (OVERLOAD_BASE_BACKOFF_MILLIS shl shift).coerceAtMost(OVERLOAD_MAX_BACKOFF_MILLIS)
            } else {
                (TRANSPORT_BASE_BACKOFF_MILLIS shl shift).coerceAtMost(TRANSPORT_MAX_BACKOFF_MILLIS)
            }
        }

        internal fun parseRetryAfterMillis(message: String): Long? =
            RETRY_AFTER_MS_PATTERN.find(message)?.groupValues?.getOrNull(1)?.toLongOrNull()
                ?.coerceIn(MIN_RETRY_AFTER_MILLIS, MAX_RETRY_AFTER_MILLIS)
    }
}
