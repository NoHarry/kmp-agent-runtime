@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.NoticeKind
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.SessionItem
import cc.noharry.agent.session.TurnEvent
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelClientException
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import cc.noharry.agent.store.MemorySessionStore
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ModelAttemptRetryTest {
    @Test
    fun transientTransportFailureRetriesAndRecoversWithoutPollutingHistory() = runTest {
        val store = MemorySessionStore()
        var attempts = 0
        val flakyModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                attempts += 1
                if (attempts == 1) {
                    emit(ModelEvent.TextDelta("partial broken output"))
                    throw ModelClientException(
                        RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED,
                        recoverable = true,
                        message = "Anthropic provider transport failed. (EOFException: unexpected EOF)",
                    )
                }
                emit(ModelEvent.TextDelta("clean recovered answer"))
                emit(ModelEvent.Completed)
            }
        }
        val runtime = DefaultAgentRuntime(store, RuntimeConfig(modelClient = flakyModel))
        try {
            val session = runtime.createSession()
            val handle = session.startTurn(TurnInput.text("solve it"))
            val events = mutableListOf<TurnEvent>()
            val collector = launch { handle.events.collect { events += it } }
            val result = handle.await()
            collector.join()

            assertEquals(TurnStatus.COMPLETED, result.status)
            assertEquals("clean recovered answer", result.finalResponse)
            assertEquals(2, attempts)
            assertTrue(events.any { it is TurnEvent.OutputInvalidated })
            val notices = session.snapshot().items.filterIsInstance<SessionItem.Notice>()
            assertTrue(notices.any { it.kind == NoticeKind.RETRY && "PROVIDER_TRANSPORT_FAILED" in it.message })
            val history = runtime.directory.project(session.id).modelHistory
            assertEquals(listOf("user", "assistant"), history.map { it.role })
        } finally {
            runtime.shutdown()
        }
    }

    @Test
    fun nonRecoverableAuthFailureFailsFastWithoutRetry() = runTest {
        val store = MemorySessionStore()
        var attempts = 0
        val authFailModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                attempts += 1
                throw ModelClientException(RuntimeErrorCode.PROVIDER_AUTH_FAILED, recoverable = false, message = "HTTP 401")
            }
        }
        val runtime = DefaultAgentRuntime(store, RuntimeConfig(modelClient = authFailModel))
        try {
            val session = runtime.createSession()
            val result = session.startTurn(TurnInput.text("hello")).await()
            assertEquals(TurnStatus.FAILED, result.status)
            assertEquals(RuntimeErrorCode.PROVIDER_AUTH_FAILED.wireCode, result.error?.code)
            assertEquals(1, attempts)
            val retryNotices = session.snapshot().items.filterIsInstance<SessionItem.Notice>().filter { it.kind == NoticeKind.RETRY }
            assertTrue(retryNotices.isEmpty())
        } finally {
            runtime.shutdown()
        }
    }

    @Test
    fun backoffSchedulesJitterAndRetryAfterHonorFrontierCurves() {
        val transportCode = RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED.wireCode
        val timeoutCode = RuntimeErrorCode.PROVIDER_TIMEOUT.wireCode
        val serverCode = RuntimeErrorCode.PROVIDER_SERVER_ERROR.wireCode
        val rateLimitCode = RuntimeErrorCode.PROVIDER_RATE_LIMITED.wireCode

        assertEquals(listOf(500L, 1_000L, 2_000L, 4_000L), (1..4).map { ModelAttemptRetrier.baseBackoffMillis(transportCode, it) })
        assertEquals(listOf(500L, 1_000L, 2_000L, 4_000L), (1..4).map { ModelAttemptRetrier.baseBackoffMillis(timeoutCode, it) })
        assertEquals(listOf(2_000L, 4_000L, 8_000L, 16_000L, 24_000L), (1..5).map { ModelAttemptRetrier.baseBackoffMillis(serverCode, it) })
        assertEquals(listOf(2_000L, 4_000L, 8_000L, 16_000L, 24_000L), (1..5).map { ModelAttemptRetrier.baseBackoffMillis(rateLimitCode, it) })

        val lowJitter = ModelAttemptRetrier(jitterFactor = { 0.8 })
        val highJitter = ModelAttemptRetrier(jitterFactor = { 1.2 })
        assertEquals(1_600L, lowJitter.computeDelayMillis(serverCode, 1, "HTTP 503"))
        assertEquals(2_400L, highJitter.computeDelayMillis(serverCode, 1, "HTTP 503"))
        assertEquals(9_500L, lowJitter.computeDelayMillis(rateLimitCode, 1, "Anthropic provider HTTP 429. Retry-After: 9500ms."))
        assertEquals(60_000L, lowJitter.computeDelayMillis(rateLimitCode, 1, "Anthropic provider HTTP 429. Retry-After: 999999ms."))

        assertTrue(ModelAttemptRetrier.isRetryableTransientFailure(TurnCommand.ModelFailed(transportCode, "eof", true)))
        assertTrue(ModelAttemptRetrier.isRetryableTransientFailure(TurnCommand.ModelFailed(serverCode, "503", true)))
        assertTrue(ModelAttemptRetrier.isRetryableTransientFailure(TurnCommand.ModelFailed(rateLimitCode, "429", true)))
        assertTrue(ModelAttemptRetrier.isRetryableTransientFailure(TurnCommand.ModelFailed(timeoutCode, "408", true)))
        assertFalse(ModelAttemptRetrier.isRetryableTransientFailure(TurnCommand.ModelFailed(transportCode, "eof", false)))
        assertFalse(
            ModelAttemptRetrier.isRetryableTransientFailure(
                TurnCommand.ModelFailed(RuntimeErrorCode.PROVIDER_CONTEXT_WINDOW_EXCEEDED.wireCode, "overflow", true),
            ),
        )
        assertFalse(
            ModelAttemptRetrier.isRetryableTransientFailure(
                TurnCommand.ModelFailed(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED.wireCode, "bad json", true),
            ),
        )
    }
}
