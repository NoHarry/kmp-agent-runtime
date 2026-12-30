package cc.noharry.agent.model

import cc.noharry.agent.spi.model.ModelClientException

import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import cc.noharry.agent.transport.HttpEvent
import cc.noharry.agent.transport.HttpRequest
import cc.noharry.agent.transport.HttpResponse
import cc.noharry.agent.transport.HttpTransport
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.IOException
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.spi.model.ModelMessage

class ModelClientFailureContractTest {
    @Test
    fun responsesFailedEventRejectsTheStreamWithOnlyTheRedactedError() {
        val stream = """
            data: {"type":"response.output_item.added","item":{"type":"function_call","id":"call-1","name":"demo_tool"}}

            event: response.failed
            data: {"type":"response.failed","response":{"status":"failed","input":"private prompt","error":{"code":"server_error","message":"try later sk-secret12345"}}}

            data: [DONE]
        """.trimIndent()
        val error = captureProviderError { responses(stream, stream = true) }
        assertEquals(RuntimeErrorCode.PROVIDER_SERVER_ERROR, error.code)
        assertTrue(error.recoverable)
        assertTrue("try later" in error.message)
        assertFalse("private prompt" in error.message)
        assertFalse("sk-secret12345" in error.message)
    }

    @Test
    fun responsesErrorEventPropagatesItsTopLevelCodeAndMessage() {
        val error = captureProviderError {
            responses("""data: {"type":"error","code":"rate_limit_exceeded","message":"slow down"}""", stream = true)
        }
        assertEquals(RuntimeErrorCode.PROVIDER_RATE_LIMITED, error.code)
        assertTrue(error.recoverable)
        assertTrue("slow down" in error.message)
    }

    @Test
    fun responsesRecognizesAnErrorNamedOnlyInTheSseHeader() {
        val error = captureProviderError {
            responses("event: error\r\ndata: " + """{"error":{"status_code":401,"message":"bad key"}}""", stream = true)
        }
        assertEquals(RuntimeErrorCode.PROVIDER_AUTH_FAILED, error.code)
        assertFalse(error.recoverable)
        assertTrue("bad key" in error.message)
    }

    @Test
    fun responsesFailedStatusInASuccessfulHttpResponseThrows() {
        val error = captureProviderError {
            responses("""{"status":"failed","error":{"code":"context_length_exceeded","message":"too long"},"output":[]}""")
        }
        assertEquals(RuntimeErrorCode.PROVIDER_CONTEXT_WINDOW_EXCEEDED, error.code)
        assertFalse(error.recoverable)
        assertTrue("too long" in error.message)
    }

    private fun responses(body: String, stream: Boolean = false) = OpenAiModelClient(
        ::apiKey, MODEL, BASE_URL, stream = stream, endpoint = "responses",
        transport = FakeHttpTransport(executeResponse = providerResponse(body), streamText = body),
    )

    @Test
    fun openAiNonStreamingClassifiesHttpFailures() {
        assertProviderCode(RuntimeErrorCode.PROVIDER_AUTH_FAILED, recoverable = false) { openAi(responseStatus = 401) }
        assertProviderCode(RuntimeErrorCode.PROVIDER_AUTH_FAILED, recoverable = false) { openAi(responseStatus = 403) }
        assertProviderCode(RuntimeErrorCode.PROVIDER_RATE_LIMITED) { openAi(responseStatus = 429) }
        assertProviderCode(RuntimeErrorCode.PROVIDER_SERVER_ERROR) { openAi(responseStatus = 500) }
        assertProviderCode(RuntimeErrorCode.PROVIDER_HTTP_ERROR, recoverable = false) { openAi(responseStatus = 418) }
    }

    @Test
    fun anthropicNonStreamingClassifiesHttpFailures() {
        assertProviderCode(RuntimeErrorCode.PROVIDER_AUTH_FAILED, recoverable = false) {
            anthropic(responseStatus = 401)
        }
        assertProviderCode(RuntimeErrorCode.PROVIDER_RATE_LIMITED) { anthropic(responseStatus = 429) }
        assertProviderCode(RuntimeErrorCode.PROVIDER_SERVER_ERROR) { anthropic(responseStatus = 503) }
        assertProviderCode(RuntimeErrorCode.PROVIDER_HTTP_ERROR, recoverable = false) { anthropic(responseStatus = 400) }
    }

    @Test
    fun providerClientsClassifyTransportFailures() {
        val e1 = captureProviderError { openAi(transportError = IllegalStateException("socket secret=$API_KEY")) }
        assertEquals(RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED, e1.code)
        assertTrue(e1.recoverable)
        assertTrue("IllegalStateException" in e1.message)
        assertTrue("socket" in e1.message)
        assertFalse(API_KEY in e1.message)

        val e2 = captureProviderError { openAi(transportFailure = IOException("timeout secret=$API_KEY")) }
        assertEquals(RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED, e2.code)
        assertTrue("IOException" in e2.message && "timeout" in e2.message)
        assertFalse(API_KEY in e2.message)

        val e3 = captureProviderError { openAi(stream = true, streamError = IllegalStateException("socket key=$API_KEY&x=1")) }
        assertEquals(RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED, e3.code)
        assertTrue("IllegalStateException" in e3.message)
        assertFalse(API_KEY in e3.message)

        val e4 = captureProviderError { openAi(stream = true, streamFailure = IOException("stream timeout secret=$API_KEY")) }
        assertEquals(RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED, e4.code)
        assertTrue("IOException" in e4.message && "stream timeout" in e4.message)
        assertFalse(API_KEY in e4.message)
    }

    @Test
    fun providerClientsClassifyMissingCredentialsAsNonRecoverableAuthFailures() {
        assertProviderCode(RuntimeErrorCode.PROVIDER_AUTH_FAILED, recoverable = false) {
            openAi(apiKeyProvider = { "" })
        }
        assertProviderCode(RuntimeErrorCode.PROVIDER_AUTH_FAILED, recoverable = false) {
            anthropic(apiKeyProvider = { throw IllegalArgumentException("missing secret=$API_KEY") })
        }
    }

    @Test
    fun providerClientsPropagateCancellation() {
        assertCancellation {
            openAi(transportError = CancellationException("cancelled"))
        }
        assertCancellation {
            openAi(stream = true, streamError = CancellationException("stream cancelled"))
        }
    }

    @Test
    fun providerClientsClassifyMalformedResponses() {
        assertProviderCode(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED) { openAi(body = "{not-json") }
        assertProviderCode(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED) {
            anthropic(stream = true, streamText = "data: {not-json}\n\n")
        }
    }

    @Test
    fun providerClientsClassifyStreamingHttpFailures() {
        assertProviderCode(RuntimeErrorCode.PROVIDER_RATE_LIMITED) { openAi(stream = true, streamStatus = 429) }
        assertProviderCode(RuntimeErrorCode.PROVIDER_SERVER_ERROR) { anthropic(stream = true, streamStatus = 503) }
        assertProviderCode(RuntimeErrorCode.PROVIDER_HTTP_ERROR, recoverable = false) {
            openAi(stream = true, streamStatus = 418)
        }
        assertProviderCode(RuntimeErrorCode.PROVIDER_AUTH_FAILED, recoverable = false) {
            anthropic(stream = true, streamStatus = 401)
        }
    }

    @Test
    fun providerHttpFailureIncludesRedactedNonStreamingBodyPreview() {
        val error = captureProviderError {
            openAi(responseStatus = 400, body = """{"error":{"message":"bad token sk-secret12345"}}""")
        }

        assertEquals(RuntimeErrorCode.PROVIDER_HTTP_ERROR, error.code)
        assertTrue(error.message.contains("bad token"))
        assertFalse(error.message.contains("sk-secret12345"))
    }

    @Test
    fun providerHttpFailureIncludesRedactedStreamingBodyPreview() {
        val error = captureProviderError {
            openAi(
                stream = true,
                streamStatus = 400,
                streamText = """{"error":{"message":"invalid request","api_key":"$API_KEY"}}""",
            )
        }

        assertEquals(RuntimeErrorCode.PROVIDER_HTTP_ERROR, error.code)
        assertTrue(error.message.contains("invalid request"))
        assertFalse(error.message.contains(API_KEY))
    }

    @Test
    fun providerHttpFailurePreservesRetryAfterHeaderAndClassifiesTimeouts() {
        val rateLimited = captureProviderError {
            openAi(responseStatus = 429, responseHeaders = mapOf("Retry-After" to listOf("7")))
        }
        assertEquals(RuntimeErrorCode.PROVIDER_RATE_LIMITED, rateLimited.code)
        assertTrue(rateLimited.recoverable)
        assertTrue("Got: ${rateLimited.message}", "Retry-After: 7000ms." in rateLimited.message)

        val streamOverloaded = captureProviderError {
            anthropic(stream = true, streamStatus = 503, streamHeaders = mapOf("retry-after-ms" to listOf("3200")))
        }
        assertEquals(RuntimeErrorCode.PROVIDER_SERVER_ERROR, streamOverloaded.code)
        assertTrue(streamOverloaded.recoverable)
        assertTrue("Got: ${streamOverloaded.message}", "Retry-After: 3200ms." in streamOverloaded.message)

        val timeout408 = captureProviderError { openAi(responseStatus = 408) }
        assertEquals(RuntimeErrorCode.PROVIDER_TIMEOUT, timeout408.code)
        assertTrue(timeout408.recoverable)

        val timeout504 = captureProviderError { anthropic(stream = true, streamStatus = 504) }
        assertEquals(RuntimeErrorCode.PROVIDER_TIMEOUT, timeout504.code)
        assertTrue(timeout504.recoverable)
    }
}

private fun assertProviderCode(
    expected: RuntimeErrorCode,
    recoverable: Boolean = true,
    createClient: () -> ModelClient,
) {
    val error = try {
        runBlocking { createClient().complete(modelRequest()).toList() }
        null
    } catch (error: ModelClientException) {
        error
    }

    requireNotNull(error)
    assertEquals(expected, error.code)
    assertEquals(recoverable, error.recoverable)
    assertFalse(error.message.orEmpty().contains(API_KEY))
}

private fun captureProviderError(createClient: () -> ModelClient): ModelClientException {
    val error = try {
        runBlocking { createClient().complete(modelRequest()).toList() }
        null
    } catch (error: ModelClientException) {
        error
    }
    return requireNotNull(error)
}

private fun assertCancellation(createClient: () -> ModelClient) {
    val error = try {
        runBlocking { createClient().complete(modelRequest()).toList() }
        null
    } catch (error: CancellationException) {
        error
    }

    requireNotNull(error)
}

private fun openAi(
    responseStatus: Int = 200,
    responseHeaders: Map<String, List<String>> = emptyMap(),
    body: String = """{"choices":[{"message":{}}]}""",
    stream: Boolean = false,
    streamText: String = "",
    streamStatus: Int = 200,
    streamHeaders: Map<String, List<String>> = emptyMap(),
    transportError: RuntimeException? = null,
    transportFailure: IOException? = null,
    streamError: RuntimeException? = null,
    streamFailure: IOException? = null,
    apiKeyProvider: () -> String = ::apiKey,
): ModelClient = OpenAiModelClient(
    apiKeyProvider = apiKeyProvider,
    model = MODEL,
    baseUrl = BASE_URL,
    stream = stream,
    transport = FailureTransport(
        responseStatus,
        responseHeaders,
        body,
        streamText,
        streamStatus,
        streamHeaders,
        transportError,
        transportFailure,
        streamError,
        streamFailure,
    ),
)

private fun anthropic(
    responseStatus: Int = 200,
    responseHeaders: Map<String, List<String>> = emptyMap(),
    body: String = """{"content":[]}""",
    stream: Boolean = false,
    streamText: String = "",
    streamStatus: Int = 200,
    streamHeaders: Map<String, List<String>> = emptyMap(),
    apiKeyProvider: () -> String = ::apiKey,
): ModelClient = AnthropicModelClient(
    apiKeyProvider = apiKeyProvider,
    model = MODEL,
    baseUrl = BASE_URL,
    stream = stream,
    transport = FailureTransport(responseStatus, responseHeaders, body, streamText, streamStatus, streamHeaders),
)

private class FailureTransport(
    private val responseStatus: Int,
    private val responseHeaders: Map<String, List<String>> = emptyMap(),
    private val body: String,
    private val streamText: String,
    private val streamStatus: Int = 200,
    private val streamHeaders: Map<String, List<String>> = emptyMap(),
    private val transportError: RuntimeException? = null,
    private val transportFailure: IOException? = null,
    private val streamError: RuntimeException? = null,
    private val streamFailure: IOException? = null,
) : HttpTransport {
    override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
        streamError?.let { throw it }
        streamFailure?.let { throw it }
        emit(HttpEvent.Response(streamStatus, streamHeaders))
        emit(HttpEvent.Data(streamText.toByteArray(Charsets.UTF_8)))
        emit(HttpEvent.Done)
    }

    override suspend fun execute(request: HttpRequest): HttpResponse {
        transportError?.let { throw it }
        transportFailure?.let { throw it }
        return HttpResponse(responseStatus, headers = responseHeaders, body = body.toByteArray(Charsets.UTF_8))
    }
}

private fun modelRequest(): ModelRequest =
    ModelRequest(messages = listOf(ModelMessage("user", "make a plan")))

private fun apiKey(): String = API_KEY

private const val API_KEY = "unit-test-key"
private const val MODEL = "provider-test-model"
private const val BASE_URL = "https://provider.test/v1"
