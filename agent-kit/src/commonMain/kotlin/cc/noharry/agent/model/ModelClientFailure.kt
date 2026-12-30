package cc.noharry.agent.model

import cc.noharry.agent.spi.model.ModelClientException
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import kotlinx.coroutines.CancellationException

internal fun providerHttpFailure(
    provider: String,
    statusCode: Int,
    body: ByteArray = ByteArray(0),
    headers: Map<String, List<String>> = emptyMap(),
): ModelClientException {
    val preview = body.providerErrorPreview()
    val detail = preview.takeIf { it.isNotBlank() }?.let { " Response: $it" }.orEmpty()
    val retryHint = formatRetryAfterHint(headers)
    return ModelClientException(
        code = providerHttpErrorCode(statusCode, preview),
        recoverable = providerHttpRecoverable(statusCode),
        message = "$provider provider HTTP $statusCode.$retryHint$detail",
    )
}

internal fun formatRetryAfterHint(headers: Map<String, List<String>>): String {
    val ms = parseRetryAfterHeaderMillis(headers) ?: return ""
    return " Retry-After: ${ms}ms."
}

internal fun parseRetryAfterHeaderMillis(headers: Map<String, List<String>>): Long? {
    if (headers.isEmpty()) return null
    val msRaw = headers.entries.firstOrNull { it.key.equals("retry-after-ms", ignoreCase = true) }
        ?.value?.firstOrNull()?.trim()
    msRaw?.toDoubleOrNull()?.takeIf { it > 0.0 }?.let {
        return it.toLong().coerceIn(MIN_RETRY_AFTER_HINT_MILLIS, MAX_RETRY_AFTER_HINT_MILLIS)
    }
    val secRaw = headers.entries.firstOrNull { it.key.equals("retry-after", ignoreCase = true) }
        ?.value?.firstOrNull()?.trim()
    secRaw?.toDoubleOrNull()?.takeIf { it > 0.0 }?.let {
        return (it * 1_000.0).toLong().coerceIn(MIN_RETRY_AFTER_HINT_MILLIS, MAX_RETRY_AFTER_HINT_MILLIS)
    }
    return null
}

/** A provider can report an error inside a successful HTTP exchange, including mid-stream. */
internal fun providerResponseFailure(provider: String, code: RuntimeErrorCode, detail: String): ModelClientException {
    val preview = detail.encodeToByteArray().providerErrorPreview()
    return ModelClientException(
        code = code,
        recoverable = when (code) {
            RuntimeErrorCode.PROVIDER_SERVER_ERROR, RuntimeErrorCode.PROVIDER_RATE_LIMITED, RuntimeErrorCode.PROVIDER_TIMEOUT -> true
            else -> false
        },
        message = "$provider provider response failed." + preview.takeIf { it.isNotBlank() }?.let { " $it" }.orEmpty(),
    )
}

internal fun providerTransportFailure(provider: String, cause: Throwable): ModelClientException =
    ModelClientException(
        code = RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED,
        recoverable = true,
        message = "$provider provider transport failed." + formatTransportCause(cause),
        cause = cause,
    )

internal fun formatTransportCause(cause: Throwable): String {
    val type = cause::class.simpleName?.takeIf { it.isNotBlank() }
    val detail = cause.message
        ?.lineSequence()
        ?.map { it.trim() }
        ?.filter { it.isNotEmpty() }
        ?.joinToString(" ")
        ?.redactProviderSecrets()
        ?.takeIf { it.isNotBlank() }
        ?.let { raw ->
            if (raw.length <= TRANSPORT_CAUSE_PREVIEW_CHARS) raw
            else raw.take(TRANSPORT_CAUSE_PREVIEW_CHARS - PROVIDER_ERROR_TRUNCATION.length) + PROVIDER_ERROR_TRUNCATION
        }
    return when {
        type != null && detail != null -> " ($type: $detail)"
        type != null -> " ($type)"
        detail != null -> " ($detail)"
        else -> ""
    }
}

internal fun providerMalformedResponse(provider: String, cause: RuntimeException): ModelClientException =
    ModelClientException(
        code = RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED,
        recoverable = true,
        message = "$provider provider response was malformed.",
        cause = cause,
    )

internal fun requireProviderApiKey(provider: String, apiKeyProvider: () -> String): String =
    try {
        val apiKey = apiKeyProvider()
        if (apiKey.isBlank()) throw providerCredentialFailure(provider)
        apiKey
    } catch (error: CancellationException) {
        throw error
    } catch (error: ModelClientException) {
        throw error
    } catch (error: RuntimeException) {
        throw providerCredentialFailure(provider, error)
    }

private fun providerCredentialFailure(
    provider: String,
    cause: RuntimeException? = null,
): ModelClientException =
    ModelClientException(
        code = RuntimeErrorCode.PROVIDER_AUTH_FAILED,
        recoverable = false,
        message = "$provider provider credential is missing or blank.",
        cause = cause,
    )

private fun providerHttpErrorCode(statusCode: Int, detail: String = ""): RuntimeErrorCode =
    when {
        statusCode in setOf(400, 413, 422) && isContextWindowExceededDetail(detail) ->
            RuntimeErrorCode.PROVIDER_CONTEXT_WINDOW_EXCEEDED
        statusCode == 401 || statusCode == 403 -> RuntimeErrorCode.PROVIDER_AUTH_FAILED
        statusCode == 408 || statusCode == 504 -> RuntimeErrorCode.PROVIDER_TIMEOUT
        statusCode == 429 -> RuntimeErrorCode.PROVIDER_RATE_LIMITED
        statusCode in 500..599 -> RuntimeErrorCode.PROVIDER_SERVER_ERROR
        else -> RuntimeErrorCode.PROVIDER_HTTP_ERROR
    }

internal fun isContextWindowExceededDetail(detail: String): Boolean {
    if (detail.isBlank()) return false
    val lower = detail.lowercase()
    return CONTEXT_OVERFLOW_MARKERS.any { it in lower }
}

private fun providerHttpRecoverable(statusCode: Int): Boolean =
    when (statusCode) {
        408, 409, 425, 429 -> true
        in 500..599 -> true
        else -> false
    }

private fun ByteArray.providerErrorPreview(): String {
    if (isEmpty()) return ""
    val normalized = decodeToString()
        .lineSequence()
        .map { it.trim() }
        .filter { it.isNotEmpty() }
        .joinToString(" ")
        .redactProviderSecrets()
    return if (normalized.length <= PROVIDER_ERROR_PREVIEW_CHARS) {
        normalized
    } else {
        normalized.take(PROVIDER_ERROR_PREVIEW_CHARS - PROVIDER_ERROR_TRUNCATION.length) +
            PROVIDER_ERROR_TRUNCATION
    }
}

private fun String.redactProviderSecrets(): String {
    var output = replace(SECRET_TOKEN, "sk-REDACTED")
    output = output.replace(BEARER_TOKEN) { match -> match.groupValues[1] + "<redacted>" }
    output = output.replace(API_KEY_FIELD) { match ->
        match.groupValues[1] + "<redacted>" + match.groupValues[3]
    }
    output = output.replace(KEY_VALUE_SECRET) { match -> match.groupValues[1] + "<redacted>" }
    return output
}

private const val PROVIDER_ERROR_PREVIEW_CHARS = 512
private const val TRANSPORT_CAUSE_PREVIEW_CHARS = 200
private const val MIN_RETRY_AFTER_HINT_MILLIS = 500L
private const val MAX_RETRY_AFTER_HINT_MILLIS = 60_000L
private const val PROVIDER_ERROR_TRUNCATION = "..."
private val SECRET_TOKEN = Regex("""sk-[A-Za-z0-9_-]{8,}""")
private val BEARER_TOKEN = Regex("""(bearer\s+)[A-Za-z0-9._~+/=-]+""", RegexOption.IGNORE_CASE)
private val API_KEY_FIELD = Regex("""("(?:api[_-]?key|token|secret)"\s*:\s*")([^"]+)(")""", RegexOption.IGNORE_CASE)
private val KEY_VALUE_SECRET = Regex(
    """(\b(?:api[_-]?key|access[_-]?token|auth[_-]?token|token|secret|password|key)\s*[=:]\s*)([^\s,;'"&]+)""",
    RegexOption.IGNORE_CASE,
)
private val CONTEXT_OVERFLOW_MARKERS = listOf(
    "context_length_exceeded",
    "maximum context length",
    "context length exceeded",
    "context window exceeded",
    "exceeds the context window",
    "prompt is too long",
    "input is too long",
    "too many tokens",
    "exceeds the maximum number of tokens",
    "maximum token limit",
    "token count exceeds",
)
