@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.model

import cc.noharry.agent.transport.HttpEvent
import cc.noharry.agent.transport.HttpRequest
import cc.noharry.agent.transport.HttpResponse
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flow
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonArray
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.spi.model.ModelMessage
import cc.noharry.agent.spi.model.ModelTool
import cc.noharry.agent.model.ServerSideSearchCapability
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelResponseMetadata

internal fun openAiResponsesRequest(
    apiKey: String,
    baseUrl: String,
    model: String,
    request: ModelRequest,
    stream: Boolean = false,
    serverSideSearch: Boolean = false,
    searchCapability: ServerSideSearchCapability = ServerSideSearchCapability.OPENAI_RESPONSES_TOOL,
    maxOutputTokens: Int? = null,
    reasoningEffort: String? = null,
): HttpRequest = providerRequest(
    url = endpoint(baseUrl, "/responses"),
    headers = mapOf(
        "Authorization" to "Bearer $apiKey",
        "User-Agent" to OPENAI_RESPONSES_USER_AGENT,
    ),
    body = buildJsonObject {
        val effectiveEffort = request.reasoningEffort?.trim()?.takeIf { it.isNotEmpty() } ?: reasoningEffort
        val options = request.modelRef.providerOptions(OPENAI_PROVIDER_NAME, model, effectiveEffort)
        val effectiveMaxOut = request.maxOutputTokens?.takeIf { it > 0 } ?: maxOutputTokens
        put("model", model)
        (effectiveMaxOut ?: modelOutputTokenLimit(model))?.let { put("max_output_tokens", it) }
        put("stream", stream)
        put("tool_choice", request.openAiResponsesToolChoice())
        put("parallel_tool_calls", true)
        put("store", false)
        request.promptCacheKey?.trim()?.takeIf { it.isNotBlank() }?.let { key ->
            put("prompt_cache_key", key)
        }
        putResponsesVariant(options, baseUrl)
        putOpenAiResponsesInput(request)
        putOpenAiResponsesTools(request.tools, serverSideSearch, searchCapability)
    },
)

/** What [openAiResponsesRequest] sends that its request does not show, in one line (`ModelClient.wireProfile`). */
internal fun openAiResponsesWireProfile(
    baseUrl: String,
    model: String,
    request: ModelRequest,
    stream: Boolean,
    serverSideSearch: Boolean,
    searchCapability: ServerSideSearchCapability,
    maxOutputTokens: Int?,
    reasoningEffort: String? = null,
): String {
    val effectiveMaxOut = request.maxOutputTokens?.takeIf { it > 0 } ?: maxOutputTokens
    val limit = (effectiveMaxOut ?: modelOutputTokenLimit(model))?.toString() ?: "none"
    val effectiveEffort = request.reasoningEffort?.trim()?.takeIf { it.isNotEmpty() } ?: reasoningEffort
    val variant = buildJsonObject { putResponsesVariant(request.modelRef.providerOptions(OPENAI_PROVIDER_NAME, model, effectiveEffort), baseUrl) }
    return "openai-responses model=$model max_output_tokens=$limit search=${wireSearch(serverSideSearch, searchCapability)} " +
        "stream=$stream variant=$variant"
}

private fun JsonObjectBuilder.putResponsesVariant(options: ProviderRequestOptions, baseUrl: String) {
    val effort = options.openAiReasoningEffort(baseUrl)
    if (effort == null && options.reasoningSummary == null) return
    put("reasoning", buildJsonObject {
        effort?.let { put("effort", it) }
        options.reasoningSummary?.let { put("summary", it) }
    })
}

internal fun openAiResponsesEvents(response: HttpResponse): List<ModelEvent> {
    requireProviderSuccess(OPENAI_PROVIDER_NAME, response)
    val root = parseProviderObject(OPENAI_PROVIDER_NAME, response.body.decodeToString())
    root.checkResponseFailure()
    val incomplete = root.string("status") == "incomplete"
    return buildList {
        root.modelResponseMetadata()?.let { add(it) }
        addUsage(root.obj("usage")?.modelUsageDelta() ?: root.modelUsageDelta())
        var hasOutputText = false
        val seenCallIds = linkedSetOf<String>()
        val seenItemIds = linkedSetOf<String>()
        root.array("output").orEmpty().forEach { element ->
            val item = element as? JsonObject ?: return@forEach
            if (item.string("type") == "function_call") {
                validateNonStreamFunctionCall(item, incomplete, seenCallIds, seenItemIds)
            }
            hasOutputText = appendOpenAiResponseItem(item) || hasOutputText
        }
        if (!hasOutputText) addText(root.string("output_text"))
    }
}

private fun validateNonStreamFunctionCall(
    item: JsonObject,
    incomplete: Boolean,
    seenCallIds: MutableSet<String>,
    seenItemIds: MutableSet<String>,
) {
    val args = item.string("arguments").orEmpty()
    val badArgs = args.isNotBlank() && runCatching { parseObject(args) }.isFailure
    val itemStatus = item.string("status")
    if (badArgs || itemStatus == "incomplete" || itemStatus == "failed" || itemStatus == "in_progress" || (incomplete && itemStatus != "completed")) {
        throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Incomplete or malformed function_call in response."))
    }
    val callId = item.string("call_id")?.takeIf(String::isNotBlank) ?: item.string("id")?.takeIf(String::isNotBlank)
    if (callId != null && !seenCallIds.add(callId)) {
        throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Duplicate function_call call_id '$callId' in response."))
    }
    val itemId = item.string("id")?.takeIf(String::isNotBlank)
    if (itemId != null && !seenItemIds.add(itemId)) {
        throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Duplicate function_call id '$itemId' in response."))
    }
}

internal fun openAiResponsesStreamEvents(events: Flow<HttpEvent>): Flow<ModelEvent> = flow {
    val toolCalls = ResponsesToolCalls()
    val emittedSearchItems = linkedSetOf<String>()
    var lastMetadata: ModelResponseMetadata? = null
    var incomplete = false
    providerSseEvents(OPENAI_PROVIDER_NAME, events).collect { event ->
        val root = parseProviderObject(OPENAI_PROVIDER_NAME, event.data)
        root.checkResponseFailure(event.name)
        if (event.name == "response.incomplete" || root.string("type") == "response.incomplete" ||
            root.obj("response")?.string("status") == "incomplete"
        ) {
            incomplete = true
        }
        root.modelResponseMetadata()?.takeIf { it != lastMetadata }?.let { emit(it); lastMetadata = it }
        responseStreamUsage(root)?.let { emit(it) }
        responseStreamThinking(root)?.toThinkingDelta()?.let { emit(it) }
        responseStreamText(root)?.toTextDelta()?.let { emit(it) }
        responseStreamSearchActivity(root, emittedSearchItems)?.let { emit(it) }
        applyResponseOutputStatuses(event.name, root, toolCalls, incomplete)
        collectOpenAiResponseToolDelta(root, toolCalls)?.let { emit(it) }
    }
    val seenIds = linkedSetOf<String>()
    for (toolCall in toolCalls.values().mapNotNull { it.toValidatedEvent(OPENAI_PROVIDER_NAME, incomplete, requireCompletionEvidence = true) }) {
        if (!seenIds.add(toolCall.id)) {
            throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Duplicate tool call id '${toolCall.id}' in Responses stream."))
        }
        emit(toolCall)
    }
}

/** Some relays use only the SSE event name. Check it before emitting deltas or flushing partial calls. */
private fun JsonObject.checkResponseFailure(eventName: String? = null) {
    val type = string("type")
    val failed = eventName == "response.failed" || type == "response.failed"
    val errorEvent = eventName == "error" || type == "error"
    val response = obj("response") ?: this
    val error = (response["error"] ?: this["error"])?.takeUnless { it is JsonNull }
    if (!failed && !errorEvent && (response.string("status") != "failed" || error == null)) return

    val fields = error as? JsonObject ?: this
    val code = fields.string("code") ?: fields.string("type")
    val message = fields.string("message") ?: (error as? JsonPrimitive)?.contentOrNull
    val detail = listOfNotNull(code, message).joinToString(" ")
    val status = (fields.string("status_code") ?: string("status_code"))?.toIntOrNull()
    if (status != null && status in 400..599) {
        throw providerHttpFailure(OPENAI_PROVIDER_NAME, status, detail.encodeToByteArray())
    }
    val kind = when {
        code == "context_length_exceeded" || isContextWindowExceededDetail(detail) ->
            RuntimeErrorCode.PROVIDER_CONTEXT_WINDOW_EXCEEDED
        code == "invalid_api_key" || code == "authentication_error" -> RuntimeErrorCode.PROVIDER_AUTH_FAILED
        code == "insufficient_quota" -> RuntimeErrorCode.PROVIDER_QUOTA_EXCEEDED
        code == "rate_limit_exceeded" || code == "rate_limit_error" -> RuntimeErrorCode.PROVIDER_RATE_LIMITED
        code == "invalid_request_error" || code == "invalid_prompt" -> RuntimeErrorCode.PROVIDER_HTTP_ERROR
        code == "timeout" -> RuntimeErrorCode.PROVIDER_TIMEOUT
        else -> RuntimeErrorCode.PROVIDER_SERVER_ERROR
    }
    throw providerResponseFailure(OPENAI_PROVIDER_NAME, kind, detail)
}

private fun responseStreamUsage(root: JsonObject): ModelEvent.UsageDelta? =
    root.obj("usage")?.modelUsageDelta()
        ?: root.obj("response")?.obj("usage")?.modelUsageDelta()

private fun responseStreamText(root: JsonObject): String? =
    when (root.string("type")) {
        "response.output_text.delta", "response.refusal.delta" -> root.string("delta")
        else -> null
    }

private fun responseStreamThinking(root: JsonObject): String? =
    when (root.string("type")) {
        "response.reasoning_summary_text.delta",
        "response.reasoning_text.delta" -> root.string("delta")
        else -> null
    }

private fun ModelRequest.openAiResponsesToolChoice(): String =
    toolChoice?.trim()?.takeIf { it.isNotBlank() } ?: OPENAI_RESPONSES_DEFAULT_TOOL_CHOICE

private fun responseStreamSearchActivity(
    root: JsonObject,
    emittedItems: MutableSet<String>,
): ModelEvent.SearchActivity? {
    if (root.string("type") != "response.output_item.done") return null
    val item = root.obj("item")?.takeIf { it.string("type") == "web_search_call" } ?: return null
    val key = item.string("id") ?: item.string("call_id") ?: item.toString()
    if (!emittedItems.add(key)) return null
    return ModelEvent.SearchActivity(
        provider = OPENAI_PROVIDER_NAME,
        queryPreview = item.openAiWebSearchQueryPreview(),
    )
}

@OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)
private fun collectOpenAiResponseToolDelta(
    root: JsonObject,
    accumulators: ResponsesToolCalls,
): ModelEvent.ToolCallDelta? {
    val item = root.obj("item")
    when (root.string("type")) {
        "response.output_item.added" -> collectOpenAiResponseToolItem(item, accumulators, markCompleted = false)?.let { return it }
        "response.output_item.done" -> collectOpenAiResponseToolItem(item, accumulators, markCompleted = true)
        "response.function_call_arguments.delta" -> {
            val accumulator = accumulators.resolve(root.string("item_id") ?: root.string("id"), root.string("call_id"), root.string("name"))
            val chunk = root.string("delta").orEmpty()
            if (chunk.isNotEmpty()) {
                accumulator.arguments.append(chunk)
                accumulator.completed = false
                accumulator.argumentsDone = false
                return ModelEvent.ToolCallDelta(accumulator.id, accumulator.name.orEmpty(), chunk)
            }
        }
        "response.function_call_arguments.done" -> {
            val accumulator = accumulators.resolve(root.string("item_id") ?: root.string("id"), root.string("call_id"), root.string("name"))
            val rawArgs = root.string("arguments")
            if (rawArgs != null) {
                applyAuthoritativeTerminalArguments(accumulator, rawArgs)
                accumulator.argumentsDone = true
            }
        }
    }
    return null
}

@OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)
private fun collectOpenAiResponseToolItem(
    item: JsonObject?,
    accumulators: ResponsesToolCalls,
    markCompleted: Boolean,
): ModelEvent.ToolCallDelta? {
    if (item?.string("type") != "function_call") return null
    val accumulator = accumulators.resolve(item.string("id"), item.string("call_id"), item.string("name"))
    val rawArgs = item.string("arguments")
    val args = rawArgs?.takeIf { it.isNotBlank() }
    if (markCompleted) {
        applyAuthoritativeTerminalArguments(accumulator, rawArgs)
    } else if (args != null) {
        if (args != accumulator.arguments.toString()) {
            accumulator.completed = false
            accumulator.argumentsDone = false
        }
        accumulator.arguments.clear()
        accumulator.arguments.append(args)
    }
    val status = item.string("status")
    when {
        status == "incomplete" || status == "failed" || (markCompleted && status == "in_progress") -> {
            accumulator.incompleteOrFailed = true
            accumulator.completed = false
            accumulator.argumentsDone = false
        }
        !markCompleted && status == "in_progress" -> {
            accumulator.completed = false
            accumulator.argumentsDone = false
        }
        markCompleted -> {
            accumulator.completed = status == null || status == "completed"
            if (accumulator.completed) accumulator.argumentsDone = true
        }
    }
    return accumulator.name?.takeIf { it.isNotBlank() }?.let { ModelEvent.ToolCallDelta(accumulator.id, it, args.orEmpty()) }
}

private fun applyResponseOutputStatuses(
    eventName: String?,
    root: JsonObject,
    accumulators: ResponsesToolCalls,
    responseIncomplete: Boolean,
) {
    val resp = root.obj("response") ?: return
    val type = root.string("type") ?: eventName
    val respStatus = resp.string("status")
    val isTerminalCompleted = type == "response.completed" || respStatus == "completed"
    val isTerminalIncomplete = responseIncomplete || type == "response.incomplete" || respStatus == "incomplete"
    val isTerminalFailed = type == "response.failed" || respStatus == "failed"
    val isTerminalFrame = isTerminalCompleted || isTerminalIncomplete || isTerminalFailed
    val seenFrameCalls = linkedSetOf<String>()
    val seenFrameItems = linkedSetOf<String>()
    resp.array("output").orEmpty().forEach { element ->
        val item = element as? JsonObject ?: return@forEach
        if (item.string("type") != "function_call") return@forEach
        item.string("call_id")?.takeIf { it.isNotBlank() }?.let { cid ->
            if (!seenFrameCalls.add(cid)) throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Duplicate call_id '$cid' in response.output."))
        }
        item.string("id")?.takeIf { it.isNotBlank() }?.let { iid ->
            if (!seenFrameItems.add(iid)) throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Duplicate item id '$iid' in response.output."))
        }
        val acc = accumulators.resolve(item.string("id"), item.string("call_id"), item.string("name"))
        applyOutputFunctionCallStatus(acc, item.string("arguments"), item.string("status"), isTerminalFrame, isTerminalCompleted)
    }
}

private fun applyOutputFunctionCallStatus(
    acc: OpenAiToolCallAccumulator,
    args: String?,
    status: String?,
    isTerminalFrame: Boolean,
    isTerminalCompleted: Boolean,
) {
    val argsChanged = args != null && args.isNotEmpty() && args != acc.arguments.toString()
    if (!isTerminalFrame) {
        if (status == "incomplete" || status == "failed") {
            acc.incompleteOrFailed = true; acc.completed = false; acc.argumentsDone = false
        } else if (status == "in_progress" || argsChanged) {
            acc.completed = false; acc.argumentsDone = false
        }
        if (args != null && (args.isNotEmpty() || acc.arguments.isEmpty())) {
            acc.arguments.clear(); acc.arguments.append(args)
        }
        return
    }
    applyAuthoritativeTerminalArguments(acc, args)
    when {
        status == "incomplete" || status == "failed" || status == "in_progress" -> {
            acc.incompleteOrFailed = true; acc.completed = false; acc.argumentsDone = false
        }
        status == "completed" || (isTerminalCompleted && status == null) -> {
            acc.completed = true; acc.argumentsDone = true
        }
        else -> { acc.incompleteOrFailed = true; acc.completed = false; acc.argumentsDone = false }
    }
}

private fun applyAuthoritativeTerminalArguments(acc: OpenAiToolCallAccumulator, rawArgs: String?) {
    val clean = rawArgs?.takeIf { it.isNotBlank() } ?: return
    acc.arguments.clear()
    acc.arguments.append(clean)
    if (runCatching { parseObject(clean) }.isSuccess) {
        acc.argsConflict = false
    }
}

private class ResponsesToolCalls {
    private val ordered = mutableListOf<OpenAiToolCallAccumulator>()
    private val byItemId = linkedMapOf<String, OpenAiToolCallAccumulator>()
    private val byCallId = linkedMapOf<String, OpenAiToolCallAccumulator>()

    fun resolve(itemId: String?, callId: String?, name: String? = null): OpenAiToolCallAccumulator {
        val cleanItem = itemId?.takeIf { it.isNotBlank() }
        val cleanCall = callId?.takeIf { it.isNotBlank() }
        val cleanName = name?.takeIf { it.isNotBlank() }
        val byItem = cleanItem?.let(byItemId::get)
        val byCall = cleanCall?.let(byCallId::get)
        checkIdentityConflicts(byItem, byCall, cleanItem, cleanCall, cleanName)
        val acc = when {
            byItem != null && byCall != null && byItem !== byCall -> merge(byItem, byCall)
            byItem != null -> byItem
            byCall != null -> byCall
            else -> {
                val key = cleanItem ?: cleanCall ?: "openai-response-tool-call"
                byItemId[key] ?: byCallId[key] ?: OpenAiToolCallAccumulator(id = cleanCall ?: key, itemId = cleanItem, explicitCallId = cleanCall).also { ordered += it }
            }
        }
        bindFields(acc, cleanItem, cleanCall, cleanName)
        return acc
    }

    private fun checkIdentityConflicts(
        byItem: OpenAiToolCallAccumulator?,
        byCall: OpenAiToolCallAccumulator?,
        cleanItem: String?,
        cleanCall: String?,
        cleanName: String?,
    ) {
        if (byCall != null && cleanItem != null && byCall.itemId != null && byCall.itemId != cleanItem) {
            throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Conflicting item_id for tool call '$cleanCall'."))
        }
        if (byItem != null && cleanCall != null && byItem.explicitCallId != null && byItem.explicitCallId != cleanCall) {
            throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Conflicting call_id for item '$cleanItem'."))
        }
        if (cleanName != null) {
            if (byItem?.name != null && byItem.name != cleanName) {
                throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Conflicting tool name for item '$cleanItem'."))
            }
            if (byCall?.name != null && byCall.name != cleanName) {
                throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Conflicting tool name for call '$cleanCall'."))
            }
        }
    }

    private fun bindFields(acc: OpenAiToolCallAccumulator, cleanItem: String?, cleanCall: String?, cleanName: String?) {
        if (cleanCall != null) {
            if (acc.explicitCallId != null && acc.explicitCallId != cleanCall) {
                throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Conflicting call_id '${acc.explicitCallId}' vs '$cleanCall'."))
            }
            acc.explicitCallId = cleanCall; acc.id = cleanCall; byCallId[cleanCall] = acc
        }
        if (cleanItem != null) {
            if (acc.itemId != null && acc.itemId != cleanItem) {
                throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Conflicting item_id '${acc.itemId}' vs '$cleanItem'."))
            }
            acc.itemId = cleanItem; byItemId[cleanItem] = acc
        }
        if (cleanName != null) {
            if (acc.name != null && acc.name != cleanName) {
                throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Conflicting tool name '${acc.name}' vs '$cleanName'."))
            }
            acc.name = cleanName
        }
        if (cleanItem == null && cleanCall == null) byItemId["openai-response-tool-call"] = acc
    }

    private fun merge(a: OpenAiToolCallAccumulator, b: OpenAiToolCallAccumulator): OpenAiToolCallAccumulator {
        if (a.name != null && b.name != null && a.name != b.name) {
            throw providerMalformedResponse(OPENAI_PROVIDER_NAME, IllegalStateException("Conflicting names for tool call '${a.id}'."))
        }
        val primary = if (ordered.indexOf(a) <= ordered.indexOf(b)) a else b
        val dup = if (primary === a) b else a
        if (primary.name.isNullOrBlank() && !dup.name.isNullOrBlank()) primary.name = dup.name
        mergeArgumentsAndCompletion(primary, dup)
        primary.incompleteOrFailed = primary.incompleteOrFailed || dup.incompleteOrFailed
        if (primary.itemId == null) primary.itemId = dup.itemId
        if (primary.explicitCallId == null) primary.explicitCallId = dup.explicitCallId
        ordered.removeAll { it === dup }
        byItemId.entries.forEach { if (it.value === dup) it.setValue(primary) }
        byCallId.entries.forEach { if (it.value === dup) it.setValue(primary) }
        return primary
    }

    private fun mergeArgumentsAndCompletion(primary: OpenAiToolCallAccumulator, dup: OpenAiToolCallAccumulator) {
        val pArgs = primary.arguments.toString()
        val dArgs = dup.arguments.toString()
        when {
            pArgs.isEmpty() && !primary.completed && !primary.argumentsDone -> {
                primary.arguments.append(dArgs)
                primary.completed = dup.completed
                primary.argumentsDone = dup.argumentsDone
                primary.argsConflict = dup.argsConflict
            }
            dArgs.isEmpty() && !dup.completed && !dup.argumentsDone -> Unit
            pArgs == dArgs -> {
                primary.completed = primary.completed || dup.completed
                primary.argumentsDone = primary.argumentsDone || dup.argumentsDone
                primary.argsConflict = primary.argsConflict || dup.argsConflict
            }
            else -> {
                primary.completed = false
                primary.argumentsDone = false
                primary.argsConflict = true
            }
        }
    }

    fun values(): List<OpenAiToolCallAccumulator> = ordered
}

private fun MutableList<ModelEvent>.appendOpenAiResponseItem(item: JsonObject): Boolean =
    when (item.string("type")) {
        "message" -> appendOpenAiResponseMessage(item)
        "web_search_call" -> {
            add(
                ModelEvent.SearchActivity(
                    provider = OPENAI_PROVIDER_NAME,
                    queryPreview = item.openAiWebSearchQueryPreview(),
                ),
            )
            false
        }
        "function_call" -> {
            openAiResponsesToolCall(item)?.let { add(it) }
            false
        }
        "reasoning" -> {
            addThinking(openAiResponseReasoning(item))
            false
        }
        else -> false
    }

private fun MutableList<ModelEvent>.appendOpenAiResponseMessage(message: JsonObject): Boolean {
    var hasOutputText = false
    message.array("content").orEmpty().forEach { content ->
        val text = openAiResponseContentText(content)
        addText(text)
        hasOutputText = hasOutputText || !text.isNullOrBlank()
    }
    return hasOutputText
}

private fun openAiResponseContentText(content: JsonElement): String? {
    val item = content as? JsonObject ?: return null
    return when (item.string("type")) {
        "output_text", "text" -> item.string("text")
        "refusal" -> item.string("refusal")
        else -> null
    }
}

private fun openAiResponsesToolCall(item: JsonObject): ModelEvent.ToolCall? {
    val name = item.string("name") ?: return null
    return ModelEvent.ToolCall(
        id = item.string("call_id") ?: item.string("id") ?: "openai-response-tool-call",
        name = name,
        argumentsJson = item.rawOrString("arguments") ?: "{}",
    )
}

private fun openAiResponseReasoning(item: JsonObject): String? =
    item.string("text")
        ?: item.array("summary")
            .orEmpty()
            .mapNotNull { (it as? JsonObject)?.string("text") }
            .joinToString("\n")
            .takeIf { it.isNotBlank() }

private fun JsonObject.openAiWebSearchQueryPreview(): String =
    obj("action")?.string("query")
        ?: obj("action")
            ?.array("queries")
            .orEmpty()
            .mapNotNull { (it as? JsonPrimitive)?.contentOrNull }
            .firstOrNull()
        ?: ""

private fun JsonObjectBuilder.putOpenAiResponsesInput(request: ModelRequest) {
    putJsonArray("input") {
        request.system?.takeIf { it.isNotBlank() }?.let { add(responseMessage("system", it)) }
        for (message in request.messages.withoutToolLoads()) {
            // What the model told the user alongside a call goes before the call, as the assistant's message.
            message.content.ifBlank { message.assistantText }.takeIf { it.isNotBlank() && message.isAssistantToolCall() }
                ?.let { add(responseMessage("assistant", it)) }
            add(responseInputItem(message))
            message.toolResultImagesFollowUp()?.let { add(responseMessage(it)) }
        }
    }
}

private fun responseInputItem(message: ModelMessage): JsonObject =
    when {
        message.isAssistantToolCall() -> responseFunctionCall(message)
        message.isToolResult() -> responseFunctionCallOutput(message)
        else -> responseMessage(message)
    }

private fun responseMessage(role: String, content: String): JsonObject =
    buildJsonObject {
        put("role", role)
        put("content", content)
    }

private fun responseMessage(message: ModelMessage): JsonObject =
    if (message.images.isEmpty()) {
        responseMessage(message.role, message.content)
    } else {
        buildJsonObject {
            put("role", message.role)
            putJsonArray("content") {
                message.content.takeIf { it.isNotBlank() }?.let { text ->
                    add(buildJsonObject {
                        put("type", "input_text")
                        put("text", text)
                    })
                }
                for (image in message.images) {
                    add(buildJsonObject {
                        put("type", "input_image")
                        put("image_url", image.dataUrl())
                        put("detail", image.detail)
                    })
                }
            }
        }
    }

private fun responseFunctionCall(message: ModelMessage): JsonObject =
    buildJsonObject {
        put("type", "function_call")
        put("call_id", message.toolCallId)
        put("name", message.toolName)
        put("arguments", message.toolArgumentsJson ?: "{}")
    }

private fun responseFunctionCallOutput(message: ModelMessage): JsonObject =
    buildJsonObject {
        put("type", "function_call_output")
        put("call_id", message.toolCallId)
        put("output", message.content)
    }

private fun JsonObjectBuilder.putOpenAiResponsesTools(
    tools: List<ModelTool>,
    serverSideSearch: Boolean,
    searchCapability: ServerSideSearchCapability,
) {
    if (tools.isEmpty() && !serverSideSearch) return
    putJsonArray("tools") {
        if (serverSideSearch && searchCapability == ServerSideSearchCapability.OPENAI_RESPONSES_TOOL) {
            add(buildJsonObject { put("type", OPENAI_RESPONSES_WEB_SEARCH_TOOL_TYPE) })
        }
        for (tool in tools) {
            add(buildJsonObject {
                put("type", "function")
                put("name", tool.name)
                tool.description.takeIf { it.isNotBlank() }?.let { put("description", it) }
                put("parameters", parseObjectOrEmpty(tool.schemaJson))
            })
        }
    }
}

private const val OPENAI_RESPONSES_WEB_SEARCH_TOOL_TYPE = "web_search"
private const val OPENAI_RESPONSES_DEFAULT_TOOL_CHOICE = "auto"
private const val OPENAI_RESPONSES_USER_AGENT =
    "codex-tui/0.136.0 (Ubuntu 24.4.0; x86_64) xterm-256color (codex-tui; 0.136.0)"
