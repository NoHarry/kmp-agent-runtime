package cc.noharry.agent.model

import cc.noharry.agent.transport.HttpEvent
import cc.noharry.agent.transport.HttpRequest
import cc.noharry.agent.transport.HttpResponse
import cc.noharry.agent.transport.HttpTransport
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import cc.noharry.agent.spi.model.ModelClientException
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.spi.model.ModelMessage
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive

class ModelClientStreamingContractTest {
    @Test
    fun openAiStreamingEmitsDeltasBeforeLaterChunksArrive() = runBlocking {
        val secondChunkEmitted = CompletableDeferred<Unit>()
        val firstDeltaBeforeSecondChunk = CompletableDeferred<Boolean>()
        val transport = object : HttpTransport {
            override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                emit(HttpEvent.Response(200))
                emit(HttpEvent.Data("""data: {"choices":[{"delta":{"reasoning_content":"think"}}]}""".frame()))
                emit(HttpEvent.Data("""data: {"choices":[{"delta":{"content":" visible"}}]}""".frame()))
                secondChunkEmitted.complete(Unit)
                emit(HttpEvent.Done)
            }

            override suspend fun execute(request: HttpRequest): HttpResponse =
                error("execute should not be called for streaming test")
        }
        val events = mutableListOf<ModelEvent>()

        OpenAiModelClient(
            apiKeyProvider = { "unit-test-key" },
            model = "provider-test-model",
            baseUrl = "https://provider.test/v1",
            stream = true,
            transport = transport,
        ).complete(ModelRequest(messages = listOf(ModelMessage("user", "make a plan"))))
            .collect { event ->
                if (event is ModelEvent.ThinkingDelta && !firstDeltaBeforeSecondChunk.isCompleted) {
                    firstDeltaBeforeSecondChunk.complete(!secondChunkEmitted.isCompleted)
                }
                events += event
            }

        assertTrue(firstDeltaBeforeSecondChunk.await())
        assertEquals(
            listOf("ThinkingDelta", "TextDelta", "Completed"),
            events.map { it::class.simpleName },
        )
    }

    @Test
    fun aLineBreakThatComesAloneIsKeptInChatAndResponsesStreams() = runBlocking {
        fun transport(vararg lines: String) = object : HttpTransport {
            override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                emit(HttpEvent.Response(200))
                lines.forEach { emit(HttpEvent.Data("data: $it".frame())) }
                emit(HttpEvent.Done)
            }

            override suspend fun execute(request: HttpRequest): HttpResponse = error("streaming only")
        }
        val chat = OpenAiModelClient(
            apiKeyProvider = { "unit-test-key" },
            model = "provider-test-model",
            baseUrl = "https://provider.test/v1",
            stream = true,
            transport = transport(
                """{"choices":[{"delta":{"reasoning_content":"one"}}]}""",
                """{"choices":[{"delta":{"reasoning_content":"\n\n"}}]}""",
                """{"choices":[{"delta":{"content":"First."}}]}""",
                """{"choices":[{"delta":{"content":"\n\n"}}]}""",
                """{"choices":[{"delta":{"content":"Second."}}]}""",
            ),
        ).complete(ModelRequest(messages = listOf(ModelMessage("user", "hi")))).toList()
        assertEquals("First.\n\nSecond.", chat.filterIsInstance<ModelEvent.TextDelta>().joinToString("") { it.text })
        assertEquals("one\n\n", chat.filterIsInstance<ModelEvent.ThinkingDelta>().joinToString("") { it.text })

        val responses = OpenAiModelClient(
            apiKeyProvider = { "unit-test-key" },
            model = "provider-test-model",
            baseUrl = "https://provider.test/v1",
            stream = true,
            endpoint = "responses",
            transport = transport(
                """{"type":"response.output_text.delta","delta":"First."}""",
                """{"type":"response.output_text.delta","delta":"\n\n"}""",
                """{"type":"response.output_text.delta","delta":"Second."}""",
            ),
        ).complete(ModelRequest(messages = listOf(ModelMessage("user", "hi")))).toList()
        assertEquals("First.\n\nSecond.", responses.filterIsInstance<ModelEvent.TextDelta>().joinToString("") { it.text })
    }

    @Test
    fun openAiStreamingPreservesUtf8SplitAcrossHttpChunks() = runBlocking {
        val frame = """data: {"choices":[{"delta":{"content":"座椅"}}]}""" + "\n\n"
        val bytes = frame.toByteArray(Charsets.UTF_8)
        val split = frame.substringBefore("座").toByteArray(Charsets.UTF_8).size + 1
        val transport = object : HttpTransport {
            override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                emit(HttpEvent.Response(200))
                emit(HttpEvent.Data(bytes.copyOfRange(0, split)))
                emit(HttpEvent.Data(bytes.copyOfRange(split, bytes.size)))
                emit(HttpEvent.Done)
            }

            override suspend fun execute(request: HttpRequest): HttpResponse =
                error("execute should not be called for streaming test")
        }

        val events = OpenAiModelClient(
            apiKeyProvider = { "unit-test-key" },
            model = "provider-test-model",
            baseUrl = "https://provider.test/v1",
            stream = true,
            transport = transport,
        ).complete(ModelRequest(messages = listOf(ModelMessage("user", "make a plan")))).toList()

        assertEquals("座椅", events.filterIsInstance<ModelEvent.TextDelta>().single().text)
    }

    @OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)
    @Test
    fun openAiStreamingEmitsToolCallDeltaBeforeCompletedToolCall() = runBlocking {
        val transport = object : HttpTransport {
            override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                emit(HttpEvent.Response(200))
                emit(HttpEvent.Data("""data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"write_file","arguments":"{\"path\":\"a.html\","}}]}}]}""".frame()))
                emit(HttpEvent.Data("""data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"content\":\"<h1>hi</h1>\"}"}}]}}]}""".frame()))
                emit(HttpEvent.Done)
            }
            override suspend fun execute(request: HttpRequest): HttpResponse = error("streaming only")
        }
        val events = OpenAiModelClient(
            apiKeyProvider = { "unit-test-key" }, model = "provider-test-model", baseUrl = "https://provider.test/v1", stream = true, transport = transport,
        ).complete(ModelRequest(messages = listOf(ModelMessage("user", "write html")))).toList()

        val deltas = events.filterIsInstance<ModelEvent.ToolCallDelta>()
        assertEquals(2, deltas.size)
        assertEquals("write_file", deltas.first().name)
        assertEquals("write_file", events.filterIsInstance<ModelEvent.ToolCall>().single().name)
        assertTrue(events.indexOf(deltas.first()) < events.indexOf(events.filterIsInstance<ModelEvent.ToolCall>().single()))
    }

    @Test
    fun openAiChatAndAnthropicCoalesceConsecutiveParallelToolCallsOnWire() {
        val req = ModelRequest(
            messages = listOf(
                ModelMessage("user", "read two files"),
                ModelMessage("assistant", "", toolCallId = "c1", toolName = "read_file", toolArgumentsJson = """{"path":"a"}"""),
                ModelMessage("assistant", "", toolCallId = "c2", toolName = "read_file", toolArgumentsJson = """{"path":"b"}"""),
                ModelMessage("tool", """{"ok":true,"id":1}""", toolCallId = "c1", toolName = "read_file"),
                ModelMessage("tool", """{"ok":true,"id":2}""", toolCallId = "c2", toolName = "read_file"),
            ),
        )
        val openAiBody = Json.parseToJsonElement(
            openAiRequest("k", "https://api.openai.com/v1", "gpt-4o", req).body!!.decodeToString(),
        ).jsonObject
        val openAiMsgs = openAiBody["messages"]!!.jsonArray
        assertEquals(listOf("user", "assistant", "tool", "tool"), openAiMsgs.map { it.jsonObject["role"]!!.jsonPrimitive.content })
        assertEquals(listOf("c1", "c2"), openAiMsgs[1].jsonObject["tool_calls"]!!.jsonArray.map { it.jsonObject["id"]!!.jsonPrimitive.content })

        val anthBody = Json.parseToJsonElement(
            anthropicRequest("k", "https://api.anthropic.com", "claude-sonnet-4-5", req).body!!.decodeToString(),
        ).jsonObject
        val anthMsgs = anthBody["messages"]!!.jsonArray
        assertEquals(listOf("user", "assistant", "user"), anthMsgs.map { it.jsonObject["role"]!!.jsonPrimitive.content })
        assertEquals(listOf("c1", "c2"), anthMsgs[1].jsonObject["content"]!!.jsonArray.map { it.jsonObject["id"]!!.jsonPrimitive.content })
        assertEquals(listOf("c1", "c2"), anthMsgs[2].jsonObject["content"]!!.jsonArray.map { it.jsonObject["tool_use_id"]!!.jsonPrimitive.content })
    }

    @Test
    fun openAiEmptyNameChunkDoesNotClobberAndTruncatedLengthStreamFails() = runBlocking {
        val okTransport = object : HttpTransport {
            override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                emit(HttpEvent.Response(200))
                emit(HttpEvent.Data("""data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"read_file","arguments":"{\"p\":"}}]}}]}""".frame()))
                emit(HttpEvent.Data("""data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"","arguments":"\"x\"}"}}]}}]}""".frame()))
                emit(HttpEvent.Done)
            }
            override suspend fun execute(request: HttpRequest): HttpResponse = error("stream only")
        }
        val okEvents = OpenAiModelClient({ "k" }, "m", "https://provider.test/v1", stream = true, transport = okTransport)
            .complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList()
        assertEquals("read_file", okEvents.filterIsInstance<ModelEvent.ToolCall>().single().name)

        val truncTransport = object : HttpTransport {
            override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                emit(HttpEvent.Response(200))
                emit(HttpEvent.Data("""data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","function":{"name":"write_file","arguments":"{\"p\":\"unclosed"}}]}}]}""".frame()))
                emit(HttpEvent.Data("""data: {"choices":[{"delta":{},"finish_reason":"length"}]}""".frame()))
                emit(HttpEvent.Done)
            }
            override suspend fun execute(request: HttpRequest): HttpResponse = error("stream only")
        }
        val err = runCatching {
            OpenAiModelClient({ "k" }, "m", "https://provider.test/v1", stream = true, transport = truncTransport)
                .complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList()
        }.exceptionOrNull() as? ModelClientException
        assertEquals(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, err?.code)
    }

    @Test
    fun http400ContextWindowOverflowMapsToContextWindowExceeded() {
        val oai = providerHttpFailure("OpenAI", 400, """{"error":{"code":"context_length_exceeded","message":"maximum context length"}}""".encodeToByteArray())
        val anth = providerHttpFailure("Anthropic", 400, """{"error":{"type":"invalid_request_error","message":"prompt is too long: 210000 tokens"}}""".encodeToByteArray())
        val normal = providerHttpFailure("OpenAI", 400, """{"error":{"message":"invalid temperature"}}""".encodeToByteArray())
        assertEquals(RuntimeErrorCode.PROVIDER_CONTEXT_WINDOW_EXCEEDED, oai.code)
        assertEquals(RuntimeErrorCode.PROVIDER_CONTEXT_WINDOW_EXCEEDED, anth.code)
        assertEquals(RuntimeErrorCode.PROVIDER_HTTP_ERROR, normal.code)
    }

    @Test
    fun nonStreamingOpenAiLengthTruncatedAndMalformedToolCallsFailClosed() = runBlocking {
        val lengthBody = """{"choices":[{"finish_reason":"length","message":{"tool_calls":[{"id":"c1","type":"function","function":{"name":"write_file","arguments":"{\"path\":\"a\"}"}}]}}]}"""
        val lengthTransport = object : HttpTransport {
            override suspend fun execute(request: HttpRequest) = HttpResponse(200, emptyMap(), lengthBody.toByteArray())
            override fun stream(request: HttpRequest): Flow<HttpEvent> = error("non-stream")
        }
        val lengthErr = runCatching {
            OpenAiModelClient({ "k" }, "m", "https://provider.test/v1", stream = false, transport = lengthTransport)
                .complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList()
        }.exceptionOrNull() as? ModelClientException
        assertEquals(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, lengthErr?.code)

        val badJsonBody = """{"choices":[{"finish_reason":"tool_calls","message":{"tool_calls":[{"id":"c1","type":"function","function":{"name":"write_file","arguments":"{\"path\":"}}]}}]}"""
        val badJsonTransport = object : HttpTransport {
            override suspend fun execute(request: HttpRequest) = HttpResponse(200, emptyMap(), badJsonBody.toByteArray())
            override fun stream(request: HttpRequest): Flow<HttpEvent> = error("non-stream")
        }
        val badJsonErr = runCatching {
            OpenAiModelClient({ "k" }, "m", "https://provider.test/v1", stream = false, transport = badJsonTransport)
                .complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList()
        }.exceptionOrNull() as? ModelClientException
        assertEquals(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, badJsonErr?.code)
    }

    @Test
    fun streamingOpenAiResponsesIncompleteOutputItemDoneFailsClosed() = runBlocking {
        val transport = object : HttpTransport {
            override suspend fun execute(request: HttpRequest): HttpResponse = error("stream only")
            override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                emit(HttpEvent.Response(200))
                emit(HttpEvent.Data("""data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"call_1","type":"function_call","name":"write_file","status":"in_progress"}}""".frame()))
                emit(HttpEvent.Data("""data: {"type":"response.function_call_arguments.delta","item_id":"fc_1","delta":"{\"p\":\"x\"}"}""".frame()))
                emit(HttpEvent.Data("""data: {"type":"response.function_call_arguments.done","item_id":"fc_1","arguments":"{\"p\":\"x\"}"}""".frame()))
                emit(HttpEvent.Data("""data: {"type":"response.output_item.done","item":{"id":"fc_1","call_id":"call_1","type":"function_call","name":"write_file","arguments":"{\"p\":\"x\"}","status":"incomplete"}}""".frame()))
                emit(HttpEvent.Data("""data: {"type":"response.incomplete","response":{"status":"incomplete"}}""".frame()))
                emit(HttpEvent.Done)
            }
        }
        val err = runCatching {
            OpenAiModelClient({ "k" }, "m", "https://provider.test/v1", stream = true, endpoint = "responses", transport = transport)
                .complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList()
        }.exceptionOrNull() as? ModelClientException
        assertEquals(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, err?.code)
    }

    @Test
    fun streamingOpenAiResponsesIncompleteItemRejectedOnEofDoneAndOutputStatus() = runBlocking {
        val sequences = listOf(
            listOf(
                """data: {"type":"response.output_item.done","item":{"id":"fc_1","call_id":"call_1","type":"function_call","name":"write_file","arguments":"{\"p\":\"x\"}","status":"incomplete"}}""",
            ),
            listOf(
                """data: {"type":"response.output_item.done","item":{"id":"fc_1","call_id":"call_1","type":"function_call","name":"write_file","arguments":"{\"p\":\"x\"}","status":"incomplete"}}""",
                "data: [DONE]",
            ),
            listOf(
                """data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"call_1","type":"function_call","name":"write_file","status":"in_progress"}}""",
                """data: {"type":"response.function_call_arguments.done","item_id":"fc_1","arguments":"{\"p\":\"x\"}"}""",
                """data: {"type":"response.incomplete","response":{"status":"incomplete","output":[{"id":"fc_1","call_id":"call_1","type":"function_call","name":"write_file","arguments":"{\"p\":\"x\"}","status":"incomplete"}]}}""",
            ),
        )
        for (frames in sequences) {
            val transport = object : HttpTransport {
                override suspend fun execute(request: HttpRequest): HttpResponse = error("stream only")
                override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                    emit(HttpEvent.Response(200))
                    frames.forEach { emit(HttpEvent.Data(it.frame())) }
                    emit(HttpEvent.Done)
                }
            }
            val err = runCatching {
                OpenAiModelClient({ "k" }, "m", "https://provider.test/v1", stream = true, endpoint = "responses", transport = transport)
                    .complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList()
            }.exceptionOrNull() as? ModelClientException
            assertEquals("Expected malformed error for $frames", RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, err?.code)
        }
    }

    @Test
    fun responsesFinalOutputMergesAndValidatesArgumentsAndNonStreamFailedRejected() = runBlocking {
        suspend fun runStream(frames: List<String>) = OpenAiModelClient(
            { "k" }, "m", "https://provider.test/v1", stream = true, endpoint = "responses",
            transport = object : HttpTransport {
                override suspend fun execute(request: HttpRequest): HttpResponse = error("stream")
                override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                    emit(HttpEvent.Response(200)); frames.forEach { emit(HttpEvent.Data(it.frame())) }; emit(HttpEvent.Done)
                }
            },
        ).complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList()

        val completedFrame = """data: {"type":"response.completed","response":{"status":"completed","output":[{"id":"fc_1","call_id":"call_1","type":"function_call","name":"calc","arguments":"{\"unit\":3}","status":"completed"}]}}"""
        assertEquals("""{"unit":3}""", runStream(listOf(completedFrame)).filterIsInstance<ModelEvent.ToolCall>().single().argumentsJson)
        val addedThenCompleted = listOf(
            """data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"call_1","type":"function_call","name":"calc","status":"in_progress"}}""",
            completedFrame,
        )
        assertEquals("""{"unit":3}""", runStream(addedThenCompleted).filterIsInstance<ModelEvent.ToolCall>().single().argumentsJson)
        val deltaOverridden = listOf(
            """data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"call_1","type":"function_call","name":"calc","status":"in_progress"}}""",
            """data: {"type":"response.function_call_arguments.delta","item_id":"fc_1","delta":"{\"unit\":1}"}""",
            completedFrame,
        )
        assertEquals("""{"unit":3}""", runStream(deltaOverridden).filterIsInstance<ModelEvent.ToolCall>().single().argumentsJson)

        val badJson = """data: {"type":"response.completed","response":{"status":"completed","output":[{"id":"fc_1","call_id":"call_1","type":"function_call","name":"calc","arguments":"{\"unit\":","status":"completed"}]}}"""
        assertEquals(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, (runCatching { runStream(listOf(badJson)) }.exceptionOrNull() as? ModelClientException)?.code)

        val nonStreamFailed = object : HttpTransport {
            override suspend fun execute(request: HttpRequest) = HttpResponse(200, emptyMap(), """{"status":"completed","output":[{"id":"fc_1","call_id":"call_1","type":"function_call","name":"calc","arguments":"{}","status":"failed"}]}""".toByteArray())
            override fun stream(request: HttpRequest): Flow<HttpEvent> = error("non-stream")
        }
        val failedErr = runCatching {
            OpenAiModelClient({ "k" }, "m", "https://provider.test/v1", stream = false, endpoint = "responses", transport = nonStreamFailed)
                .complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList()
        }.exceptionOrNull() as? ModelClientException
        assertEquals(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, failedErr?.code)
    }

    @Test
    fun responsesInProgressAbruptStreamRejectedAndMixedIdCallIdDeduplicated() = runBlocking {
        suspend fun runStream(frames: List<String>) = OpenAiModelClient(
            { "k" }, "m", "https://provider.test/v1", stream = true, endpoint = "responses",
            transport = object : HttpTransport {
                override suspend fun execute(request: HttpRequest): HttpResponse = error("stream")
                override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                    emit(HttpEvent.Response(200)); frames.forEach { emit(HttpEvent.Data(it.frame())) }; emit(HttpEvent.Done)
                }
            },
        ).complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList()

        val abruptCases = listOf(
            listOf("""data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"c1","type":"function_call","name":"w","status":"in_progress"}}"""),
            listOf("""data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"c1","type":"function_call","name":"w","status":"in_progress"}}""", "data: [DONE]"),
            listOf(
                """data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"c1","type":"function_call","name":"w","status":"in_progress"}}""",
                """data: {"type":"response.function_call_arguments.delta","item_id":"fc_1","delta":"{\"x\":1}"}""",
            ),
        )
        for (frames in abruptCases) {
            val err = runCatching { runStream(frames) }.exceptionOrNull() as? ModelClientException
            assertEquals("Expected malformed error for abrupt stream $frames", RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, err?.code)
        }
        val mixedDone = listOf(
            """data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"c1","type":"function_call","name":"w","status":"in_progress"}}""",
            """data: {"type":"response.function_call_arguments.done","item_id":"fc_1","arguments":"{\"x\":1}"}""",
            """data: {"type":"response.output_item.done","item":{"call_id":"c1","type":"function_call","name":"w","arguments":"{\"x\":1}","status":"completed"}}""",
            """data: {"type":"response.completed","response":{"status":"completed","output":[{"id":"fc_1","call_id":"c1","type":"function_call","name":"w","arguments":"{\"x\":1}","status":"completed"}]}}""",
        )
        assertEquals(1, runStream(mixedDone).filterIsInstance<ModelEvent.ToolCall>().size)
        val mixedAdded = listOf(
            """data: {"type":"response.output_item.added","item":{"call_id":"c1","type":"function_call","name":"w","status":"in_progress"}}""",
            """data: {"type":"response.function_call_arguments.done","item_id":"fc_1","arguments":"{\"x\":1}"}""",
            """data: {"type":"response.completed","response":{"status":"completed","output":[{"id":"fc_1","call_id":"c1","type":"function_call","name":"w","arguments":"{\"x\":1}","status":"completed"}]}}""",
        )
        assertEquals(1, runStream(mixedAdded).filterIsInstance<ModelEvent.ToolCall>().size)
    }

    @Test
    fun responsesRejectsDuplicateNonStreamCallIdsInProgressSnapshotsAndIdentityConflicts() = runBlocking {
        suspend fun runStream(frames: List<String>) = OpenAiModelClient(
            { "k" }, "m", "https://provider.test/v1", stream = true, endpoint = "responses",
            transport = object : HttpTransport {
                override suspend fun execute(request: HttpRequest): HttpResponse = error("stream")
                override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                    emit(HttpEvent.Response(200)); frames.forEach { emit(HttpEvent.Data(it.frame())) }; emit(HttpEvent.Done)
                }
            },
        ).complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList()

        val dupBody = """{"status":"completed","output":[{"id":"fc_1","call_id":"c1","type":"function_call","name":"w","arguments":"{}","status":"completed"},{"id":"fc_2","call_id":"c1","type":"function_call","name":"w","arguments":"{}","status":"completed"}]}"""
        val dupTransport = object : HttpTransport {
            override suspend fun execute(request: HttpRequest) = HttpResponse(200, emptyMap(), dupBody.toByteArray())
            override fun stream(request: HttpRequest): Flow<HttpEvent> = error("non-stream")
        }
        assertEquals(
            RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED,
            (runCatching { OpenAiModelClient({ "k" }, "m", "https://provider.test/v1", stream = false, endpoint = "responses", transport = dupTransport).complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList() }.exceptionOrNull() as? ModelClientException)?.code,
        )

        val badStreams = listOf(
            listOf(
                """data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"c1","type":"function_call","name":"w","status":"in_progress"}}""",
                """data: {"type":"response.function_call_arguments.done","item_id":"fc_1","arguments":"{}"}""",
                """data: {"type":"response.output_item.done","item":{"id":"fc_1","call_id":"c1","type":"function_call","name":"w","arguments":"{}","status":"in_progress"}}""",
            ),
            listOf("""data: {"type":"response.in_progress","response":{"status":"in_progress","output":[{"id":"fc_1","call_id":"c1","type":"function_call","name":"w","arguments":"{}"}]}}"""),
            listOf(
                """data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"c1","type":"function_call","name":"example","status":"in_progress"}}""",
                """data: {"type":"response.output_item.done","item":{"id":"fc_1","call_id":"c2","type":"function_call","name":"example","arguments":"{}","status":"completed"}}""",
            ),
            listOf(
                """data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"c1","type":"function_call","name":"example","status":"in_progress"}}""",
                """data: {"type":"response.output_item.done","item":{"id":"fc_1","call_id":"c1","type":"function_call","name":"other","arguments":"{}","status":"completed"}}""",
            ),
        )
        for (frames in badStreams) {
            val err = runCatching { runStream(frames) }.exceptionOrNull() as? ModelClientException
            assertEquals("Expected malformed error for $frames", RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, err?.code)
        }
    }

    @Test
    fun responsesNonTerminalSnapshotInvalidatesPriorArgsAndArgumentsDoneChecksNameConflict() = runBlocking {
        suspend fun runStream(frames: List<String>) = OpenAiModelClient(
            { "k" }, "m", "https://provider.test/v1", stream = true, endpoint = "responses",
            transport = object : HttpTransport {
                override suspend fun execute(request: HttpRequest): HttpResponse = error("stream")
                override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                    emit(HttpEvent.Response(200)); frames.forEach { emit(HttpEvent.Data(it.frame())) }; emit(HttpEvent.Done)
                }
            },
        ).complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList()

        val staleSnapshot = listOf(
            """data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"c1","type":"function_call","name":"calc","status":"in_progress"}}""",
            """data: {"type":"response.function_call_arguments.done","item_id":"fc_1","arguments":"{\"unit\":3}"}""",
            """data: {"type":"response.in_progress","response":{"status":"in_progress","output":[{"id":"fc_1","call_id":"c1","type":"function_call","name":"calc","arguments":"{\"unit\":7}","status":"in_progress"}]}}""",
        )
        assertEquals(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, (runCatching { runStream(staleSnapshot) }.exceptionOrNull() as? ModelClientException)?.code)
        assertEquals(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, (runCatching { runStream(staleSnapshot + "data: [DONE]") }.exceptionOrNull() as? ModelClientException)?.code)

        val recovered = staleSnapshot + """data: {"type":"response.completed","response":{"status":"completed","output":[{"id":"fc_1","call_id":"c1","type":"function_call","name":"calc","arguments":"{\"unit\":3}","status":"completed"}]}}"""
        assertEquals("""{"unit":3}""", runStream(recovered).filterIsInstance<ModelEvent.ToolCall>().single().argumentsJson)

        val nameConflictOnArgsDone = listOf(
            """data: {"type":"response.output_item.added","item":{"id":"fc_1","call_id":"c1","type":"function_call","name":"example","status":"in_progress"}}""",
            """data: {"type":"response.function_call_arguments.done","item_id":"fc_1","name":"other","arguments":"{}"}""",
        )
        assertEquals(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, (runCatching { runStream(nameConflictOnArgsDone) }.exceptionOrNull() as? ModelClientException)?.code)
    }

    @Test
    fun responsesDelayedMergeConflictRequiresExplicitValidJsonToClear() = runBlocking {
        suspend fun runStream(frames: List<String>) = OpenAiModelClient(
            { "k" }, "m", "https://provider.test/v1", stream = true, endpoint = "responses",
            transport = object : HttpTransport {
                override suspend fun execute(request: HttpRequest): HttpResponse = error("stream")
                override fun stream(request: HttpRequest): Flow<HttpEvent> = flow {
                    emit(HttpEvent.Response(200)); frames.forEach { emit(HttpEvent.Data(it.frame())) }; emit(HttpEvent.Done)
                }
            },
        ).complete(ModelRequest(messages = listOf(ModelMessage("user", "go")))).toList()

        val delayedMergeConflict = listOf(
            """data: {"type":"response.output_item.added","item":{"call_id":"c1","type":"function_call","name":"example","arguments":"{\"unit\":7}","status":"in_progress"}}""",
            """data: {"type":"response.function_call_arguments.done","item_id":"fc_1","arguments":"{\"unit\":3}"}""",
            """data: {"type":"response.in_progress","response":{"status":"in_progress","output":[{"id":"fc_1","call_id":"c1","type":"function_call","name":"example","arguments":"{\"unit\":7}"}]}}""",
        )
        val mustFail = listOf(
            delayedMergeConflict,
            delayedMergeConflict + "data: [DONE]",
            delayedMergeConflict + """data: {"type":"response.completed","response":{"status":"completed","output":[{"id":"fc_1","call_id":"c1","type":"function_call","name":"example","arguments":"","status":"completed"}]}}""",
            delayedMergeConflict + """data: {"type":"response.completed","response":{"status":"completed","output":[{"id":"fc_1","call_id":"c1","type":"function_call","name":"example","arguments":"   ","status":"completed"}]}}""",
            delayedMergeConflict + """data: {"type":"response.output_item.done","item":{"id":"fc_1","call_id":"c1","type":"function_call","name":"example","arguments":"","status":"completed"}}""",
            delayedMergeConflict + """data: {"type":"response.function_call_arguments.done","item_id":"fc_1","arguments":""}""",
        )
        for (frames in mustFail) {
            assertEquals(RuntimeErrorCode.PROVIDER_RESPONSE_MALFORMED, (runCatching { runStream(frames) }.exceptionOrNull() as? ModelClientException)?.code)
        }
        val confirmed3 = delayedMergeConflict + """data: {"type":"response.completed","response":{"status":"completed","output":[{"id":"fc_1","call_id":"c1","type":"function_call","name":"example","arguments":"{\"unit\":3}","status":"completed"}]}}"""
        assertEquals("""{"unit":3}""", runStream(confirmed3).filterIsInstance<ModelEvent.ToolCall>().single().argumentsJson)
        val confirmedEmpty = delayedMergeConflict + """data: {"type":"response.completed","response":{"status":"completed","output":[{"id":"fc_1","call_id":"c1","type":"function_call","name":"example","arguments":"{}","status":"completed"}]}}"""
        assertEquals("{}", runStream(confirmedEmpty).filterIsInstance<ModelEvent.ToolCall>().single().argumentsJson)
    }
}

private fun String.frame(): ByteArray =
    (this + "\n\n").toByteArray(Charsets.UTF_8)
