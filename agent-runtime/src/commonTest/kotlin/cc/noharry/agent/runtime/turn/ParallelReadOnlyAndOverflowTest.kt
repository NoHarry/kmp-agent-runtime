@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.runtime.session.EventTypes
import cc.noharry.agent.runtime.session.KernelEvent
import cc.noharry.agent.runtime.session.SessionEventCodec
import cc.noharry.agent.session.CompactionRequest
import cc.noharry.agent.session.CompactionResult
import cc.noharry.agent.session.CompactionStrategy
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionItem
import cc.noharry.agent.session.TurnEvent
import cc.noharry.agent.session.TurnHandle
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnLifecycleHook
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolAnnotations
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.runtime.session.RecordRedactor
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelClientException
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelMessage
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.spi.model.ModelTool
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlin.concurrent.atomics.AtomicInt
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest

@OptIn(ExperimentalAtomicApi::class)
class ParallelReadOnlyAndOverflowTest {
    private class ConcurrencyProbeProvider(
        private val readActive: AtomicInt,
        private val readPeak: AtomicInt,
        private val writeOverlapSeen: AtomicInt,
    ) : ToolProvider {
        override val providerId = "probe"
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(16)
        override suspend fun listTools() = listOf(
            ToolDescriptor("read_slow", "read", """{"type":"object"}""", effectKind = "READ_ONLY"),
            ToolDescriptor("write_op", "write", """{"type":"object"}""", effectKind = "MUTATING"),
        )
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
            if (toolName == "write_op") {
                if (readActive.load() > 0) writeOverlapSeen.fetchAndAdd(1)
                delay(20L)
                return ToolCallResult(true, """{"op":"write","args":$argumentsJson}""")
            }
            val now = readActive.fetchAndAdd(1) + 1
            while (true) {
                val cur = readPeak.load()
                if (now <= cur || readPeak.compareAndSet(cur, now)) break
            }
            val sleepMs = when {
                "\"id\":1" in argumentsJson -> 90L
                "\"id\":2" in argumentsJson -> 45L
                "\"id\":4" in argumentsJson -> 60L
                else -> 10L
            }
            return try {
                delay(sleepMs)
                ToolCallResult(true, """{"op":"read","args":$argumentsJson}""")
            } finally {
                readActive.fetchAndAdd(-1)
            }
        }
    }

    @Test
    fun consecutiveReadOnlyCallsRunConcurrentlyAndCommitInOriginalOrderWithMutationsSerialized() = runTest {
        val readActive = AtomicInt(0); val readPeak = AtomicInt(0); val writeOverlap = AtomicInt(0)
        val provider = ConcurrencyProbeProvider(readActive, readPeak, writeOverlap)
        val capturedRequests = mutableListOf<ModelRequest>()
        var round = 0
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                capturedRequests += request
                if (round++ == 0) {
                    emit(ModelEvent.ToolCall("c1", "read_slow", """{"id":1}"""))
                    emit(ModelEvent.ToolCall("c2", "read_slow", """{"id":2}"""))
                    emit(ModelEvent.ToolCall("c3", "read_slow", """{"id":3}"""))
                    emit(ModelEvent.ToolCall("c4", "write_op", """{"id":10}"""))
                    emit(ModelEvent.ToolCall("c5", "read_slow", """{"id":4}"""))
                    emit(ModelEvent.ToolCall("c6", "read_slow", """{"id":5}"""))
                    emit(ModelEvent.Completed)
                } else {
                    emit(ModelEvent.TextDelta("all-done")); emit(ModelEvent.Completed)
                }
            }
        }
        val store = MemorySessionStore()
        val rt = DefaultAgentRuntime(
            store,
            RuntimeConfig(modelClient = model, toolProviders = listOf(provider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL),
        )
        try {
            val session = rt.createSession()
            val res = session.startTurn(TurnInput.text("run mixed batch")).await()
            assertEquals(TurnStatus.COMPLETED, res.status)
            assertTrue(readPeak.load() >= 2, "Expected concurrent READ_ONLY execution (peak=${readPeak.load()})")
            assertEquals(0, writeOverlap.load(), "MUTATING call must never overlap with READ_ONLY calls")
            val stored = store.loadEvents(TreeId(session.id.value), StreamId.forSession(session.id))
            val resultIds = stored.filter { it.type == EventTypes.TOOL_RESULT }
                .map { (SessionEventCodec.decode(it) as KernelEvent.ToolResult).callId }
            assertEquals(listOf("c1", "c2", "c3", "c4", "c5", "c6"), resultIds)
            assertEquals("session:${session.id.value}", capturedRequests.first().promptCacheKey)
            val round2ToolIds = capturedRequests[1].messages.filter { it.role == "tool" }.map { it.toolCallId }
            assertEquals(listOf("c1", "c2", "c3", "c4", "c5", "c6"), round2ToolIds)
        } finally { rt.shutdown() }
    }

    @Test
    fun promptAssemblerAccountsForSystemAndToolsBeforeHistoryBudgetAndSetsCacheKey() = runTest {
        var seenBudget = -1
        val strategy = CompactionStrategy { req: CompactionRequest ->
            seenBudget = req.targetMaxChars
            CompactionResult(listOf(ModelMessage("user", "compacted")), req.messages.size, "compacted")
        }
        val assembler = PromptAssembler(
            systemInstructions = "S".repeat(400),
            compactionStrategy = strategy,
            maxHistoryChars = 1_000,
        )
        val sid = SessionId("sess-cache-1")
        val tid = TurnId("t-1")
        val prefix = assembler.captureTurnStartPrefix(sid, tid)
        val tools = listOf(ModelTool("read_file", "X".repeat(200), description = "D".repeat(100)))
        val history = listOf(ModelMessage("user", "U".repeat(350)))
        val assembled = assembler.assembleDetailed(sid, tid, prefix, history, emptyList(), tools, null)
        assertTrue(assembled.compacted, "350 history chars must trigger compaction when 709 overhead leaves 291 budget")
        assertEquals(1_000 - 400 - ("read_file".length + 200 + 100), seenBudget)
        assertEquals("session:sess-cache-1", assembled.request.promptCacheKey)
    }

    @Test
    fun contextWindowOverflowTriggersSingleAggressiveCompactionRetryThenFailsClosed() = runTest {
        val observedPromptChars = mutableListOf<Int>()
        var attempts = 0
        val retrySucceedsModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                observedPromptChars += PromptAssembler.estimateChars(request.messages)
                if (attempts++ == 0) {
                    throw ModelClientException(RuntimeErrorCode.PROVIDER_CONTEXT_WINDOW_EXCEEDED, recoverable = false, message = "context limit exceeded")
                }
                emit(ModelEvent.TextDelta("recovered-after-compact")); emit(ModelEvent.Completed)
            }
        }
        val rt1 = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = retrySucceedsModel, maxHistoryChars = 1_000))
        try {
            val s = rt1.createSession()
            val res = s.startTurn(TurnInput.text("A".repeat(700))).await()
            assertEquals(TurnStatus.COMPLETED, res.status)
            assertEquals("recovered-after-compact", res.finalResponse)
            assertEquals(2, attempts)
            assertTrue(observedPromptChars[1] <= 500, "Retry must compact history to <= maxHistoryChars/2, got ${observedPromptChars[1]}")
        } finally { rt1.shutdown() }

        var alwaysFailAttempts = 0
        val alwaysOverflowModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                alwaysFailAttempts++
                throw ModelClientException(RuntimeErrorCode.PROVIDER_CONTEXT_WINDOW_EXCEEDED, recoverable = false, message = "still too big")
            }
        }
        val rt2 = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = alwaysOverflowModel, maxHistoryChars = 1_000))
        try {
            val res = rt2.createSession().startTurn(TurnInput.text("B".repeat(700))).await()
            assertEquals(TurnStatus.FAILED, res.status)
            assertEquals(RuntimeErrorCode.PROVIDER_CONTEXT_WINDOW_EXCEEDED.wireCode, res.error?.code)
            assertEquals(2, alwaysFailAttempts, "Overflow must retry AT MOST ONCE per turn")
        } finally { rt2.shutdown() }
    }

    private fun openWorldProbeProvider(active: AtomicInt, peak: AtomicInt): ToolProvider = object : ToolProvider {
        override val providerId = "web"
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(8)
        override suspend fun listTools() = listOf(
            ToolDescriptor(
                "web_search", "search", """{"type":"object"}""", effectKind = "READ_ONLY",
                annotations = ToolAnnotations(readOnlyHint = true, openWorldHint = true),
            ),
        )
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
            val now = active.fetchAndAdd(1) + 1
            if (now > peak.load()) peak.store(now)
            return try { delay(40L); ToolCallResult(true, """{"ok":true}""") } finally { active.fetchAndAdd(-1) }
        }
    }

    @Test
    fun openWorldReadOnlyToolsStaySerialized() = runTest {
        val active = AtomicInt(0); val peak = AtomicInt(0)
        var round = 0
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (round++ == 0) {
                    emit(ModelEvent.ToolCall("w1", "web_search", """{"q":"a"}"""))
                    emit(ModelEvent.ToolCall("w2", "web_search", """{"q":"b"}"""))
                    emit(ModelEvent.Completed)
                } else { emit(ModelEvent.TextDelta("ok")); emit(ModelEvent.Completed) }
            }
        }
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(modelClient = model, toolProviders = listOf(openWorldProbeProvider(active, peak)), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL),
        )
        try {
            assertEquals(TurnStatus.COMPLETED, rt.createSession().startTurn(TurnInput.text("search")).await().status)
            assertEquals(1, peak.load(), "openWorldHint=true tool must NOT run in parallel")
        } finally { rt.shutdown() }
    }

    @Test
    fun openWorldReadOnlyToolRequiresApprovalUnderAsk() = runTest {
        val provider = openWorldProbeProvider(AtomicInt(0), AtomicInt(0))
        var askRound = 0; var asked = false
        val askModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (askRound++ == 0) { emit(ModelEvent.ToolCall("w3", "web_search", """{"q":"c"}""")); emit(ModelEvent.Completed) }
                else { emit(ModelEvent.TextDelta("after-deny")); emit(ModelEvent.Completed) }
            }
        }
        val askRt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(modelClient = askModel, toolProviders = listOf(provider), defaultApprovalPolicy = ApprovalPolicy.ASK),
        )
        try {
            val handle = askRt.createSession().startTurn(TurnInput.text("search ask"))
            handle.events.collect { ev ->
                if (ev is TurnEvent.ItemStarted && ev.item is SessionItem.Approval) {
                    asked = true; (ev.item as SessionItem.Approval).deny("blocked")
                }
            }
            assertTrue(asked, "openWorldHint=true READ_ONLY tool must trigger approval under ASK")
            assertEquals(TurnStatus.COMPLETED, handle.await().status)
        } finally { askRt.shutdown() }
    }

    @Test
    fun parallelBatchInterruptSettlesEveryStartedToolWithZeroOrphans() = runTest {
        val fastDone = CompletableDeferred<Unit>()
        val provider = object : ToolProvider {
            override val providerId = "int-probe"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(8)
            override suspend fun listTools() = listOf(ToolDescriptor("read_wait", "r", """{"type":"object"}""", effectKind = "READ_ONLY"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                if ("\"fast\":true" in argumentsJson) {
                    fastDone.complete(Unit)
                    return ToolCallResult(true, """{"fast":true}""")
                }
                delay(10_000L)
                return ToolCallResult(true, """{"slow":true}""")
            }
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                emit(ModelEvent.ToolCall("f1", "read_wait", """{"fast":true}"""))
                emit(ModelEvent.ToolCall("s2", "read_wait", """{"fast":false}"""))
                emit(ModelEvent.Completed)
            }
        }
        val store = MemorySessionStore()
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, toolProviders = listOf(provider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        try {
            val session = rt.createSession()
            val handle = session.startTurn(TurnInput.text("go"))
            launch { fastDone.await(); delay(20L); handle.interrupt() }
            val res = handle.await()
            assertEquals(TurnStatus.INTERRUPTED, res.status)
            val events = store.loadEvents(TreeId(session.id.value), StreamId.forSession(session.id))
            val startedIds = events.filter { it.type == EventTypes.TOOL_STARTED }.map { (SessionEventCodec.decode(it) as KernelEvent.ToolStarted).callId }
            val resultIds = events.filter { it.type == EventTypes.TOOL_RESULT }.map { (SessionEventCodec.decode(it) as KernelEvent.ToolResult).callId }
            assertEquals(listOf("f1", "s2"), startedIds)
            assertEquals(listOf("f1", "s2"), resultIds)
        } finally { rt.shutdown() }
    }

    @Test
    fun midBatchSteerIsDeferredAfterAllToolResultsInProjectedModelHistory() = runTest {
        val gate = CompletableDeferred<Unit>()
        val started = CompletableDeferred<Unit>()
        val provider = object : ToolProvider {
            override val providerId = "steer-probe"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(8)
            override suspend fun listTools() = listOf(ToolDescriptor("r", "r", """{"type":"object"}""", effectKind = "READ_ONLY"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                started.complete(Unit); gate.await(); return ToolCallResult(true, """{"ok":true}""")
            }
        }
        val captured = mutableListOf<ModelRequest>()
        var round = 0
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                captured += request
                if (round++ == 0) {
                    emit(ModelEvent.ToolCall("t1", "r", "{}")); emit(ModelEvent.ToolCall("t2", "r", "{}")); emit(ModelEvent.Completed)
                } else { emit(ModelEvent.TextDelta("done")); emit(ModelEvent.Completed) }
            }
        }
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = model, toolProviders = listOf(provider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        try {
            val session = rt.createSession()
            val handle = session.startTurn(TurnInput.text("go"))
            launch { started.await(); handle.steer(TurnInput.text("mid-steer")); delay(20L); gate.complete(Unit) }
            assertEquals(TurnStatus.COMPLETED, handle.await().status)
            val roles = captured[1].messages.map { it.role }
            assertEquals(listOf("user", "assistant", "assistant", "tool", "tool", "user"), roles)
        } finally { rt.shutdown() }
    }

    @Test
    fun cancelledOnTurnAdmittedRollsBackQueueSoNextTurnAndShutdownSucceed() = runTest {
        var failFirst = true
        val hook = object : TurnLifecycleHook {
            override suspend fun onTurnAdmitted(sessionId: SessionId, handle: TurnHandle) {
                if (failFirst) { failFirst = false; throw CancellationException("admit-cancelled") }
            }
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                emit(ModelEvent.TextDelta("ok")); emit(ModelEvent.Completed)
            }
        }
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = model, turnLifecycleHook = hook))
        try {
            val session = rt.createSession()
            assertTrue(runCatching { session.startTurn(TurnInput.text("first")) }.exceptionOrNull() is CancellationException)
            val second = session.startTurn(TurnInput.text("second")).await()
            assertEquals(TurnStatus.COMPLETED, second.status)
            assertEquals("ok", second.finalResponse)
        } finally { rt.shutdown() }
    }

    @Test
    fun turnStreamBridgeIsolatesDuplicateToolPrepIdsAndClosesReasoningCleanly() = runTest {
        val emitted = mutableListOf<TurnEvent>()
        val bridge = TurnStreamBridge(TurnId("t1"), "a1", RecordRedactor()) { emitted += it }
        bridge.onModelEvent(ModelEvent.ThinkingDelta("thinking..."))
        bridge.onModelEvent(ModelEvent.ToolCallDelta("c1", "read_file", """{"path":"a"}"""))
        bridge.onModelEvent(ModelEvent.ToolCallDelta("c2", "read_file", """{"path":"b"}"""))
        bridge.onModelEvent(ModelEvent.ThinkingDelta("late-thought-after-close"))
        bridge.invalidate("retry")
        val prepIds = emitted.filterIsInstance<TurnEvent.ItemDelta>().map { it.itemId.value }.filter { ".toolprep." in it }
        assertEquals(listOf("a1.toolprep.read_file", "a1.toolprep.read_file#2"), prepIds)
        val invalidated = emitted.filterIsInstance<TurnEvent.OutputInvalidated>().single().itemIds.map { it.value }
        assertTrue("a1.toolprep.read_file" in invalidated && "a1.toolprep.read_file#2" in invalidated)
        val reasoningDeltasAfterClose = emitted.dropWhile { it !is TurnEvent.ItemCompleted }.filterIsInstance<TurnEvent.ItemDelta>().filter { it.itemId.value.endsWith(".reason") }
        assertTrue(reasoningDeltasAfterClose.isEmpty())
    }
}
