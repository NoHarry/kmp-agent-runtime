@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.ItemStatus
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.runtime.session.EventTypes
import cc.noharry.agent.session.ExtensionContribution
import cc.noharry.agent.session.ExtensionEventRecord
import cc.noharry.agent.session.SessionCursor
import cc.noharry.agent.session.SessionEvent
import cc.noharry.agent.session.SessionItem
import cc.noharry.agent.session.TurnEvent
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext

class SynthesizedToolEventProjectionTest {
    @Test
    fun registeredSecretInUnknownToolNameIsRedactedAcrossAllLiveAndReplayChannels() = runTest {
        val marker = "fixtureMark90"
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = unknownToolModel("absent_$marker", """{"arg":"$marker"}""")))
        try {
            rt.registerSecrets { listOf(marker) }
            val session = rt.createSession()
            val liveSessionTools = mutableListOf<SessionItem.ToolCall>()
            val handleTools = mutableListOf<SessionItem.ToolCall>()
            val sessTurnDone = CompletableDeferred<Unit>()
            val sessJob = launch(start = CoroutineStart.UNDISPATCHED) {
                session.events().collect { ev ->
                    val te = (ev as? SessionEvent.Turn)?.event ?: return@collect
                    if (te is TurnEvent.ItemStarted && te.item is SessionItem.ToolCall) liveSessionTools += te.item as SessionItem.ToolCall
                    if (te is TurnEvent.ItemCompleted && te.item is SessionItem.ToolCall) liveSessionTools += te.item as SessionItem.ToolCall
                    if (te is TurnEvent.TurnCompleted) sessTurnDone.complete(Unit)
                }
            }
            val handle = session.startTurn(TurnInput.text("call unknown"))
            val handleJob = launch(start = CoroutineStart.UNDISPATCHED) {
                handle.events.collect { te ->
                    if (te is TurnEvent.ItemStarted && te.item is SessionItem.ToolCall) handleTools += te.item as SessionItem.ToolCall
                    if (te is TurnEvent.ItemCompleted && te.item is SessionItem.ToolCall) handleTools += te.item as SessionItem.ToolCall
                }
            }
            assertEquals(TurnStatus.COMPLETED, handle.await().status)
            handleJob.join(); sessTurnDone.await(); sessJob.cancel()
            val snapTools = session.snapshot().items.filterIsInstance<SessionItem.ToolCall>()
            assertEquals(1, snapTools.size)
            assertEquals(2, handleTools.size)
            assertEquals(2, liveSessionTools.size)
            (snapTools + handleTools + liveSessionTools).forEach { item ->
                assertFalse(marker in item.tool, "Tool name leaked secret: ${item.tool}")
                assertFalse(marker in item.arguments, "Args leaked secret: ${item.arguments}")
                assertFalse(marker in item.output.orEmpty(), "Output leaked secret: ${item.output}")
            }
            assertEquals(snapTools.single().tool, handleTools[0].tool)
            assertEquals(snapTools.single().tool, liveSessionTools[1].tool)
        } finally { rt.shutdown() }
    }

    @Test
    fun concurrentExtensionCommitNeverDropsSynthesizedToolEventsAcross30DefaultDispatcherRuns() = runTest {
        withContext(Dispatchers.Default) {
            repeat(30) { runIdx ->
                val store = MemorySessionStore()
                val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = unknownToolModel("missing_tool_$runIdx", "{}")))
                try {
                    val session = rt.createSession()
                    val seen = mutableListOf<SessionEvent>()
                    val extReady = CompletableDeferred<Unit>()
                    val sub = launch(start = CoroutineStart.UNDISPATCHED) {
                        session.events().collect { ev ->
                            seen += ev
                            if (ev is SessionEvent.Extension && ev.eventType == "noted") extReady.complete(Unit)
                        }
                    }
                    val obs = launch(start = CoroutineStart.UNDISPATCHED) {
                        rt.observeStream(TreeId(session.id.value), StreamId.forSession(session.id)).first { it.type == EventTypes.TOOL_RESULT }
                        rt.contributeExtension(
                            session.id,
                            ExtensionContribution("ext-$runIdx", session.id.value, listOf(ExtensionEventRecord("audit", "noted", """{"run":$runIdx}"""))),
                        )
                    }
                    assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("go")).await().status)
                    obs.join(); extReady.await(); sub.cancel()
                    val started = seen.filter { ((it as? SessionEvent.Turn)?.event as? TurnEvent.ItemStarted)?.item is SessionItem.ToolCall }
                    val completed = seen.filter { ((it as? SessionEvent.Turn)?.event as? TurnEvent.ItemCompleted)?.item is SessionItem.ToolCall }
                    val ext = seen.filterIsInstance<SessionEvent.Extension>()
                    assertEquals(1, started.size, "Run $runIdx dropped ItemStarted")
                    assertEquals(1, completed.size, "Run $runIdx dropped ItemCompleted")
                    assertEquals(1, ext.size, "Run $runIdx missing Extension")
                    assertTrue(started[0].cursor.seq < completed[0].cursor.seq && completed[0].cursor.seq < ext[0].cursor.seq)
                } finally { rt.shutdown() }
            }
        }
    }

    @Test
    fun midPairAfterSeqReplayEmitsSynthesizedToolCompletionWithoutDuplicates() = runTest {
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = unknownToolModel("no_such_tool", "{}")))
        try {
            val session = rt.createSession()
            assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("go")).await().status)
            val snapTool = session.snapshot().items.filterIsInstance<SessionItem.ToolCall>().single()
            val startSeq = snapTool.id.value.toLong()
            val fullReplay = session.events(SessionCursor.START).take(4).toList()
            val toolStarts = fullReplay.mapNotNull { ((it as? SessionEvent.Turn)?.event as? TurnEvent.ItemStarted)?.item as? SessionItem.ToolCall }
            val toolEnds = fullReplay.mapNotNull { ((it as? SessionEvent.Turn)?.event as? TurnEvent.ItemCompleted)?.item as? SessionItem.ToolCall }
            assertEquals(listOf(snapTool.id), toolStarts.map { it.id })
            assertEquals(listOf(snapTool.id), toolEnds.map { it.id })
            val midReplay = session.events(SessionCursor(startSeq)).take(2).toList()
            val resumedEnd = midReplay.mapNotNull { ((it as? SessionEvent.Turn)?.event as? TurnEvent.ItemCompleted)?.item as? SessionItem.ToolCall }
            assertEquals(listOf(snapTool.id), resumedEnd.map { it.id })
            assertEquals(ItemStatus.FAILED, resumedEnd.single().status)
        } finally { rt.shutdown() }
    }

    @Test
    fun crossRoundCallIdReuseReplayNeverPairsRejectedStartWithNormalToolResult() = runTest {
        val readProvider = object : ToolProvider {
            override val providerId = "fs"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override suspend fun listTools() = listOf(ToolDescriptor("readFile", "read", """{"type":"object"}""", effectKind = "READ_ONLY"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) = ToolCallResult(true, """{"read":true}""")
        }
        var round = 0
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                when (round++) {
                    0 -> emit(ModelEvent.ToolCall("c1", "noSuch", "{}"))
                    1 -> emit(ModelEvent.ToolCall("c1", "readFile", "{}"))
                    2 -> emit(ModelEvent.ToolCall("c2", "stillMissing", "{}"))
                    else -> emit(ModelEvent.TextDelta("done"))
                }
                emit(ModelEvent.Completed)
            }
        }
        val store = MemorySessionStore()
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, toolProviders = listOf(readProvider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        try {
            val session = rt.createSession()
            assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("three rounds")).await().status)
            val firstResultSeq = store.loadEvents(TreeId(session.id.value), StreamId.forSession(session.id))
                .first { it.type == EventTypes.TOOL_RESULT }.seq
            val replayed = session.events(SessionCursor(firstResultSeq)).take(3).toList()
            val completed = replayed.mapNotNull { ((it as? SessionEvent.Turn)?.event as? TurnEvent.ItemCompleted)?.item as? SessionItem.ToolCall }
            assertEquals(listOf("stillMissing"), completed.map { it.tool })
            assertEquals(listOf(ItemStatus.FAILED), completed.map { it.status })
            assertTrue(completed.none { it.tool == "noSuch" || "\"read\":true" in it.output.orEmpty() })
        } finally { rt.shutdown() }
    }

    @Test
    fun snapshotCursorAtCompletedSynthesizedToolNeverDuplicatesItemCompletedLive() = runTest {
        val releaseRound2 = CompletableDeferred<Unit>()
        var round = 0
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (round++ == 0) { emit(ModelEvent.ToolCall("c1", "noSuch", "{}")); emit(ModelEvent.Completed) }
                else { releaseRound2.await(); emit(ModelEvent.TextDelta("done")); emit(ModelEvent.Completed) }
            }
        }
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = model))
        try {
            val session = rt.createSession()
            val handoffEvents = mutableListOf<SessionEvent>()
            val subscribed = CompletableDeferred<Unit>()
            val startWatcher = launch(start = CoroutineStart.UNDISPATCHED) {
                session.events().first { ((it as? SessionEvent.Turn)?.event as? TurnEvent.ItemStarted)?.item is SessionItem.ToolCall }
                val snap = session.snapshot()
                val second = launch(start = CoroutineStart.UNDISPATCHED) {
                    session.events(snap.cursor).collect { ev ->
                        handoffEvents += ev
                        if ((ev as? SessionEvent.Turn)?.event is TurnEvent.TurnCompleted) subscribed.complete(Unit)
                    }
                }
                delay(20L); releaseRound2.complete(Unit); subscribed.await(); second.cancel()
            }
            assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("go")).await().status)
            startWatcher.join()
            val dupes = handoffEvents.mapNotNull { ((it as? SessionEvent.Turn)?.event as? TurnEvent.ItemCompleted)?.item as? SessionItem.ToolCall }
            assertEquals(emptyList(), dupes, "Subscription at snapshot cursor after completed tool must NOT re-deliver ItemCompleted")
        } finally { rt.shutdown() }
    }

    private fun unknownToolModel(toolName: String, argsJson: String): ModelClient {
        var round = 0
        return object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (round++ == 0) {
                    emit(ModelEvent.ToolCall("c1", toolName, argsJson)); emit(ModelEvent.Completed)
                } else {
                    emit(ModelEvent.TextDelta("done")); emit(ModelEvent.Completed)
                }
            }
        }
    }
}
