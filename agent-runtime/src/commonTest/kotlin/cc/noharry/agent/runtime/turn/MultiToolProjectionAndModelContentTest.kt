@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.ItemStatus
import cc.noharry.agent.TurnInput
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.runtime.session.KernelEvent
import cc.noharry.agent.runtime.session.RecordRedactor
import cc.noharry.agent.runtime.session.SessionEventCodec
import cc.noharry.agent.runtime.session.SessionProjector
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionItem
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ToolAnnotations
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.ToolSource
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelMessage
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.SessionSummaryRecord
import cc.noharry.agent.store.StoredEvent
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest

class MultiToolProjectionAndModelContentTest {
    @Test
    fun mixedSequentialMultiToolRoundCoalescesIntoSingleReasoningGroupAndUsesCompactModelContent() = runTest {
        val observedRequests = mutableListOf<ModelRequest>()
        val runtime = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = fakeTwoRoundModel(observedRequests),
                toolProviders = listOf(fakeMixedProvider()),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            ),
        )
        val session = runtime.createSession()
        assertEquals("all done", session.startTurn(TurnInput.text("do both")).await().finalResponse)

        val round2 = observedRequests[1].messages
        val assistantTools = round2.filter { it.role == "assistant" && it.toolCallId != null }
        val toolResults = round2.filter { it.role == "tool" }
        assertEquals(listOf("c1", "c2"), assistantTools.map { it.toolCallId })
        assertTrue(round2.indexOfLast { it.role == "assistant" && it.toolCallId != null } < round2.indexOfFirst { it.role == "tool" })
        assertEquals("deep reasoning once", assistantTools[0].reasoningContent)
        assertNull(assistantTools[1].reasoningContent)
        assertEquals(listOf("compact_ro_view", "[exited code=0]\nhi"), toolResults.map { it.content })

        val uiTools = session.snapshot().items.filterIsInstance<SessionItem.ToolCall>()
        assertTrue(uiTools[0].output.orEmpty().contains("verbose_field"))
        assertTrue(uiTools[1].output.orEmpty().contains("\"exit_code\":0"))
    }

    @Test
    fun promptAssemblerEstimateCharsIncludesReasoningContent() {
        val msgs = listOf(ModelMessage(role = "assistant", content = "ok", reasoningContent = "x".repeat(500)))
        assertEquals(502, PromptAssembler.estimateChars(msgs))
    }

    @Test
    fun legacyFlogEventsWithoutResponseGroupOrModelOutputDecodeSafely() {
        val sid = SessionId("s-legacy")
        val tid = TurnId("t-legacy")
        val stream = StreamId.forSession(sid)
        val redactor = RecordRedactor()
        val ev1 = SessionEventCodec.encode(stream, KernelEvent.ToolStarted(tid, "c1", "t1", ToolSource.BACKEND, argumentsJson = "{}", reasoning = "r1"), tid, "sp", 1L, redactor)
        val ev2 = SessionEventCodec.encode(stream, KernelEvent.ToolResult(tid, "c1", "t1", """{"ok":true}""", ItemStatus.COMPLETED), tid, "sp", 2L, redactor)
        val stored = listOf(
            StoredEvent(stream, 1L, 1L, tid, "sp", ev1.type, 1L, ev1.payloadJson),
            StoredEvent(stream, 2L, 2L, tid, "sp", ev2.type, 2L, ev2.payloadJson),
        )
        val record = SessionSummaryRecord(sessionId = sid, treeId = TreeId("tr"), headSeq = 2L, createdAtEpochMillis = 1L, updatedAtEpochMillis = 2L)
        val projected = SessionProjector.project(record, stored, redactor)
        assertEquals("""{"ok":true}""", projected.modelHistory[1].content)
    }

    private fun fakeTwoRoundModel(observed: MutableList<ModelRequest>): ModelClient = object : ModelClient {
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            observed += request
            if (observed.size == 1) {
                emit(ModelEvent.ThinkingDelta("deep reasoning once", signature = "sig-1"))
                emit(ModelEvent.TextDelta("running two tools"))
                emit(ModelEvent.ToolCall("c1", "read_ro", """{"k":"v"}"""))
                emit(ModelEvent.ToolCall("c2", "run_mut", """{"cmd":"echo hi"}"""))
            } else {
                emit(ModelEvent.TextDelta("all done"))
            }
            emit(ModelEvent.Completed)
        }
    }

    private fun fakeMixedProvider(): ToolProvider = object : ToolProvider {
        override val providerId: String = "mixed"
        override suspend fun listTools(): List<ToolDescriptor> = listOf(
            ToolDescriptor("read_ro", inputSchemaJson = """{"type":"object"}""", effectKind = "READ_ONLY", annotations = ToolAnnotations(readOnlyHint = true, destructiveHint = false)),
            ToolDescriptor("run_mut", inputSchemaJson = """{"type":"object"}""", effectKind = "MUTATING", annotations = ToolAnnotations(readOnlyHint = false, destructiveHint = true)),
        )
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult =
            if (toolName == "read_ro") ToolCallResult(true, """{"ok":true,"verbose_field":"structured"}""", modelContent = "compact_ro_view")
            else ToolCallResult(true, """{"ok":true,"exit_code":0,"stdout":"hi"}""", modelContent = "[exited code=0]\nhi")
    }
}
