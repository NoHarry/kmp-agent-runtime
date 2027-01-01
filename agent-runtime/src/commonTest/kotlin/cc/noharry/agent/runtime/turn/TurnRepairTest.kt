@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.TurnStatus
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.SessionStatus
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ToolSource
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.runtime.session.SessionDirectory
import cc.noharry.agent.runtime.session.SessionEventCodec
import cc.noharry.agent.runtime.session.SessionProjector
import cc.noharry.agent.runtime.session.TreeCommitRequest
import cc.noharry.agent.runtime.session.TreeCoordinator
import cc.noharry.agent.runtime.session.KernelEvent
import cc.noharry.agent.runtime.session.RecordRedactor
import cc.noharry.agent.session.CreateChildRequest
import cc.noharry.agent.session.TurnLookup
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

class TurnRepairTest {
    @Test
    fun repairsCutActingToolAndApprovalWithProcessEndedAndAllowsCallIdReuse() = runTest {
        val store = MemorySessionStore()
        val redactor = RecordRedactor()
        val coordinator = TreeCoordinator(store, redactor, backgroundScope)
        val directory = SessionDirectory(coordinator)
        val session = directory.createSession(SessionOptions(sessionId = SessionId("s-crash")))
        val treeId = TreeId(session.id.value)
        val stream = StreamId.forSession(session.id)
        val cutTurn = TurnId("t-cut")

        coordinator.withTree(treeId) { pin ->
            val events = listOf(
                SessionEventCodec.encode(stream, KernelEvent.TurnStarted(cutTurn, "sp-1", "Set AC"), cutTurn, "sp-1", 10L, redactor),
                SessionEventCodec.encode(stream, KernelEvent.ApprovalAsked(cutTurn, "apr-1", "c-1", "set_ac_temp", """{"temp":21}""", "tool:set_ac_temp", "Set AC", "0".repeat(64)), cutTurn, "sp-1", 11L, redactor),
                SessionEventCodec.encode(stream, KernelEvent.ToolStarted(cutTurn, "c-1", "set_ac_temp", ToolSource.BACKEND, "car", """{"temp":21}""", acting = true), cutTurn, "sp-1", 12L, redactor),
            )
            coordinator.commit(treeId, TreeCommitRequest(OperationId("sim-cut"), durability = DurabilityMode.BARRIER_SYNC, events = events, epoch = pin.epoch))
        }

        val report = coordinator.withTree(treeId) { pin ->
            TurnRepair.repairIfNeeded(treeId, session.id, pin, coordinator)
        }
        assertTrue(report.didRepair)
        assertEquals(cutTurn, report.repairedTurnId)
        assertEquals(listOf("c-1"), report.repairedCallIds)
        assertEquals(listOf("apr-1"), report.repairedApprovalIds)

        val projected = directory.project(session.id)
        assertEquals(SessionStatus.IDLE, projected.summary.status)
        assertTrue(projected.pendingRequests.isEmpty())
        assertTrue(projected.openToolCalls.isEmpty())
        assertTrue(projected.modelHistory.any { it.role == "tool" && it.toolCallId == "c-1" && it.content == SessionProjector.TOOL_OUTCOME_UNKNOWN })

        // Reusing callId "c-1" on the next turn must project cleanly without collision.
        val nextTurn = TurnId("t-next")
        coordinator.withTree(treeId) { pin ->
            val nextEvents = listOf(
                SessionEventCodec.encode(stream, KernelEvent.TurnStarted(nextTurn, "sp-2", "Retry AC"), nextTurn, "sp-2", 20L, redactor),
                SessionEventCodec.encode(stream, KernelEvent.ToolStarted(nextTurn, "c-1", "set_ac_temp", ToolSource.BACKEND, "car", """{"temp":21}"""), nextTurn, "sp-2", 21L, redactor),
                SessionEventCodec.encode(stream, KernelEvent.ToolResult(nextTurn, "c-1", "set_ac_temp", """{"ok":true}"""), nextTurn, "sp-2", 22L, redactor),
                SessionEventCodec.encode(stream, KernelEvent.TurnFinished(nextTurn, "sp-2", TurnStatus.COMPLETED, "Done"), nextTurn, "sp-2", 23L, redactor),
            )
            coordinator.commit(treeId, TreeCommitRequest(OperationId("next-turn"), durability = DurabilityMode.BARRIER_SYNC, events = nextEvents, epoch = pin.epoch))
        }
        val afterReuse = directory.project(session.id)
        assertEquals(2, afterReuse.modelHistory.count { it.role == "tool" && it.toolCallId == "c-1" })
        assertEquals("""{"ok":true}""", afterReuse.modelHistory.last { it.role == "tool" && it.toolCallId == "c-1" }.content)
        coordinator.quiesceAll()
    }

    @Test
    fun childTurnRepairAndOutcomeReaderPreserveFinishedAndCrashedChildrenIndependently() = runTest {
        val store = MemorySessionStore()
        val noop = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { emit(ModelEvent.Completed) }
        }
        val runtime = DefaultAgentRuntime(store, RuntimeConfig(modelClient = noop))
        val parent = runtime.createSession(SessionOptions(sessionId = SessionId("s-parent")))
        val treeId = TreeId(parent.id.value)
        val doneChild = runtime.sessionTree.createChild(CreateChildRequest(OperationId("call-1"), parent.id, SessionOptions(title = "weather"))).node
        val cutChild = runtime.sessionTree.createChild(CreateChildRequest(OperationId("call-2"), parent.id, SessionOptions(title = "traffic"))).node

        runtime.coordinator.withTree(treeId) { pin ->
            val doneStream = StreamId.forSession(doneChild.sessionId)
            val cutStream = StreamId.forSession(cutChild.sessionId)
            val childEvents = listOf(
                SessionEventCodec.encode(doneStream, KernelEvent.TurnStarted(TurnId("ct-1"), "csp-1", "weather"), TurnId("ct-1"), "csp-1", 10L, runtime.redactor),
                SessionEventCodec.encode(doneStream, KernelEvent.TurnFinished(TurnId("ct-1"), "csp-1", TurnStatus.COMPLETED, "Sunny 22C"), TurnId("ct-1"), "csp-1", 11L, runtime.redactor),
                SessionEventCodec.encode(cutStream, KernelEvent.TurnStarted(TurnId("ct-2"), "csp-2", "traffic"), TurnId("ct-2"), "csp-2", 12L, runtime.redactor),
            )
            runtime.coordinator.commit(treeId, TreeCommitRequest(OperationId("child-logs"), durability = DurabilityMode.BARRIER_SYNC, events = childEvents, epoch = pin.epoch))
        }

        val doneLookup = assertIs<TurnLookup.Finished>(runtime.turnOutcomes.inspectTurn(doneChild.sessionId, TurnId("ct-1")))
        assertEquals(TurnStatus.COMPLETED, doneLookup.outcome.status)
        assertEquals("Sunny 22C", doneLookup.outcome.finalResponse)

        val cutRepair = runtime.repairSession(cutChild.sessionId)
        assertTrue(cutRepair.didRepair)
        val cutLookup = assertIs<TurnLookup.Finished>(runtime.turnOutcomes.inspectTurn(cutChild.sessionId, TurnId("ct-2")))
        assertEquals(TurnStatus.INTERRUPTED, cutLookup.outcome.status)
        assertEquals(TurnRepair.REASON_PROCESS_ENDED, cutLookup.outcome.error?.code)
        runtime.shutdown()
    }
}
