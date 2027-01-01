@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.swarm

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.kit.board.BoardMemberState
import cc.noharry.agent.kit.board.BoardService
import cc.noharry.agent.kit.execution.ChildExecutionService
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class SwarmCoordinatorWaitTest {
    private fun gatedModel(release: CompletableDeferred<Unit>): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            release.await()
            emit(ModelEvent.TextDelta("done"))
            emit(ModelEvent.Completed)
        }
    }

    @Test
    fun coordinatorSwarmWaitUnblocksImmediatelyWhenWorkerPostsToLead() = runBlocking {
        val store = MemorySessionStore()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val workerRelease = CompletableDeferred<Unit>()
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = gatedModel(workerRelease), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val treeId = TreeId(root.id.value)
            val board = BoardService(store, BoardService.contributionSubmitter { _, c -> rt.contributeExtension(root.id, c) })
            val exec = ChildExecutionService(rt, scope)
            val coord = SwarmCoordinator(rt, exec, board, scope)
            val tools = SwarmToolProvider(rt, coord)
            val added = coord.addMember(treeId, root.id, SwarmMemberSpec("worker-a", AgentPreset.WORKER, "work"))
            assertEquals("Added member must report RUNNING immediately before turn handle attaches", BoardMemberState.RUNNING, added.state)
            assertEquals(1, coord.status(treeId).activeRunningCount)
            val headBefore = board.snapshot(treeId).headSeq

            val waitDeferred = async(Dispatchers.Default) {
                tools.callTool(SwarmToolProvider.TOOL_WAIT_FOR_UPDATES, """{"since_seq":$headBefore,"timeout_seconds":5}""", ToolCallContext(root.id.value, "c-wait", "r-wait"))
            }
            delay(80L)
            assertFalse("Coordinator wait must suspend while worker is running and no message arrived", waitDeferred.isCompleted)

            // Worker posts directed_to="lead" — must normalize to "coordinator" and wake coordinator immediately.
            coord.postMessage(treeId, cc.noharry.agent.session.SessionId(added.sessionId), "worker-a finished!", directedTo = "lead")
            val res = waitDeferred.await()
            assertTrue("Coordinator swarm_wait must succeed: ${res.resultJson}", res.success)
            assertFalse("Coordinator wait must NOT propose turn completion", res.proposeTurnCompletion)
            val obj = Json.parseToJsonElement(res.resultJson).jsonObject
            assertEquals("coordinator", (obj["role"] as JsonPrimitive).contentOrNull)
            assertFalse((obj["timed_out"] as JsonPrimitive).boolean)
            val msgs = obj["messages"] as JsonArray
            assertEquals(1, msgs.size)
            assertEquals("worker-a finished!", (msgs[0].jsonObject["text"] as JsonPrimitive).contentOrNull)
            assertEquals("coordinator", (msgs[0].jsonObject["directed_to"] as JsonPrimitive).contentOrNull)
            workerRelease.complete(Unit)
            coord.shutdown()
        } finally {
            rt.shutdown(); scope.cancel(); store.close()
        }
    }

    @Test
    fun reservedAliasesRejectedPeerCannotCloseAndCursorDoesNotSkipMessages() = runBlocking {
        for (reserved in listOf("all", "coordinator", "lead", "root", "main", "parent")) {
            assertTrue(runCatching { SwarmMemberSpec(reserved, AgentPreset.WORKER, "brief") }.isFailure)
        }
        assertFalse(SwarmToolProvider.TOOL_SWARM_CLOSE in SwarmToolProvider.INTERNAL_COORDINATION_TOOLS)

        val store = MemorySessionStore()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val release = CompletableDeferred<Unit>()
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = gatedModel(release), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val treeId = TreeId(root.id.value)
            val board = BoardService(store, BoardService.contributionSubmitter { _, c -> rt.contributeExtension(root.id, c) })
            val exec = ChildExecutionService(rt, scope)
            val coord = SwarmCoordinator(rt, exec, board, scope)
            val tools = SwarmToolProvider(rt, coord)
            val w1 = coord.addMember(treeId, root.id, SwarmMemberSpec("worker-1", AgentPreset.WORKER, "work 1"))
            val w2 = coord.addMember(treeId, root.id, SwarmMemberSpec("worker-2", AgentPreset.WORKER, "work 2"))
            val peerClose = tools.callTool(SwarmToolProvider.TOOL_SWARM_CLOSE, """{"name":"worker-2"}""", ToolCallContext(w1.sessionId, "c-x", "r-x"))
            assertFalse(peerClose.success)
            assertTrue("UNAUTHORIZED_CLOSE" in peerClose.resultJson)

            val startSeq = board.snapshot(treeId).headSeq
            repeat(55) { idx ->
                coord.postMessage(treeId, cc.noharry.agent.session.SessionId(w1.sessionId), "msg-$idx", directedTo = "coordinator")
            }
            val firstPage = awaitCoordinatorSwarmUpdate(coord, treeId, sinceSeq = startSeq, timeoutMillis = 2_000L)
            assertEquals(50, firstPage.messages.size)
            assertEquals(firstPage.messages.last().seq, firstPage.headSeq)
            val secondPage = awaitCoordinatorSwarmUpdate(coord, treeId, sinceSeq = firstPage.headSeq, timeoutMillis = 2_000L)
            assertEquals(5, secondPage.messages.size)
            release.complete(Unit)
            coord.shutdown()
        } finally {
            rt.shutdown(); scope.cancel(); store.close()
        }
    }
}
