@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.ItemStatus
import cc.noharry.agent.kit.coding.CodingVerificationHook
import cc.noharry.agent.kit.execution.ChildExecutionBindingFactory
import cc.noharry.agent.kit.execution.ChildExecutionService
import cc.noharry.agent.kit.execution.ExecutionConfig
import cc.noharry.agent.kit.subagent.SubagentToolProvider
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.CompletionCheckContext
import cc.noharry.agent.session.CompletionDecision
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.ToolOutcomeEvent
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolInitializeContext
import cc.noharry.agent.spi.ToolProviderStatus
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.MemorySessionStore
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive

class Wave6AKitTest {
    @Test
    fun codingVerificationHookParsesBothSnakeCaseAndCamelCaseShellOutcomes() = runTest {
        val hook = CodingVerificationHook.forTurn()
        val sid = SessionId("s-coding")
        val tid = TurnId("t-1")
        // Background process started
        hook.onToolOutcome(
            ToolOutcomeEvent(
                sessionId = sid, turnId = tid, round = 1, callId = "c1", toolName = "exec_command",
                providerId = "process", operationId = "op1",
                argumentsJson = """{"command":"python server.py"}""",
                outputJson = """{"status":"running","session_id":"p1"}""",
                status = ItemStatus.COMPLETED,
            ),
        )
        // Kill process returns snake_case termination_verified=true
        hook.onToolOutcome(
            ToolOutcomeEvent(
                sessionId = sid, turnId = tid, round = 2, callId = "c2", toolName = "kill_process",
                providerId = "process", operationId = "op2",
                argumentsJson = """{"session_id":"p1"}""",
                outputJson = """{"session_id":"p1","termination_verified":true}""",
                status = ItemStatus.COMPLETED,
            ),
        )
        assertTrue(hook.evidenceSnapshot().runningProcesses.isEmpty(), "snake_case termination_verified must clear running process")

        // Shell command mutates files and reports snake_case mutated_files
        hook.onToolOutcome(
            ToolOutcomeEvent(
                sessionId = sid, turnId = tid, round = 3, callId = "c3", toolName = "exec_command",
                providerId = "process", operationId = "op3",
                argumentsJson = """{"command":"sed -i 's/a/b/' foo.py"}""",
                outputJson = """{"ok":true,"exit_code":0,"mutated_files":["foo.py"]}""",
                status = ItemStatus.COMPLETED,
            ),
        )
        val challenge = hook.check(CompletionCheckContext(sid, tid, round = 4, proposedResponse = "done", toolCallCount = 3, hasUnresolvedObligations = false))
        assertIs<CompletionDecision.Challenge>(challenge, "snake_case mutated_files must trigger verification challenge")
    }

    @Test
    fun codingVerificationHookRecordsDelayedPollProcessAndWriteStdinMutations() = runTest {
        val sid = SessionId("s-async")
        val tid = TurnId("t-async")
        val hook = CodingVerificationHook.forTurn()
        hook.onToolOutcome(
            ToolOutcomeEvent(
                sessionId = sid, turnId = tid, round = 1, callId = "e1", toolName = "exec_command",
                providerId = "process", operationId = "op-e1",
                argumentsJson = """{"command":"sh -c 'sleep 1; echo hi > async.txt'"}""",
                outputJson = """{"status":"running","session_id":"p-async"}""",
                status = ItemStatus.COMPLETED,
            ),
        )
        hook.onToolOutcome(
            ToolOutcomeEvent(
                sessionId = sid, turnId = tid, round = 2, callId = "p1", toolName = "poll_process",
                providerId = "process", operationId = "op-p1",
                argumentsJson = """{"session_id":"p-async"}""",
                outputJson = """{"session_id":"p-async","status":"exited","exit_code":0,"termination_verified":true,"mutated_files":["async.txt"]}""",
                status = ItemStatus.COMPLETED,
            ),
        )
        val snap1 = hook.evidenceSnapshot()
        assertTrue(snap1.runningProcesses.isEmpty())
        assertTrue(snap1.needsVerification && snap1.verifiedMutations.any { it.path == "async.txt" }, "Delayed poll_process mutation must be recorded")
        val challenge1 = hook.check(CompletionCheckContext(sid, tid, round = 3, proposedResponse = "done", toolCallCount = 2, hasUnresolvedObligations = false))
        assertIs<CompletionDecision.Challenge>(challenge1, "Delayed poll_process edit must trigger verification challenge")

        val hook2 = CodingVerificationHook.forTurn()
        hook2.onToolOutcome(
            ToolOutcomeEvent(
                sessionId = sid, turnId = tid, round = 1, callId = "w1", toolName = "write_stdin",
                providerId = "process", operationId = "op-w1",
                argumentsJson = """{"session_id":"p-stdin","input":"echo x > stdin.txt\n"}""",
                outputJson = """{"session_id":"p-stdin","status":"exited","exit_code":0,"mutatedPaths":["stdin.txt"]}""",
                status = ItemStatus.COMPLETED,
            ),
        )
        val snap2 = hook2.evidenceSnapshot()
        assertTrue(snap2.needsVerification && snap2.verifiedMutations.any { it.path == "stdin.txt" }, "write_stdin mutation must be recorded")
        val challenge2 = hook2.check(CompletionCheckContext(sid, tid, round = 2, proposedResponse = "done", toolCallCount = 1, hasUnresolvedObligations = false))
        assertIs<CompletionDecision.Challenge>(challenge2, "write_stdin mutation must trigger verification challenge")
    }

    @Test
    fun subagentToolProviderSpawnsAndAwaitsViaChildExecutionService() = runTest {
        val childStarted = CompletableDeferred<Unit>()
        val releaseChild = CompletableDeferred<Unit>()
        val runtime = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(modelClient = gatedSubagentModel(childStarted, releaseChild), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL, dispatcher = Dispatchers.Default),
        )
        val exec = ChildExecutionService(runtime, backgroundScope, ExecutionConfig(maxDepth = 1))
        val boundTuples = mutableListOf<List<String>>()
        val provider = SubagentToolProvider(
            runtime, exec,
            bindingFactory = ChildExecutionBindingFactory { req ->
                boundTuples += listOf(req.assignment.parentSessionId, req.parentTurnId?.value.orEmpty(), req.assignment.childSessionId); null
            },
        )
        val parent = runtime.createSession(SessionOptions(sessionId = SessionId("s-parent")))
        assertEquals(ToolProviderStatus.CONNECTED, provider.initialize(ToolInitializeContext("s1", "r1", "req1")).status)
        assertEquals(listOf("spawn_subagent", "await_subagent", "steer_subagent", "close_subagent", "list_subagents"), provider.listTools().map { it.name })
        val ctx = ToolCallContext(parent.id.value, "r1", "t-parent-9", operationId = "op-spawn", origin = null, turnId = TurnId("t-parent-9"))
        val spawned = provider.callTool("spawn_subagent", """{"prompt":"check tests","label":"qa","preset":"verifier"}""", ctx)
        assertTrue(spawned.success, spawned.resultJson)
        val spawnObj = Json.parseToJsonElement(spawned.resultJson).jsonObject
        val childId = spawnObj["child_session_id"]!!.jsonPrimitive.content
        assertTrue(childId.isNotBlank() && childId != parent.id.value)
        assertEquals("VERIFIER", spawnObj["preset"]?.jsonPrimitive?.content)
        childStarted.await()
        assertEquals(listOf(listOf("s-parent", "t-parent-9", childId)), boundTuples)
        assertTrue(provider.callTool("steer_subagent", """{"child_session_id":"$childId","message":"focus"}""", ctx).success)
        releaseChild.complete(Unit)

        val awaited = provider.callTool("await_subagent", """{"child_session_id":"$childId"}""", ctx)
        assertTrue(awaited.success && Json.parseToJsonElement(awaited.resultJson).jsonObject["output"]?.jsonPrimitive?.content.orEmpty().isNotBlank())
        assertTrue(provider.callTool("list_subagents", "{}", ctx).resultJson.contains(childId))
        assertTrue(provider.callTool("close_subagent", """{"child_session_id":"$childId","reason":"done"}""", ctx).success)
        val deepCtx = ToolCallContext(childId, "r2", "t-2", operationId = "op-deep", origin = null, turnId = TurnId("t-2"))
        val blocked = provider.callTool("spawn_subagent", """{"prompt":"nested"}""", deepCtx)
        assertTrue(!blocked.success && blocked.resultJson.contains("MAX_SUBAGENT_DEPTH_EXCEEDED"), blocked.resultJson)
        exec.shutdown(); runtime.shutdown()
    }

    private fun gatedSubagentModel(started: CompletableDeferred<Unit>, release: CompletableDeferred<Unit>): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val content = request.messages.lastOrNull()?.content.orEmpty()
            if (content == "check tests") { started.complete(Unit); release.await(); emit(ModelEvent.TextDelta("worker-output")) }
            else emit(ModelEvent.TextDelta("steered:$content"))
            emit(ModelEvent.Completed)
        }
    }
}
