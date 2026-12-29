@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.ItemStatus
import cc.noharry.agent.NoticeKind
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.runtime.tools.OperationReconciler
import cc.noharry.agent.runtime.tools.ToolDispatchRequest
import cc.noharry.agent.runtime.tools.ToolDispatcher
import cc.noharry.agent.runtime.tools.ToolPreflight
import cc.noharry.agent.session.CompletionCheckContext
import cc.noharry.agent.session.CompletionDecision
import cc.noharry.agent.session.CompletionHook
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionItem
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.RuntimeEffectKind
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import cc.noharry.agent.store.MemorySessionStore
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

class ToolParameterAliasesTest {
    @Test
    fun dispatcherNormalizesDeclaredAliasesAcrossPreflightApprovalAndExecution() = runTest {
        val seenArgs = mutableListOf<Pair<String, String>>()
        val dispatcher = ToolDispatcher(listOf(aliasTestProvider(seenArgs)))
        val sid = SessionId("s-alias")
        val tid = TurnId("t-alias")
        dispatcher.ensureInitialized(sid, tid, "sp-1")

        val aliasedRaw = """{"cmd":"pytest -q","workdir":"src","yield_time_ms":5000}"""
        val askReq = ToolDispatchRequest(sid, tid, "sp-1", "c1", "exec_command", aliasedRaw, ApprovalPolicy.ASK)
        val needsApproval = assertIs<ToolPreflight.NeedsApproval>(dispatcher.preflight(askReq))
        val frozenObj = Json.parseToJsonElement(needsApproval.frozen.canonicalArgumentsJson).jsonObject
        assertEquals("pytest -q", frozenObj["command"]!!.jsonPrimitive.content)
        assertEquals("src", frozenObj["cwd"]!!.jsonPrimitive.content)
        assertEquals(5000, frozenObj["yield_ms"]!!.jsonPrimitive.int)
        assertTrue("cmd" !in frozenObj && "workdir" !in frozenObj && "yield_time_ms" !in frozenObj)

        val reconciler = OperationReconciler()
        val ready = assertIs<ToolPreflight.Ready>(dispatcher.preflight(askReq.copy(approvedSnapshot = needsApproval.frozen)))
        val outcome = dispatcher.execute(ready, askReq, reconciler)
        assertEquals(ItemStatus.COMPLETED, assertIs<cc.noharry.agent.runtime.tools.ToolExecutionOutcome.Completed>(outcome).status)

        val patchReq = ToolDispatchRequest(sid, tid, "sp-1", "c2", "apply_patch", """{"input":"*** Begin Patch"}""", ApprovalPolicy.APPROVE_ALL)
        val patchReady = assertIs<ToolPreflight.Ready>(dispatcher.preflight(patchReq))
        dispatcher.execute(patchReady, patchReq, reconciler)

        assertEquals(2, seenArgs.size)
        val execObj = Json.parseToJsonElement(seenArgs[0].second).jsonObject
        assertEquals("pytest -q", execObj["command"]!!.jsonPrimitive.content)
        assertEquals("src", execObj["cwd"]!!.jsonPrimitive.content)
        assertEquals(5000, execObj["yield_ms"]!!.jsonPrimitive.int)
        val patchObj = Json.parseToJsonElement(seenArgs[1].second).jsonObject
        assertEquals("*** Begin Patch", patchObj["patch"]!!.jsonPrimitive.content)
    }

    private fun aliasTestProvider(seenArgs: MutableList<Pair<String, String>>): ToolProvider = object : ToolProvider {
        override val providerId = "proc"
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override suspend fun listTools() = listOf(
            ToolDescriptor(
                name = "exec_command", description = "Run shell command",
                inputSchemaJson = """{"type":"object","required":["command"],"properties":{"command":{"type":"string"},"cwd":{"type":"string"},"yield_ms":{"type":"integer"}}}""",
                effectKind = RuntimeEffectKind.MUTATING.name,
                parameterAliases = mapOf("cmd" to "command", "workdir" to "cwd", "yield_time_ms" to "yield_ms"),
            ),
            ToolDescriptor(
                name = "apply_patch", description = "Apply patch",
                inputSchemaJson = """{"type":"object","required":["patch"],"properties":{"patch":{"type":"string"}}}""",
                effectKind = RuntimeEffectKind.MUTATING.name,
                parameterAliases = mapOf("input" to "patch"),
            ),
        )
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
            seenArgs += toolName to argumentsJson
            return ToolCallResult(true, """{"ok":true}""")
        }
    }

    @Test
    fun dispatcherRejectsConflictingAliasAndCanonicalParameters() = runTest {
        val provider = object : ToolProvider {
            override val providerId = "proc"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override suspend fun listTools() = listOf(
                ToolDescriptor(
                    name = "exec_command",
                    description = "Run shell command",
                    inputSchemaJson = """{"type":"object"}""",
                    parameterAliases = mapOf("cmd" to "command", "command_line" to "command"),
                ),
            )

            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) =
                ToolCallResult(true, """{"ok":true}""")
        }

        val dispatcher = ToolDispatcher(listOf(provider))
        val sid = SessionId("s-conflict")
        val tid = TurnId("t-conflict")
        dispatcher.ensureInitialized(sid, tid, "sp-1")

        val conflictDirect = assertIs<ToolPreflight.Rejected>(
            dispatcher.preflight(
                ToolDispatchRequest(sid, tid, "sp-1", "c1", "exec_command", """{"cmd":"a","command":"b"}""", ApprovalPolicy.APPROVE_ALL),
            ),
        )
        assertEquals(RuntimeErrorCode.SCHEMA_VALIDATION_FAILED.wireCode, conflictDirect.errorCode)
        assertTrue(conflictDirect.resultJson.contains("conflicting parameters"))

        val conflictAliases = assertIs<ToolPreflight.Rejected>(
            dispatcher.preflight(
                ToolDispatchRequest(sid, tid, "sp-1", "c2", "exec_command", """{"cmd":"a","command_line":"b"}""", ApprovalPolicy.APPROVE_ALL),
            ),
        )
        assertEquals(RuntimeErrorCode.SCHEMA_VALIDATION_FAILED.wireCode, conflictAliases.errorCode)

        val duplicateSameValue = assertIs<ToolPreflight.Ready>(
            dispatcher.preflight(
                ToolDispatchRequest(sid, tid, "sp-1", "c3", "exec_command", """{"cmd":"echo hi","command":"echo hi"}""", ApprovalPolicy.APPROVE_ALL),
            ),
        )
        val normalizedObj = Json.parseToJsonElement(duplicateSameValue.canonicalArgs).jsonObject
        assertEquals("echo hi", normalizedObj["command"]!!.jsonPrimitive.content)
        assertTrue("cmd" !in normalizedObj)
        assertEquals(1, duplicateSameValue.aliasRemappedCount)
    }

    @Test
    fun cooperativeBudgetLowNoticeFiresOnceChronologicallyWithoutRewritingPrefix() = runTest {
        var now = 1_000L
        val hintText = "Reserve active: stop broad exploration and verify."
        val model = ScriptedAliasModel(
            listOf(
                listOf(ModelEvent.ToolCall("c-1", "inspect", "{}"), ModelEvent.Completed),
                listOf(ModelEvent.ToolCall("c-2", "inspect", "{}"), ModelEvent.Completed),
                listOf(ModelEvent.TextDelta("Wrapped up cleanly."), ModelEvent.Completed),
            ),
        )
        val budgetHook = object : CompletionHook {
            override suspend fun check(context: CompletionCheckContext) = CompletionDecision.Allow
            override fun evaluateBudgetHint(remainingBudgetMillis: Long, round: Int): String? =
                if (remainingBudgetMillis <= 65_000L) hintText else null
        }
        val runtime = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = model,
                toolProviders = listOf(clockAdvancingInspectProvider { now += 40_000L }),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
                wallClockTimeoutMillis = 100_000L,
                nowMillis = { now },
                completionHooks = listOf(budgetHook),
            ),
        )
        val session = runtime.createSession()
        val result = session.startTurn(TurnInput.text("Investigate issue")).await()
        assertEquals(TurnStatus.COMPLETED, result.status)
        assertEquals(3, model.seenRequests.size)
        assertTrue(model.seenRequests[0].messages.none { it.content == hintText })
        assertEquals("user", model.seenRequests[1].messages.last().role)
        assertEquals(hintText, model.seenRequests[1].messages.last().content)
        val r1 = model.seenRequests[1].messages
        val r2 = model.seenRequests[2].messages
        assertEquals(r1, r2.take(r1.size))
        assertEquals(1, r2.count { it.content == hintText })
        assertEquals(1, session.snapshot().items.filterIsInstance<SessionItem.Notice>().count { it.kind == NoticeKind.BUDGET_LOW })
        runtime.shutdown()
    }

    private fun clockAdvancingInspectProvider(onCall: () -> Unit): ToolProvider = object : ToolProvider {
        override val providerId = "fs"
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override suspend fun listTools() = listOf(
            ToolDescriptor("inspect", "Inspect", """{"type":"object"}""", effectKind = RuntimeEffectKind.READ_ONLY.name),
        )
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
            onCall()
            return ToolCallResult(true, """{"ok":true}""")
        }
    }

    private class ScriptedAliasModel(private val rounds: List<List<ModelEvent>>) : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        val seenRequests = mutableListOf<ModelRequest>()
        private var index = 0
        override fun complete(request: ModelRequest): Flow<ModelEvent> {
            seenRequests += request
            val events = rounds.getOrElse(index++) { listOf(ModelEvent.TextDelta("done"), ModelEvent.Completed) }
            return flow { events.forEach { emit(it) } }
        }
    }
}
