@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.InputPart
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.session.CompactionResult
import cc.noharry.agent.session.CompactionStrategy
import cc.noharry.agent.session.CompletionDecision
import cc.noharry.agent.session.CompletionHook
import cc.noharry.agent.session.ContextContribution
import cc.noharry.agent.session.ContextContributor
import cc.noharry.agent.session.SessionItem
import cc.noharry.agent.spi.CompletionImpact
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.RuntimeCommitStatus
import cc.noharry.agent.spi.RuntimeEffectKind
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelMessage
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.runtime.tools.REQUIRED_ACTION_UNRESOLVED_CODE
import cc.noharry.agent.runtime.turn.PromptAssembler
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class CompletionHookPrecedenceTest {
    @Test
    fun completionHookAllowCannotOverrideUnresolvedRequiredMutation() = runTest {
        val provider = object : ToolProvider {
            override val providerId = "jobs"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override suspend fun listTools() = listOf(
                ToolDescriptor("submit_job", "Submit", """{"type":"object"}""", effectKind = RuntimeEffectKind.MUTATING.name, completionImpact = CompletionImpact.REQUIRED_ON_CALL.name),
            )
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) =
                ToolCallResult(true, """{"accepted":true}""", commitStatus = RuntimeCommitStatus.UNKNOWN)
        }
        val model = ScriptedModel(
            listOf(
                listOf(ModelEvent.ToolCall("c-1", "submit_job", "{}"), ModelEvent.Completed),
                listOf(ModelEvent.TextDelta("All done."), ModelEvent.Completed),
            ),
        )
        var hookSawUnresolved = false
        val runtime = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = model,
                toolProviders = listOf(provider),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
                completionHooks = listOf(CompletionHook { ctx ->
                    hookSawUnresolved = ctx.hasUnresolvedObligations
                    CompletionDecision.Allow
                }),
            ),
        )
        val session = runtime.createSession()
        val result = session.startTurn(TurnInput.text("Submit job")).await()
        assertTrue(hookSawUnresolved)
        assertEquals(TurnStatus.FAILED, result.status)
        assertEquals(REQUIRED_ACTION_UNRESOLVED_CODE, result.error?.code)
        assertEquals(1, result.completion?.requiredUnresolved)
        runtime.shutdown()
    }

    @Test
    fun completionHookChallengeTriggersFollowUpAndContextContributorSnapshotsOnce() = runTest {
        val model = ScriptedModel(
            listOf(
                listOf(ModelEvent.TextDelta("Draft answer"), ModelEvent.Completed),
                listOf(ModelEvent.TextDelta("Verified final answer"), ModelEvent.Completed),
            ),
        )
        var contributorCalls = 0
        var hookCalls = 0
        val runtime = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = model,
                contextContributors = listOf(ContextContributor {
                    contributorCalls++
                    ContextContribution("car-state", systemBlocks = listOf("Cabin temp: 24C (snap #$contributorCalls)"))
                }),
                completionHooks = listOf(CompletionHook { ctx ->
                    hookCalls++
                    if (hookCalls == 1) CompletionDecision.Challenge("Double-check units", "Confirm temperature in Celsius.")
                    else CompletionDecision.Allow
                }),
            ),
        )
        val session = runtime.createSession()
        val result = session.startTurn(TurnInput.text("What is the temperature?")).await()
        assertEquals(TurnStatus.COMPLETED, result.status)
        assertEquals("Verified final answer", result.finalResponse)
        assertEquals(1, contributorCalls)
        assertEquals(2, model.seenRequests.size)
        assertEquals(model.seenRequests[0].messages.first(), model.seenRequests[1].messages.first())
        assertTrue(model.seenRequests[1].messages.last().content.contains("Confirm temperature in Celsius."))
        runtime.shutdown()
    }

    @Test
    fun compactionFallbackRejectsBrokenToolPairsSafely() = runTest {
        val brokenStrategy = CompactionStrategy {
            CompactionResult(listOf(ModelMessage(role = "tool", content = "orphan", toolCallId = "c-1", toolName = "x")), 1)
        }
        val assembler = PromptAssembler(compactionStrategy = brokenStrategy, maxHistoryChars = 40)
        val history = listOf(
            ModelMessage(role = "user", content = "Initial objective"),
            ModelMessage(role = "assistant", content = "", toolCallId = "c-1", toolName = "t1", toolArgumentsJson = """{"k":"${"a".repeat(50)}"}"""),
            ModelMessage(role = "tool", content = "result-1", toolCallId = "c-1", toolName = "t1"),
            ModelMessage(role = "assistant", content = "Final text"),
        )
        val compacted = assembler.compactIfNeeded(cc.noharry.agent.session.SessionId("s-1"), cc.noharry.agent.session.TurnId("t-1"), history)
        assertTrue(PromptAssembler.hasBalancedToolPairs(compacted))
        assertEquals("Initial objective", compacted.first().content)
    }

    @Test
    fun challengeHintNotReinjectedAfterToolCallsAndPreservesRoleAlternation() = runTest {
        val hint = "Run a targeted verification check before finishing."
        val tools = verifyToolProvider()
        val model = ScriptedModel(
            listOf(
                listOf(ModelEvent.ToolCall("c-del", "delete_file", """{"path":"index.html"}"""), ModelEvent.Completed),
                listOf(ModelEvent.TextDelta("Deleted index.html."), ModelEvent.Completed),
                listOf(ModelEvent.ToolCall("c-ver", "verify_file", """{"path":"index.html"}"""), ModelEvent.Completed),
                listOf(ModelEvent.TextDelta("Verified index.html is gone."), ModelEvent.Completed),
                listOf(ModelEvent.TextDelta("Follow-up turn reply."), ModelEvent.Completed),
            ),
        )
        var hookCalls = 0
        val runtime = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = model,
                toolProviders = listOf(tools),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
                completionHooks = listOf(CompletionHook {
                    if (++hookCalls == 1) CompletionDecision.Challenge("unverified_mutation", hint)
                    else CompletionDecision.Allow
                }),
            ),
        )
        val session = runtime.createSession()
        val res1 = session.startTurn(TurnInput.text("Remove index.html")).await()
        assertEquals(TurnStatus.COMPLETED, res1.status)
        assertEquals("Verified index.html is gone.", res1.finalResponse)
        assertEquals(4, model.seenRequests.size)

        val round3 = model.seenRequests[2].messages
        val round4 = model.seenRequests[3].messages
        assertEquals("user", round3.last().role)
        assertEquals(hint, round3.last().content)
        assertEquals("tool", round4.last().role)
        assertEquals("verify_file", round4.last().toolName)
        assertEquals(1, round4.count { it.content == hint })
        assertEquals(round3, round4.take(round3.size), "Challenge hint stays chronological to preserve cache prefix")
        assertNoConsecutiveNonToolAssistants(round4)
        val userTexts = session.snapshot().items.filterIsInstance<SessionItem.UserMessage>()
            .flatMap { it.input.filterIsInstance<InputPart.Text>() }.map { it.text }
        assertTrue(userTexts.none { hint in it })
        assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("Anything else?")).await().status)
        assertNoConsecutiveNonToolAssistants(model.seenRequests[4].messages)
        runtime.shutdown()
    }

    @Test
    fun multipleChallengesInOneTurnNeverLeaveStaleHintsAtTail() = runTest {
        val hint1 = "First check required."
        val hint2 = "Second check required."
        val model = ScriptedModel(
            listOf(
                listOf(ModelEvent.TextDelta("Draft 1"), ModelEvent.Completed),
                listOf(ModelEvent.ToolCall("c-1", "verify_file", """{"step":1}"""), ModelEvent.Completed),
                listOf(ModelEvent.TextDelta("Draft 2"), ModelEvent.Completed),
                listOf(ModelEvent.ToolCall("c-2", "verify_file", """{"step":2}"""), ModelEvent.Completed),
                listOf(ModelEvent.TextDelta("Final verified."), ModelEvent.Completed),
            ),
        )
        var hookCalls = 0
        val runtime = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = model,
                toolProviders = listOf(verifyToolProvider()),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
                completionHooks = listOf(CompletionHook {
                    when (++hookCalls) {
                        1 -> CompletionDecision.Challenge("check_1", hint1)
                        2 -> CompletionDecision.Challenge("check_2", hint2)
                        else -> CompletionDecision.Allow
                    }
                }),
            ),
        )
        val res = runtime.createSession().startTurn(TurnInput.text("Check twice")).await()
        assertEquals(TurnStatus.COMPLETED, res.status)
        assertEquals("Final verified.", res.finalResponse)
        assertEquals(5, model.seenRequests.size)
        assertEquals(hint1, model.seenRequests[1].messages.last().content)
        assertEquals("tool", model.seenRequests[2].messages.last().role)
        assertEquals(hint2, model.seenRequests[3].messages.last().content)
        val round5 = model.seenRequests[4].messages
        assertEquals("tool", round5.last().role)
        assertEquals(1, round5.count { it.content == hint1 })
        assertEquals(1, round5.count { it.content == hint2 })
        assertNoConsecutiveNonToolAssistants(round5)
        runtime.shutdown()
    }

    private fun assertNoConsecutiveNonToolAssistants(messages: List<ModelMessage>) {
        for (i in 1 until messages.size) {
            val prev = messages[i - 1]
            val cur = messages[i]
            val adjacentAssistants = prev.role == "assistant" && cur.role == "assistant" &&
                (prev.toolCallId == null || cur.toolCallId == null)
            assertTrue(!adjacentAssistants, "Unexpected consecutive assistant messages at $i: $messages")
        }
    }

    private fun verifyToolProvider(): ToolProvider = object : ToolProvider {
        override val providerId = "fs"
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override suspend fun listTools() = listOf(
            ToolDescriptor("delete_file", "Delete", """{"type":"object"}""", effectKind = RuntimeEffectKind.MUTATING.name),
            ToolDescriptor("verify_file", "Verify", """{"type":"object"}""", effectKind = RuntimeEffectKind.READ_ONLY.name),
        )
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) =
            ToolCallResult(true, """{"ok":true,"tool":"$toolName"}""")
    }

    private class ScriptedModel(private val rounds: List<List<ModelEvent>>) : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        val seenRequests = mutableListOf<ModelRequest>()
        private var index = 0
        override fun complete(request: ModelRequest): Flow<ModelEvent> {
            seenRequests += request
            val events = rounds.getOrElse(index++) { listOf(ModelEvent.TextDelta("fallback"), ModelEvent.Completed) }
            return flow { events.forEach { emit(it) } }
        }
    }
}
