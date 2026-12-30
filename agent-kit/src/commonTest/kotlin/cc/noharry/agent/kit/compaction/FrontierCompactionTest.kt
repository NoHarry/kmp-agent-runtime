@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.compaction

import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.Usage
import cc.noharry.agent.kit.coding.ExecutionEvidenceLedger
import cc.noharry.agent.kit.trajectory.MetricsExportV1
import cc.noharry.agent.kit.trajectory.TrajectoryProjector
import cc.noharry.agent.models.ModelContextWindowCatalog
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.CompactionRequest
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelClientException
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelMessage
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class FrontierCompactionTest {
    @Test
    fun llmSummarizerMergesPriorCheckpointPreservesEvidenceAndBoundsOversizedTail() = runTest {
        val seenRequests = mutableListOf<ModelRequest>()
        val fakeSummarizerClient = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                seenRequests += request
                emit(
                    ModelEvent.TextDelta(
                        """
                        ### User Goal & Hard Constraints
                        - Budget cap: 420 USD; forbidden vendor: ZetaCorp.
                        ### Current Active State & Fact Updates
                        - Active window: Friday 06:15 UTC (Thursday 04:30 UTC cancelled).
                        """.trimIndent(),
                    ),
                )
                emit(ModelEvent.UsageDelta(inputTokens = 650, outputTokens = 85))
                emit(ModelEvent.Completed)
            }
        }
        val ledger = ExecutionEvidenceLedger().apply {
            recordMutationAttempt(1, "m1", "src/Cache.kt", "edit_file", succeeded = true)
        }
        val strategy = TieredCompactionStrategy(
            config = TieredCompactionConfig(retainedTailGroups = 2, maxSummaryUtf8Bytes = 2_000),
            evidenceProvider = { ledger.snapshot() },
        ).withModelClient(fakeSummarizerClient)

        val messages = listOf(
            ModelMessage("user", "Rule: 420 USD, no ZetaCorp"),
            ModelMessage("user", "## Context Compaction Summary (V2)\n### Current Active State\n- Active window: Thursday 04:30 UTC"),
            ModelMessage("user", "Update: cancel Thursday 04:30 UTC, move to Friday 06:15 UTC"),
            ModelMessage("assistant", "Confirmed Friday 06:15 UTC"),
            // Giant tail message exceeding entire budget must NOT evict summary!
            ModelMessage("user", "P".repeat(2_000) + " TAIL_NEEDLE_99"),
        )
        val result = strategy.compact(CompactionRequest(SessionId("s1"), TurnId("t2"), messages, targetMaxChars = 1_600))
        assertEquals(TieredCompactionStrategy.MODE_LLM_SUMMARY, result.mode)
        assertEquals(1, seenRequests.size)
        assertTrue(seenRequests.first().messages.last().content.contains("PRIOR COMPACTION CHECKPOINT"))
        val summary = assertNotNull(result.summaryText)
        assertTrue("Friday 06:15 UTC" in summary)
        assertTrue("src/Cache.kt" in summary, "Authoritative evidence must be appended outside LLM prose")
        assertEquals(650, result.summarizerUsage?.inputTokens)
        assertEquals(85, result.summarizerUsage?.outputTokens)
        assertTrue(result.messages.any { CompactionSupport.isCompactionSummaryMessage(it) })
        assertTrue(result.messages.last().content.contains("TAIL_NEEDLE_99"), "Head+tail clipping must preserve tail needle")
        assertTrue(CompactionSupport.estimateTotalChars(result.messages, 1_200) <= 1_600)
    }

    @Test
    fun llmCircuitBreakerOpensAfterConsecutiveFailuresAndFallsBackCleanly() = runTest {
        var calls = 0
        val brokenClient = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                calls += 1
                error("upstream down")
            }
        }
        val strategy = TieredCompactionStrategy(
            config = TieredCompactionConfig(maxConsecutiveLlmFailures = 2, retainedTailGroups = 1),
        ).withModelClient(brokenClient)
        val messages = listOf(
            ModelMessage("user", "Obj"),
            ModelMessage("assistant", "A".repeat(800) + " IMPORTANT_END_MARKER"),
            ModelMessage("user", "B".repeat(800)),
        )
        val req = CompactionRequest(SessionId("s1"), TurnId("t1"), messages, targetMaxChars = 600)
        repeat(4) {
            val out = strategy.compact(req)
            assertEquals(TieredCompactionStrategy.MODE_STRUCTURED_SUMMARY, out.mode)
            assertTrue(out.summaryText?.contains("IMPORTANT_END_MARKER") == true)
        }
        assertEquals(2, calls, "Circuit breaker must stop calling failing LLM after maxConsecutiveLlmFailures=2")
    }

    @Test
    fun layer1HeadTailPruningKeepsExitCodeAndMetricsExportsCompactionSummary() = runTest {
        val store = MemorySessionStore()
        var turnNum = 0
        val mainClient = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                turnNum += 1
                if (request.messages.firstOrNull()?.content?.contains("lossless context compaction engine") == true) {
                    emit(ModelEvent.TextDelta("### User Goal & Hard Constraints\n- Preserve token ALPHA_42."))
                    emit(ModelEvent.UsageDelta(inputTokens = 300, outputTokens = 40))
                    emit(ModelEvent.Completed)
                } else {
                    emit(ModelEvent.TextDelta("ack $turnNum"))
                    emit(ModelEvent.UsageDelta(inputTokens = 400, outputTokens = 20, cacheReadTokens = if (turnNum >= 3) 360 else 0))
                    emit(ModelEvent.Completed)
                }
            }
        }
        val strategy = TieredCompactionStrategy(
            config = TieredCompactionConfig(retainedTailGroups = 1),
        ).withModelClient(mainClient)
        val rt = DefaultAgentRuntime(
            store = store,
            config = RuntimeConfig(modelClient = mainClient, compactionStrategy = strategy, maxHistoryChars = 600),
        )
        val session = rt.createSession()
        assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("Remember ALPHA_42")).await().status)
        assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("F".repeat(900))).await().status)
        assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("Check post-compaction cache")).await().status)
        rt.shutdown()

        val exported = MetricsExportV1.exportSessionJson(store, TreeId(session.id.value), session.id)
        val root = Json.parseToJsonElement(exported).jsonObject
        val comp = root["compaction"]!!.jsonObject
        assertEquals(1, comp["checkpointCount"]!!.jsonPrimitive.int)
        assertEquals(1, comp["modes"]!!.jsonObject["LLM_SUMMARY"]!!.jsonPrimitive.int)
        assertEquals(300, comp["summarizerInputTokens"]!!.jsonPrimitive.int)
        assertEquals(40, comp["summarizerOutputTokens"]!!.jsonPrimitive.int)
        assertEquals(1, comp["postCompactionRounds"]!!.jsonPrimitive.int)
        assertEquals("0.9", comp["postCompactionCacheHitRate"]!!.jsonPrimitive.content)

        // Pure-KMP catalog sanity checks
        assertEquals(1_048_576L, ModelContextWindowCatalog.resolve("deepseek", "deepseek-flash"))
        assertEquals(131_072L, ModelContextWindowCatalog.resolve("ollama-anthropic", "deepseek-v4.1-flash:1214"))
        assertEquals(1_000_000L, ModelContextWindowCatalog.resolve("anthropic", "claude-sonnet-5-5"))
        assertTrue(ModelContextWindowCatalog.recommendedHistoryChars(131_072L) > 300_000)
        assertNotNull(TrajectoryProjector().projectSession(store, TreeId(session.id.value), session.id).compaction)
    }

    @Test
    fun secondCheckpointDoesNotHijackFillerAsObjectiveAndDistillsClippedTail() = runTest {
        var capturedPrompt = ""
        val summarizerClient = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                capturedPrompt = request.messages.last().content
                emit(ModelEvent.TextDelta("### Exact Identifiers, Numbers & Facts\n- ERR_POOL_EXHAUSTED_7741\n- MIG-8842"))
                emit(ModelEvent.Completed)
            }
        }
        val strategy = TieredCompactionStrategy(
            config = TieredCompactionConfig(retainedTailGroups = 1),
        ).withModelClient(summarizerClient)
        val fillerWithMiddleNeedle = "Acknowledge batch c3-b1 briefly (reply 'ACK c3-b1' only):\n" +
            "pad ".repeat(300) + "NEEDLE=ERR_POOL_EXHAUSTED_7741 TICKET=MIG-8842 " + "pad ".repeat(300)
        val result = strategy.compact(
            CompactionRequest(
                sessionId = SessionId("s-needle"),
                turnId = TurnId("t-3"),
                messages = listOf(
                    ModelMessage(role = "user", content = "## Context Compaction Summary\n### User Goal\nTrack incident IDs."),
                    ModelMessage(role = "user", content = "Acknowledge batch c3-b0 (reply 'ACK c3-b0' only)"),
                    ModelMessage(role = "assistant", content = "ACK c3-b0"),
                    ModelMessage(role = "user", content = fillerWithMiddleNeedle),
                ),
                targetMaxChars = 2_000,
            ),
        )
        assertEquals(TieredCompactionStrategy.MODE_LLM_SUMMARY, result.mode)
        assertTrue(capturedPrompt.contains("ERR_POOL_EXHAUSTED_7741"), "Clipped tail middle needle must reach LLM summarizer")
        assertFalse(capturedPrompt.contains("=== ORIGINAL USER OBJECTIVE ==="), "Post-checkpoint filler must not become objective")
        assertTrue(result.messages.first().content.startsWith("## Context Compaction Summary"))
    }

    @Test
    fun layer1MicroPrunePreservesReadFileWhenNoisyToolsSuffice() = runTest {
        val strategy = TieredCompactionStrategy(
            config = TieredCompactionConfig(microPruneOutputChars = 400, retainedTailGroups = 1),
        )
        val readBody = "class CriticalCache { fun preserveMe() = 42 }\n" + "x".repeat(600)
        val execNoise = "CC obj.o\n".repeat(400)
        val l1Result = strategy.compact(
            CompactionRequest(
                sessionId = SessionId("s-l1"),
                turnId = TurnId("t-2"),
                messages = listOf(
                    ModelMessage(role = "user", content = "Fix CriticalCache"),
                    ModelMessage(role = "assistant", content = "", toolCallId = "c1", toolName = "read_file", toolArgumentsJson = "{}"),
                    ModelMessage(role = "tool", content = readBody, toolCallId = "c1", toolName = "read_file"),
                    ModelMessage(role = "assistant", content = "", toolCallId = "c2", toolName = "exec_command", toolArgumentsJson = "{}"),
                    ModelMessage(role = "tool", content = execNoise, toolCallId = "c2", toolName = "exec_command"),
                    ModelMessage(role = "user", content = "Continue"),
                ),
                targetMaxChars = 2_000,
            ),
        )
        assertEquals(TieredCompactionStrategy.MODE_MICRO_PRUNE, l1Result.mode)
        assertTrue(l1Result.messages.any { it.toolName == "read_file" && it.content == readBody })
        assertTrue(l1Result.messages.any { it.toolName == "exec_command" && it.content.contains("tool output pruned") })
    }

    @Test
    fun llmSummarizerDisablesThinkingAndCapsOutputTokens() = runTest {
        var capturedRequest: ModelRequest? = null
        val summarizerClient = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                capturedRequest = request
                emit(ModelEvent.TextDelta("### Exact Identifiers, Numbers & Facts\n- KEEP_ID_99"))
                emit(ModelEvent.Completed)
            }
        }
        val strategy = TieredCompactionStrategy(
            config = TieredCompactionConfig(retainedTailGroups = 1),
        ).withModelClient(summarizerClient)
        val l2Result = strategy.compact(
            CompactionRequest(
                sessionId = SessionId("s-l2"),
                turnId = TurnId("t-3"),
                messages = listOf(
                    ModelMessage(role = "user", content = "Track KEEP_ID_99"),
                    ModelMessage(role = "assistant", content = "noted"),
                    ModelMessage(role = "user", content = "pad ".repeat(800)),
                ),
                targetMaxChars = 1_200,
            ),
        )
        assertEquals(TieredCompactionStrategy.MODE_LLM_SUMMARY, l2Result.mode)
        assertEquals("none", capturedRequest?.reasoningEffort)
        assertTrue((capturedRequest?.maxOutputTokens ?: 0) in 4_096..16_384)
    }

    @Test
    fun layer1MicroPruneSkipsLowRoiReductionAndGoesDirectlyToLayer2LlmSummary() = runTest {
        var summarizerCalls = 0
        val summarizerClient = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                summarizerCalls += 1
                emit(ModelEvent.TextDelta("### Summary\n- Consolidated long reasoning trace."))
                emit(ModelEvent.Completed)
            }
        }
        val strategy = TieredCompactionStrategy(
            config = TieredCompactionConfig(
                microPruneOutputChars = 400,
                retainedTailGroups = 1,
                layer1TargetRatio = 0.90,
                microPruneMinReductionRatio = 0.35,
            ),
        ).withModelClient(summarizerClient)
        // Assistant text/reasoning dominates (8,000 chars); pruning one 2,000-char tool output saves only ~15% (<35% gate),
        // even though it crosses layer1TargetRatio=0.90. Must skip cache-busting MICRO_PRUNE and go straight to LLM_SUMMARY.
        val messages = listOf(
            ModelMessage("user", "Debug distributed shard corruption"),
            ModelMessage("assistant", "", toolCallId = "c1", toolName = "exec_command", toolArgumentsJson = "{}"),
            ModelMessage("tool", "x".repeat(2_000), toolCallId = "c1", toolName = "exec_command"),
            ModelMessage("assistant", "reasoning ".repeat(800)),
            ModelMessage("user", "Latest step"),
        )
        val result = strategy.compact(CompactionRequest(SessionId("s-roi"), TurnId("t-1"), messages, targetMaxChars = 9_600))
        assertEquals(TieredCompactionStrategy.MODE_LLM_SUMMARY, result.mode)
        assertEquals(1, summarizerCalls)
    }

    @Test
    fun layer2StripsOversizedTailReasoningPreventingSummaryStarvationAndDoubleCompaction() = runTest {
        val richSummary = "### Exact Identifiers, Numbers & Facts\n" +
            "- File `/app/re.json`: <100,000 pairs, <10 MB. Verified chess engine API.\n" +
            "- Confirmed root cause: castling FEN regex needed rank-8 guard.\n" +
            "### Technical Progress, Ruled-Out Hypotheses & Evidence\n" +
            "- Ruled out naive single-pass expansion; staged pawn/knight generator works."
        val summarizerClient = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                emit(ModelEvent.TextDelta(richSummary))
                emit(ModelEvent.UsageDelta(inputTokens = 1_200, outputTokens = 140))
                emit(ModelEvent.Completed)
            }
        }
        val strategy = TieredCompactionStrategy(
            config = TieredCompactionConfig(retainedTailGroups = 2, maxSummaryUtf8Bytes = 16_384),
        ).withModelClient(summarizerClient)
        val messages = listOf(
            ModelMessage("user", "Build /app/re.json for chess legal moves."),
            ModelMessage("assistant", "", toolCallId = "c1", toolName = "read_file", toolArgumentsJson = """{"path":"check.py"}"""),
            ModelMessage("tool", "def all_legal_next_positions(fen): pass\n" + "x".repeat(4_000), toolCallId = "c1", toolName = "read_file"),
            ModelMessage(
                role = "assistant",
                content = "",
                toolCallId = "c2",
                toolName = "exec_command",
                toolArgumentsJson = """{"command":"python3 check.py"}""",
                reasoningContent = "R".repeat(180_000),
                thinkingSignature = "sig-huge-1",
            ),
            ModelMessage("tool", "0/50 passed", toolCallId = "c2", toolName = "exec_command"),
        )
        val result = strategy.compact(CompactionRequest(SessionId("s-reason"), TurnId("t-5"), messages, targetMaxChars = 60_000))
        assertEquals(TieredCompactionStrategy.MODE_LLM_SUMMARY, result.mode)
        assertTrue(CompactionSupport.hasBalancedToolPairs(result.messages))
        val summary = assertNotNull(result.summaryText)
        assertTrue(summary.contains("castling FEN regex needed rank-8 guard"), "Summary must not be truncated to 256B: $summary")
        assertTrue(result.messages.none { it.reasoningContent != null || it.thinkingSignature != null })
        assertTrue(
            CompactionSupport.estimateTotalChars(result.messages, 1_200) <= 60_000,
            "Post-compaction history must fit below targetMaxChars so next round does not immediately re-compact",
        )
    }

    @Test
    fun layer2FoldsIrreducibleOversizedToolArgumentsIntoSummaryInsteadOfStarvingBudget() = runTest {
        var capturedPrompt = ""
        val summarizerClient = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                capturedPrompt = request.messages.last().content
                emit(ModelEvent.TextDelta("### Exact Identifiers, Numbers & Facts\n- Wrote `/app/gen_re.py` with CASTLING_GUARD_42."))
                emit(ModelEvent.Completed)
            }
        }
        val strategy = TieredCompactionStrategy(
            config = TieredCompactionConfig(retainedTailGroups = 2, maxSummaryUtf8Bytes = 4_096),
        ).withModelClient(summarizerClient)
        val hugeWriteArgs = """{"path":"/app/gen_re.py","content":"${"a".repeat(25_000)} CASTLING_GUARD_42"}"""
        val messages = listOf(
            ModelMessage("user", "Generate regex rules."),
            ModelMessage("assistant", "", toolCallId = "w1", toolName = "write_file", toolArgumentsJson = hugeWriteArgs),
            ModelMessage("tool", "ok: wrote /app/gen_re.py", toolCallId = "w1", toolName = "write_file"),
        )
        val result = strategy.compact(CompactionRequest(SessionId("s-args"), TurnId("t-6"), messages, targetMaxChars = 8_000))
        assertEquals(TieredCompactionStrategy.MODE_LLM_SUMMARY, result.mode)
        assertTrue(CompactionSupport.hasBalancedToolPairs(result.messages))
        assertTrue("CASTLING_GUARD_42" in capturedPrompt, "Oversized tail tool call must be folded into summarizer input")
        assertTrue(assertNotNull(result.summaryText).contains("CASTLING_GUARD_42"))
        assertTrue(CompactionSupport.estimateTotalChars(result.messages, 1_200) <= 8_000)
    }

    @Test
    fun layer2ReceivesUnprunedOriginalToolOutputsWhenLayer1SkippedByRoiGate() = runTest {
        var capturedPrompt = ""
        val summarizerClient = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                capturedPrompt = request.messages.last().content
                emit(ModelEvent.TextDelta("### Exact Identifiers, Numbers & Facts\n- Preserved MIDDLE_FACT_9917."))
                emit(ModelEvent.Completed)
            }
        }
        val strategy = TieredCompactionStrategy(
            config = TieredCompactionConfig(
                microPruneOutputChars = 400,
                retainedTailGroups = 1,
                microPruneMinReductionRatio = 0.35,
            ),
        ).withModelClient(summarizerClient)
        val messages = listOf(
            ModelMessage("user", "Inspect config"),
            ModelMessage("assistant", "", toolCallId = "r1", toolName = "read_file", toolArgumentsJson = """{"path":"cfg.ini"}"""),
            ModelMessage("tool", "h".repeat(1_000) + " MIDDLE_FACT_9917 " + "t".repeat(1_000), toolCallId = "r1", toolName = "read_file"),
            ModelMessage("assistant", "thinking ".repeat(1_200)),
            ModelMessage("user", "Proceed"),
        )
        val result = strategy.compact(CompactionRequest(SessionId("s-unpruned"), TurnId("t-2"), messages, targetMaxChars = 9_600))
        assertEquals(TieredCompactionStrategy.MODE_LLM_SUMMARY, result.mode)
        assertTrue("MIDDLE_FACT_9917" in capturedPrompt, "Layer 2 summarizer must receive full unpruned original outputs when Layer 1 is skipped")
    }

    @Test
    fun llmSummarizerRetriesTransientTransportFailureAndUsesTwoMinuteDefaultTimeout() = runTest {
        assertEquals(120_000L, TieredCompactionConfig().llmSummaryTimeoutMillis)
        var calls = 0
        var seenMaxOut: Int? = null
        val flakySummarizer = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                calls += 1
                seenMaxOut = request.maxOutputTokens
                if (calls == 1) {
                    throw ModelClientException(RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED, recoverable = true, message = "EOF")
                }
                emit(ModelEvent.TextDelta("### Summary\n- Recovered after transient drop."))
                emit(ModelEvent.Completed)
            }
        }
        val summarizer = LlmCompactionSummarizer(modelClient = flakySummarizer, retryDelayMillis = 0L)
        val out = summarizer.summarize(
            objective = ModelMessage("user", "Fix bug"),
            priorSummary = null,
            compactedMessages = listOf(ModelMessage("assistant", "step 1")),
            maxSummaryUtf8Bytes = 16_384,
        )
        assertNotNull(out)
        assertTrue("Recovered after transient drop." in out.body)
        assertEquals(2, calls)
        assertEquals(16_384, seenMaxOut)
    }

    @Test
    fun trajectoryProjectorCountsTransportRetryWithoutInflatingCompletionChallenges() = runTest {
        val store = MemorySessionStore()
        var attempts = 0
        val flakyModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                attempts += 1
                if (attempts == 1) {
                    throw ModelClientException(RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED, recoverable = true, message = "reset")
                }
                emit(ModelEvent.TextDelta("done"))
                emit(ModelEvent.Completed)
            }
        }
        val runtime = DefaultAgentRuntime(store, RuntimeConfig(modelClient = flakyModel))
        try {
            val session = runtime.createSession()
            assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("go")).await().status)
            val view = TrajectoryProjector().projectSession(store, TreeId(session.id.value), session.id)
            assertEquals(1, view.forensics.retryCount)
            assertEquals(0, view.forensics.completionChallengeCount)
        } finally {
            runtime.shutdown()
        }
    }
}
