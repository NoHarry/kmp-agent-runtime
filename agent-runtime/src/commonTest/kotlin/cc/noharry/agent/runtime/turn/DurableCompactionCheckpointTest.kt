@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.Usage
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.runtime.session.EventTypes
import cc.noharry.agent.session.CompactionResult
import cc.noharry.agent.session.CompactionStrategy
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelMessage
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class DurableCompactionCheckpointTest {
    @Test
    fun persistedCheckpointPreventsMultiTurnRecompactionAndSurvivesReload() = runTest {
        val store = MemorySessionStore()
        val observed = mutableListOf<List<ModelMessage>>()
        var compactions = 0
        val summaryText = "## Context Compaction Summary (V2)\nKey rule: 420 USD."
        val strategy = CompactionStrategy { req ->
            compactions += 1
            CompactionResult(listOf(ModelMessage("user", summaryText)), req.messages.size, summaryText, "LLM_SUMMARY", Usage(120, 30))
        }
        val model = recordingAckModel(observed)
        val rt1 = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, compactionStrategy = strategy, maxHistoryChars = 400))
        val session = rt1.createSession()
        assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("Rule: max 420 USD.")).await().status)
        assertEquals(0, compactions)
        assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("X".repeat(500))).await().status)
        assertEquals(1, compactions)
        assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("Ping 1")).await().status)
        assertEquals(TurnStatus.COMPLETED, session.startTurn(TurnInput.text("Ping 2")).await().status)
        assertEquals(1, compactions)
        assertEquals(summaryText, observed[2].first().content)
        assertEquals(summaryText, observed[3].first().content)
        val events = store.loadEvents(TreeId(session.id.value), StreamId.forSession(session.id))
        assertEquals(1, events.count { it.type == EventTypes.COMPACTION_CHECKPOINT })
        assertTrue(session.snapshot().items.size >= 8, "UI/audit items must remain lossless across compaction")
        rt1.shutdown()

        val rt2 = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, compactionStrategy = strategy, maxHistoryChars = 400))
        val resumed = rt2.openSession(session.id)
        assertEquals(TurnStatus.COMPLETED, resumed.startTurn(TurnInput.text("Final audit")).await().status)
        assertEquals(1, compactions, "Resumed session must reuse persisted checkpoint without re-compacting")
        assertEquals(summaryText, observed.last().first().content)
        rt2.shutdown()
    }

    private fun recordingAckModel(observed: MutableList<List<ModelMessage>>): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            observed += request.messages
            emit(ModelEvent.TextDelta("ack"))
            emit(ModelEvent.UsageDelta(inputTokens = 200, outputTokens = 10, cacheReadTokens = 150))
            emit(ModelEvent.Completed)
        }
    }

    @Test
    fun perTurnMaxHistoryCharsBindingOverridesDefaultBudget() = runTest {
        var compacted = false
        val strategy = CompactionStrategy { req ->
            compacted = true
            CompactionResult(listOf(ModelMessage("user", "short")), req.messages.size, "short")
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                emit(ModelEvent.TextDelta("ok"))
                emit(ModelEvent.Completed)
            }
        }
        val rt = DefaultAgentRuntime(
            store = MemorySessionStore(),
            config = RuntimeConfig(modelClient = model, compactionStrategy = strategy, maxHistoryChars = 10_000),
        )
        val session = rt.createSession()
        val res = session.startTurn(
            TurnInput.text("A".repeat(400)),
            binding = TurnExecutionBinding(maxHistoryChars = 200),
        ).await()
        assertEquals(TurnStatus.COMPLETED, res.status)
        assertTrue(compacted, "Per-turn maxHistoryChars=200 must override default 10,000 budget")
        rt.shutdown()
    }
}
