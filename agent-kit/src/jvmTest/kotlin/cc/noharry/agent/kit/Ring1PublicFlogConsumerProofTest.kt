@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnOptions
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.ConsumptionReceipt
import cc.noharry.agent.session.CreateChildRequest
import cc.noharry.agent.session.ExecutionLimits
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnLookup
import cc.noharry.agent.session.WorkMutation
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.WorkStatus
import cc.noharry.agent.store.file.engine.FlogSessionStore
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest

/** Real `.flog` reopen proof for an independent `:agent-kit` consumer using ONLY public Ring-1 syscalls. */
class Ring1PublicFlogConsumerProofTest {

    @Test
    fun dagWorkerOutcomeAndAtomicConsumptionSurviveRealFlogReopen() = runTest {
        val dir = Files.createTempDirectory("ring1-public-flog-proof").toFile()
        try {
            val stream = ExtensionStream("dagack")
            val delivery = DeliveryId("dag-result-1")
            val (rootId, workerId, treeId) = runFirstPhaseAndShutdown(dir, stream, delivery)
            runSecondPhaseAckAndVerify(dir, rootId, workerId, treeId, stream, delivery)
        } finally {
            dir.deleteRecursively()
        }
    }

    private suspend fun runFirstPhaseAndShutdown(
        dir: java.io.File,
        stream: ExtensionStream,
        delivery: DeliveryId,
    ): Triple<cc.noharry.agent.session.SessionId, cc.noharry.agent.session.SessionId, cc.noharry.agent.store.TreeId> {
        val store = FlogSessionStore(dir.absolutePath)
        val rt: AgentRuntime = DefaultAgentRuntime(store, RuntimeConfig(echoModel(), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL, executionLimits = ExecutionLimits(maxDepth = 2, maxConcurrentChildTurns = 2)))
        try {
            val root = rt.createSession(SessionOptions(title = "flog-dag"))
            val treeId = rt.sessionTree.inspect(root.id).treeId
            val worker = rt.sessionTree.createChild(CreateChildRequest(OperationId("w1"), root.id))
            val res = worker.session.startTurn(TurnInput.text("compute"), TurnOptions(), TurnExecutionBinding(requestId = "req-w1")).await()
            assertEquals("ECHO:compute", res.finalResponse)
            val ext = rt.scopedExtensions(setOf("dagack"))
            assertIs<CommitResult.Committed>(ext.commit(treeId, ExtensionBatch(OperationId("enq"), work = listOf(WorkMutation.Enqueue(delivery, stream, "deliver", """{"r":"${res.finalResponse}"}""")))))
            return Triple(root.id, worker.node.sessionId, treeId)
        } finally {
            rt.shutdown()
            store.close()
        }
    }

    private suspend fun runSecondPhaseAckAndVerify(
        dir: java.io.File,
        rootId: cc.noharry.agent.session.SessionId,
        workerId: cc.noharry.agent.session.SessionId,
        treeId: cc.noharry.agent.store.TreeId,
        stream: ExtensionStream,
        delivery: DeliveryId,
    ) {
        val store = FlogSessionStore(dir.absolutePath)
        var round = 0
        val ackProvider = object : ToolProvider {
            override val providerId: String = "dagack"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun listTools() = listOf(ToolDescriptor("consume_dag", "Consume", """{"type":"object"}""", effectKind = "MUTATING"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) =
                ToolCallResult(true, """{"consumed":true}""", consumptionReceipts = listOf(ConsumptionReceipt(delivery, "tok-reopen", requireNotNull(context.invocationRef))))
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (++round == 1) emit(ModelEvent.ToolCall("c1", "consume_dag", "{}")) else emit(ModelEvent.TextDelta("JOINED"))
                emit(ModelEvent.Completed)
            }
        }
        val rt: AgentRuntime = DefaultAgentRuntime(store, RuntimeConfig(model, toolProviders = listOf(ackProvider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        try {
            val workerOutcome = assertIs<TurnLookup.Finished>(rt.turnOutcomes.resolveRequest(workerId, "req-w1")).outcome
            assertEquals("ECHO:compute", workerOutcome.finalResponse)
            val ext = rt.scopedExtensions(setOf("dagack"))
            assertIs<CommitResult.Committed>(ext.commit(treeId, ExtensionBatch(OperationId("claim"), work = listOf(WorkMutation.Claim(delivery, "tok-reopen", rootId.value)))))
            val root = rt.openSession(rootId)
            val res = root.startTurn(TurnInput.text("consume")).await()
            assertEquals(TurnStatus.COMPLETED, res.status)
            assertEquals("JOINED", res.finalResponse)
            assertTrue(ext.pendingWork(treeId, stream).isEmpty())
            assertEquals(1, ext.listWork(treeId, stream, setOf(WorkStatus.COMPLETED)).size)
        } finally {
            rt.shutdown()
            store.close()
        }
    }

    private fun echoModel(): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val last = request.messages.lastOrNull { it.role == "user" }?.content.orEmpty()
            emit(ModelEvent.TextDelta("ECHO:$last"))
            emit(ModelEvent.Completed)
        }
    }
}
