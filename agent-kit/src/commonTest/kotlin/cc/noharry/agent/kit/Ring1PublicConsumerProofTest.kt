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
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.SessionLifecycle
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
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.WorkStatus
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.test.runTest

/**
 * Independent Ring-2 consumer proof (compiled in `:agent-kit` with ZERO `internal` `:agent-runtime`
 * access and ZERO raw `v2.*` parsing) verifying parallel 3-worker Fork/Join, Persistent Worker, and
 * a true 4-node diamond DAG (`A -> {B, C} -> D`) built solely over the frozen Ring-1 public syscall table.
 */
class Ring1PublicConsumerProofTest {

    @Test
    fun parallelThreeWorkerForkJoinBuildsSolelyOverPublicRing1Syscalls() = runTest {
        val barrier = RendezvousBarrier(3)
        val runtime = newPublicRuntime(model = EchoModel(barrier = barrier))
        try {
            val root = runtime.createSession(SessionOptions(title = "fj-root"))
            val treeId = runtime.sessionTree.inspect(root.id).treeId
            val stream = ExtensionStream("fj")
            val ext = runtime.scopedExtensions(setOf("fj"))
            val workers = listOf("a", "b", "c").map { label ->
                runtime.sessionTree.createChild(
                    CreateChildRequest(
                        operationId = OperationId("fj-$label"),
                        parentId = root.id,
                        options = SessionOptions(title = "worker-$label"),
                        contribution = { id ->
                            ExtensionBatch(
                                OperationId("fj-$label-ext"),
                                work = listOf(WorkMutation.Enqueue(DeliveryId("fj-d-$label"), stream, "run", """{"s":"${id.sessionId.value}"}""")),
                            )
                        },
                    ),
                )
            }
            val joined = workers.mapIndexed { idx, w ->
                async {
                    val label = listOf("a", "b", "c")[idx]
                    val res = w.session.startTurn(TurnInput.text("work-$label"), TurnOptions(), TurnExecutionBinding(requestId = "req-$label")).await()
                    assertEquals(TurnStatus.COMPLETED, res.status)
                    val tok = "tok-$label"
                    assertIs<CommitResult.Committed>(ext.commit(treeId, ExtensionBatch(OperationId("cl-$label"), work = listOf(WorkMutation.Claim(DeliveryId("fj-d-$label"), tok, w.node.sessionId.value)))))
                    assertIs<CommitResult.Committed>(ext.commit(treeId, ExtensionBatch(OperationId("cm-$label"), work = listOf(WorkMutation.Complete(DeliveryId("fj-d-$label"), tok)))))
                    res.finalResponse
                }
            }.awaitAll()
            assertEquals(setOf("ECHO:work-a", "ECHO:work-b", "ECHO:work-c"), joined.toSet())
            assertTrue(ext.pendingWork(treeId, stream).isEmpty())
            assertEquals(3, ext.listWork(treeId, stream, setOf(WorkStatus.COMPLETED)).size)
        } finally {
            runtime.shutdown()
        }
    }

    @Test
    fun persistentWorkerBuildsSolelyOverPublicRing1Syscalls() = runTest {
        val runtime = newPublicRuntime()
        try {
            val root = runtime.createSession(SessionOptions(title = "pw-root"))
            val worker = runtime.sessionTree.createChild(
                CreateChildRequest(OperationId("pw-1"), root.id, SessionOptions(title = "persistent")),
            )
            val t1 = worker.session.startTurn(TurnInput.text("pass-1"), TurnOptions(), TurnExecutionBinding(requestId = "pw-r1")).await()
            val t2 = worker.session.startTurn(TurnInput.text("pass-2"), TurnOptions(), TurnExecutionBinding(requestId = "pw-r2")).await()
            assertEquals("ECHO:pass-1", t1.finalResponse)
            assertEquals("ECHO:pass-2", t2.finalResponse)
            runtime.sessionTree.closeSubtree(worker.node.sessionId, "finished")
            assertEquals(SessionLifecycle.CLOSED, runtime.sessionTree.inspect(worker.node.sessionId).lifecycle)
        } finally {
            runtime.shutdown()
        }
    }

    @Test
    fun fourNodeDiamondDagBuildsSolelyOverPublicRing1Syscalls() = runTest {
        val bcBarrier = RendezvousBarrier(2)
        val runtime = newPublicRuntime(model = EchoModel(barrier = bcBarrier, barrierPrefix = "branch:"))
        try {
            val root = runtime.createSession(SessionOptions(title = "dag-root"))
            val treeId = runtime.sessionTree.inspect(root.id).treeId
            val stream = ExtensionStream("dag")
            val ext = runtime.scopedExtensions(setOf("dag"))
            val (_, aOut) = runDagNode(runtime, ext, treeId, stream, root.id, "A", "seed")
            val (bRes, cRes) = listOf(
                async { runDagNode(runtime, ext, treeId, stream, root.id, "B", "branch:$aOut") },
                async { runDagNode(runtime, ext, treeId, stream, root.id, "C", "branch:$aOut") },
            ).awaitAll()
            val (dSid, dOut) = runDagNode(runtime, ext, treeId, stream, root.id, "D", "join(${bRes.second}+${cRes.second})")
            assertTrue(dOut.contains("ECHO:branch:ECHO:seed"))
            val lookupD = assertIs<TurnLookup.Finished>(runtime.turnOutcomes.resolveRequest(dSid, "dag-D"))
            assertEquals(dOut, lookupD.outcome.finalResponse)
            assertEquals(8, ext.read(treeId, stream).records.size)
        } finally {
            runtime.shutdown()
        }
    }

    private suspend fun runDagNode(
        runtime: AgentRuntime,
        ext: cc.noharry.agent.session.ScopedExtensions,
        treeId: cc.noharry.agent.store.TreeId,
        stream: ExtensionStream,
        rootId: cc.noharry.agent.session.SessionId,
        node: String,
        prompt: String,
    ): Pair<cc.noharry.agent.session.SessionId, String> {
        val child = runtime.sessionTree.createChild(
            CreateChildRequest(
                operationId = OperationId("dag-$node"), parentId = rootId, options = SessionOptions(title = node),
                contribution = { id ->
                    ExtensionBatch(OperationId("dag-init-$node"), events = listOf(ExtensionWrite(stream, "dag", "node.ready", """{"n":"$node","s":"${id.sessionId.value}"}""")))
                },
            ),
        )
        val out = child.session.startTurn(TurnInput.text(prompt), TurnOptions(), TurnExecutionBinding(requestId = "dag-$node")).await().finalResponse
        assertIs<CommitResult.Committed>(
            ext.commit(treeId, ExtensionBatch(OperationId("dag-done-$node"), events = listOf(ExtensionWrite(stream, "dag", "node.done", """{"n":"$node"}""")))),
        )
        return child.node.sessionId to out
    }

    private fun newPublicRuntime(model: ModelClient = EchoModel()): AgentRuntime = DefaultAgentRuntime(
        store = MemorySessionStore(),
        config = RuntimeConfig(
            modelClient = model,
            defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            executionLimits = ExecutionLimits(maxDepth = 3, maxConcurrentChildTurns = 4),
        ),
    )

    private class RendezvousBarrier(private val parties: Int) {
        private val mutex = Mutex()
        private var arrived = 0
        private val released = CompletableDeferred<Unit>()
        suspend fun arriveAndAwait() {
            val done = mutex.withLock { arrived++; arrived >= parties }
            if (done) released.complete(Unit)
            released.await()
        }
    }

    private class EchoModel(
        private val barrier: RendezvousBarrier? = null,
        private val barrierPrefix: String? = null,
    ) : ModelClient {
        override val providerConcurrency: ProviderConcurrencyDeclaration = ProviderConcurrencyDeclaration.threadSafe(8)
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val lastUser = request.messages.lastOrNull { it.role == "user" }?.content.orEmpty()
            if (barrier != null && (barrierPrefix == null || lastUser.startsWith(barrierPrefix))) {
                barrier.arriveAndAwait()
            }
            emit(ModelEvent.TextDelta("ECHO:$lastUser"))
            emit(ModelEvent.Completed)
        }
    }
}
