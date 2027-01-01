@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnOptions
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.session.CapacityExhaustedException
import cc.noharry.agent.session.CompletionOrigin
import cc.noharry.agent.session.ConsumptionReceipt
import cc.noharry.agent.session.CreateChildRequest
import cc.noharry.agent.session.ExecutionLimits
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.JournalEntry
import cc.noharry.agent.session.SessionLifecycle
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnLookup
import cc.noharry.agent.session.WorkMutation
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolAccess
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolId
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
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest

class Ring1SyscallPrimitivesTest {

    @Test
    fun toolAccessAlgebraNeverDegradesEmptyIntersectionToAll() {
        val a = ToolAccess.of(setOf("read_file", "grep"))
        val b = ToolAccess.of(setOf("write_file"))
        assertEquals(ToolAccess.None, a.intersect(b))
        assertFalse(a.intersect(b).allows("read_file"))
        assertEquals(ToolAccess.None, ToolAccess.of(emptySet()))
        assertEquals(ToolAccess.All, ToolAccess.fromNullableAllowlist(null))
        assertEquals(ToolAccess.None, ToolAccess.fromNullableAllowlist(emptySet()))
        assertEquals(ToolAccess.None, a.minus(setOf("read_file", "grep")))
        assertTrue(ToolAccess.of(setOf("fs__read_file")).allows(ToolId("fs", "read_file")))
        assertFalse(ToolAccess.None.allows(ToolId("fs", "read_file")))
    }

    @Test
    fun sessionTreeSupportsAtomicIdempotentChildCreation() = runTest {
        val rt = newSimpleRuntime(maxDepth = 4)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val extStream = ExtensionStream("orch")
            val req = CreateChildRequest(
                operationId = OperationId("op-child-1"),
                parentId = root.id,
                options = SessionOptions(title = "lvl1"),
                contribution = { child ->
                    ExtensionBatch(
                        OperationId("ignored-by-outer"),
                        events = listOf(ExtensionWrite(extStream, "orch", "registered", """{"sid":"${child.sessionId.value}"}""")),
                        work = listOf(WorkMutation.Enqueue(DeliveryId("w-${child.sessionId.value}"), extStream, "run", """{"ok":true}""")),
                    )
                },
            )
            val created = rt.sessionTree.createChild(req)
            assertFalse(created.duplicate)
            assertFalse(created.node.sessionId.value.contains(':'))
            assertEquals(1, created.node.depth)
            assertEquals(SessionLifecycle.ACTIVE, created.node.lifecycle)

            val retry = rt.sessionTree.createChild(req)
            assertTrue(retry.duplicate)
            assertEquals(created.node.sessionId, retry.node.sessionId)
            assertEquals(1, rt.scopedExtensions(setOf("orch")).read(created.node.treeId, extStream).records.size)
            assertFailsWith<IllegalStateException> {
                rt.sessionTree.createChild(req.copy(options = SessionOptions(title = "mutated")))
            }
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun sessionTreeEnforcesConfigurableDepthAndDurableSubtreeClose() = runTest {
        val rt = newSimpleRuntime(maxDepth = 4)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val lvl1 = rt.sessionTree.createChild(CreateChildRequest(OperationId("op-1"), root.id)).node
            val lvl2 = rt.sessionTree.createChild(CreateChildRequest(OperationId("op-2"), lvl1.sessionId)).node
            val lvl3 = rt.sessionTree.createChild(CreateChildRequest(OperationId("op-3"), lvl2.sessionId)).node
            val lvl4 = rt.sessionTree.createChild(CreateChildRequest(OperationId("op-4"), lvl3.sessionId)).node
            assertEquals(4, lvl4.depth)
            assertFailsWith<IllegalArgumentException> {
                rt.sessionTree.createChild(CreateChildRequest(OperationId("op-5"), lvl4.sessionId))
            }
            val closed = rt.sessionTree.closeSubtree(lvl1.sessionId, reason = "done")
            assertEquals(4, closed.closedSessionIds.size)
            assertEquals(SessionLifecycle.CLOSED, rt.sessionTree.inspect(lvl4.sessionId).lifecycle)
            assertFailsWith<IllegalStateException> {
                rt.openSession(lvl1.sessionId).startTurn(TurnInput.text("after-close"))
            }
            assertFailsWith<IllegalStateException> {
                rt.sessionTree.createChild(CreateChildRequest(OperationId("op-after"), lvl1.sessionId))
            }
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun turnOutcomeReaderAndExecutionJournalResolveRequestsAndOriginsCleanly() = runTest {
        var callCount = 0
        val rt = DefaultAgentRuntime(
            store = MemorySessionStore(),
            config = RuntimeConfig(
                modelClient = ScriptedModel {
                    callCount++
                    listOf(ModelEvent.TextDelta("answer-$callCount"), ModelEvent.Completed)
                },
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            ),
        )
        try {
            val session = rt.createSession(SessionOptions(title = "journal-test"))
            assertEquals(TurnLookup.NotStarted, rt.turnOutcomes.resolveRequest(session.id, "req-alpha"))
            val result = session.startTurn(
                TurnInput.text("hello"), TurnOptions(), TurnExecutionBinding(requestId = "req-alpha"),
            ).await()
            assertEquals(TurnStatus.COMPLETED, result.status)

            val byReq = assertIs<TurnLookup.Finished>(rt.turnOutcomes.resolveRequest(session.id, "req-alpha"))
            assertEquals(result.turnId, byReq.outcome.turnId)
            assertEquals("answer-1", byReq.outcome.finalResponse)
            assertEquals(CompletionOrigin.MODEL_FINAL, byReq.outcome.origin)
            assertNotEquals(0L, byReq.outcome.terminalSeq)
            assertEquals(byReq.outcome, assertIs<TurnLookup.Finished>(rt.turnOutcomes.inspectTurn(session.id, result.turnId)).outcome)

            val journal = rt.executionJournal.read(session.id)
            assertTrue(journal.entries.any { it is JournalEntry.TurnStarted && it.requestId == "req-alpha" })
            assertTrue(journal.entries.any { it is JournalEntry.TurnFinished && it.origin == CompletionOrigin.MODEL_FINAL })
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun scopedExtensionsEnforceNamespaceAndStrictClaimTokens() = runTest {
        val rt = newSimpleRuntime()
        try {
            val root = rt.createSession()
            val treeId = rt.sessionTree.inspect(root.id).treeId
            val stream = ExtensionStream("deliveries")
            val deliveryId = DeliveryId("del-1")
            val scoped = rt.scopedExtensions(setOf("deliveries"))

            assertFailsWith<IllegalArgumentException> {
                scoped.commit(treeId, ExtensionBatch(OperationId("bad-ns"), events = listOf(ExtensionWrite(stream, "other", "evt", "{}"))))
            }
            assertIs<CommitResult.Committed>(
                scoped.commit(treeId, ExtensionBatch(OperationId("enq-1"), work = listOf(WorkMutation.Enqueue(deliveryId, stream, "report", """{"v":1}""")))),
            )
            assertIs<CommitResult.Committed>(
                scoped.commit(treeId, ExtensionBatch(OperationId("clm-1"), work = listOf(WorkMutation.Claim(deliveryId, "tok-1", "parent")))),
            )
            assertIs<CommitResult.Conflict>(
                scoped.commit(treeId, ExtensionBatch(OperationId("clm-compete"), work = listOf(WorkMutation.Claim(deliveryId, "tok-2", "rival", takeover = false)))),
            )
            assertIs<CommitResult.Conflict>(
                scoped.commit(treeId, ExtensionBatch(OperationId("cmp-null"), work = listOf(WorkMutation.Complete(deliveryId, claimToken = null)))),
            )
            assertIs<CommitResult.Committed>(
                scoped.commit(treeId, ExtensionBatch(OperationId("clm-takeover"), work = listOf(WorkMutation.Claim(deliveryId, "tok-2", "recovery", takeover = true)))),
            )
            assertEquals("tok-2", scoped.pendingWork(treeId, stream).single().claimToken)
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun trustedToolConsumptionReceiptCommitsAtomicallyOnlyOnExactInvocation() = runTest {
        val stream = ExtensionStream("deliveries")
        val deliveryId = DeliveryId("del-atomic")
        val claimToken = "tok-claim-1"
        var spoofInvocation = false
        var round = 0
        val rt = DefaultAgentRuntime(
            store = MemorySessionStore(),
            config = RuntimeConfig(
                modelClient = ScriptedModel {
                    round++
                    if (round % 2 == 1) listOf(ModelEvent.ToolCall("c-$round", "consume_item", "{}"), ModelEvent.Completed)
                    else listOf(ModelEvent.TextDelta("consumed"), ModelEvent.Completed)
                },
                toolProviders = listOf(consumptionProvider(stream, deliveryId, claimToken) { spoofInvocation }),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            ),
        )
        try {
            val root = rt.createSession()
            val treeId = rt.sessionTree.inspect(root.id).treeId
            val scoped = rt.scopedExtensions(setOf("deliveries"))
            scoped.commit(treeId, ExtensionBatch(OperationId("enq"), work = listOf(WorkMutation.Enqueue(deliveryId, stream, "report", "{}"))))
            scoped.commit(treeId, ExtensionBatch(OperationId("clm"), work = listOf(WorkMutation.Claim(deliveryId, claimToken, "parent"))))

            spoofInvocation = true
            root.startTurn(TurnInput.text("try-spoof")).await()
            assertEquals(WorkStatus.CLAIMED, scoped.pendingWork(treeId, stream).single().status)
            assertTrue(
                rt.executionJournal.read(root.id).entries.any {
                    it is JournalEntry.ToolResult && it.errorCode == "INVALID_CONSUMPTION_RECEIPT"
                },
            )

            spoofInvocation = false
            root.startTurn(TurnInput.text("try-valid")).await()
            assertTrue(scoped.pendingWork(treeId, stream).isEmpty())
            assertEquals("acked", scoped.read(treeId, stream).records.single().eventType)
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun executionSupervisorTracksResourcesAndEnforcesCapacityExhaustedException() = runTest {
        val gate = CompletableDeferred<Unit>()
        val started = CompletableDeferred<Unit>()
        val rt = DefaultAgentRuntime(
            store = MemorySessionStore(),
            config = RuntimeConfig(
                modelClient = ScriptedModel {
                    started.complete(Unit)
                    gate.await()
                    listOf(ModelEvent.TextDelta("ok"), ModelEvent.Completed)
                },
                executionLimits = ExecutionLimits(maxDepth = 2, maxConcurrentChildTurns = 1),
            ),
        )
        try {
            val root = rt.createSession()
            val c1 = rt.sessionTree.createChild(CreateChildRequest(OperationId("c1"), root.id)).session
            val c2 = rt.sessionTree.createChild(CreateChildRequest(OperationId("c2"), root.id)).session
            val h1 = c1.startTurn(TurnInput.text("work-1"))
            started.await()

            val snap = rt.executionSupervisor.resources(root.id)
            assertEquals(1, snap.runningChildTurns)
            assertEquals(1, snap.maxConcurrentChildTurns)
            assertFailsWith<CapacityExhaustedException> { c2.startTurn(TurnInput.text("work-2")) }

            val cancelled = rt.executionSupervisor.cancelSubtree(root.id, "stop")
            assertTrue(c1.id in cancelled.cancelledSessionIds)
            assertEquals(TurnStatus.INTERRUPTED, h1.await().status)
        } finally {
            gate.complete(Unit)
            rt.shutdown()
        }
    }

    private fun newSimpleRuntime(maxDepth: Int = 2): DefaultAgentRuntime = DefaultAgentRuntime(
        store = MemorySessionStore(),
        config = RuntimeConfig(
            modelClient = ScriptedModel { listOf(ModelEvent.TextDelta("done"), ModelEvent.Completed) },
            executionLimits = ExecutionLimits(maxDepth = maxDepth, maxConcurrentChildTurns = 4),
        ),
    )

    private fun consumptionProvider(
        stream: ExtensionStream,
        deliveryId: DeliveryId,
        claimToken: String,
        spoof: () -> Boolean,
    ): ToolProvider = object : ToolProvider {
        override val providerId: String = "deliveries"
        override val providerConcurrency: ProviderConcurrencyDeclaration = ProviderConcurrencyDeclaration.threadSafe(4)
        override suspend fun listTools(): List<ToolDescriptor> = listOf(
            ToolDescriptor("consume_item", "Consume pending work", """{"type":"object"}""", effectKind = "MUTATING"),
        )
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
            val inv = requireNotNull(context.invocationRef)
            val usedInv = if (spoof()) inv.copy(callId = "spoofed-call") else inv
            val receipt = ConsumptionReceipt(
                deliveryId = deliveryId, claimToken = claimToken, invocation = usedInv, completeWork = true,
                ackEvents = listOf(ExtensionWrite(stream, "deliveries", "acked", """{"id":"${deliveryId.value}"}""", inv.turnId, inv.spanId)),
            )
            return ToolCallResult(success = true, resultJson = """{"ok":true}""", consumptionReceipts = listOf(receipt))
        }
    }

    private class ScriptedModel(
        private val responder: suspend (ModelRequest) -> List<ModelEvent>,
    ) : ModelClient {
        override val providerConcurrency: ProviderConcurrencyDeclaration = ProviderConcurrencyDeclaration.threadSafe(8)
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            responder(request).forEach { emit(it) }
        }
    }
}
