@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.ItemStatus
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnOptions
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.session.ConsumptionReceipt
import cc.noharry.agent.session.CreateChildRequest
import cc.noharry.agent.session.ExecutionLimits
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.JournalEntry
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionLifecycle
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.InvocationRef
import cc.noharry.agent.session.ToolOutcomeEvent
import cc.noharry.agent.session.ToolOutcomeListener
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnHandle
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnLifecycleHook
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
import cc.noharry.agent.store.AcquireResult
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.SessionChange
import cc.noharry.agent.store.SessionStore
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.WorkChange
import cc.noharry.agent.store.WorkStatus
import cc.noharry.agent.store.WriteAuthority
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest

/** Deterministic concurrency, barrier, authority, identity, reentrancy, and algebra conformance tests for Ring-1. */
class Ring1HardeningConformanceTest {

    @Test
    fun concurrentSameRequestIdLinearizesWithoutFalseCrashRepair() = runTest {
        val modelStarted = CompletableDeferred<Unit>()
        val releaseModel = CompletableDeferred<Unit>()
        var modelCalls = 0
        val rt = DefaultAgentRuntime(
            store = MemorySessionStore(),
            config = RuntimeConfig(
                modelClient = scriptedModel {
                    modelCalls++
                    modelStarted.complete(Unit)
                    releaseModel.await()
                    listOf(ModelEvent.TextDelta("once"), ModelEvent.Completed)
                },
            ),
        )
        try {
            val s = rt.createSession()
            val handles = (1..20).map {
                async { s.startTurn(TurnInput.text("same-input"), TurnOptions(), TurnExecutionBinding(requestId = "req-dup")) }
            }
            modelStarted.await()
            releaseModel.complete(Unit)
            val results = handles.awaitAll().map { it.await() }
            assertEquals(1, modelCalls)
            assertTrue(results.all { it.status == TurnStatus.COMPLETED && it.finalResponse == "once" })
            val finishedEntries = rt.executionJournal.read(s.id).entries.filterIsInstance<JournalEntry.TurnFinished>()
            assertEquals(1, finishedEntries.size)
        } finally {
            releaseModel.complete(Unit)
            rt.shutdown()
        }
    }

    @Test
    fun barrierWrappedStoreProvesLiveTurnVsRetryLinearizesWithoutFalseRepair() = runTest {
        val startCommitted = CompletableDeferred<Unit>()
        val resumeCommit = CompletableDeferred<Unit>()
        val barrierStore = BarrierSessionStore(MemorySessionStore()) { change, result ->
            if (result is CommitResult.Committed && change.events.any { it.type == "v2.turn.started" }) {
                startCommitted.complete(Unit)
                resumeCommit.await()
            }
        }
        var modelCalls = 0
        val rt = DefaultAgentRuntime(
            store = barrierStore,
            config = RuntimeConfig(modelClient = scriptedModel { modelCalls++; listOf(ModelEvent.TextDelta("once"), ModelEvent.Completed) }),
        )
        try {
            val s = rt.createSession()
            val first = async { s.startTurn(TurnInput.text("hi"), TurnOptions(), TurnExecutionBinding(requestId = "req-bar")) }
            startCommitted.await()
            val second = async { s.startTurn(TurnInput.text("hi"), TurnOptions(), TurnExecutionBinding(requestId = "req-bar")) }
            resumeCommit.complete(Unit)
            val r1 = first.await().await()
            val r2 = second.await().await()
            assertEquals(1, modelCalls)
            assertEquals(TurnStatus.COMPLETED, r1.status)
            assertEquals(TurnStatus.COMPLETED, r2.status)
            assertEquals(r1.turnId, r2.turnId)
            val finishes = rt.executionJournal.read(s.id).entries.filterIsInstance<JournalEntry.TurnFinished>()
            assertEquals(1, finishes.size)
            assertEquals(TurnStatus.COMPLETED, finishes.single().status)
        } finally {
            resumeCommit.complete(Unit)
            rt.shutdown()
        }
    }

    @Test
    fun barrierWrappedStoreProvesCloseVsStartTurnAndCreateChildCannotLeak() = runTest {
        val closeCommitted = CompletableDeferred<Unit>()
        val resumeClose = CompletableDeferred<Unit>()
        val barrierStore = BarrierSessionStore(MemorySessionStore()) { change, result ->
            if (result is CommitResult.Committed && change.events.any { it.type == "v2.session.closed" }) {
                closeCommitted.complete(Unit)
                resumeClose.await()
            }
        }
        val rt = DefaultAgentRuntime(
            store = barrierStore,
            config = RuntimeConfig(
                modelClient = scriptedModel { listOf(ModelEvent.TextDelta("ok"), ModelEvent.Completed) },
                executionLimits = ExecutionLimits(maxDepth = 3, maxConcurrentChildTurns = 4),
            ),
        )
        try {
            val root = rt.createSession()
            val child = rt.sessionTree.createChild(CreateChildRequest(OperationId("c-bar"), root.id))
            val closing = async { rt.sessionTree.closeSubtree(child.node.sessionId, "closing") }
            closeCommitted.await()
            val racingTurn = async { runCatching { child.session.startTurn(TurnInput.text("late")).await() } }
            val racingGrandchild = async { runCatching { rt.sessionTree.createChild(CreateChildRequest(OperationId("gc-race"), child.node.sessionId)) } }
            resumeClose.complete(Unit)
            closing.await()
            assertTrue(racingTurn.await().isFailure)
            assertTrue(racingGrandchild.await().isFailure)
            assertTrue(rt.sessionTree.listChildren(child.node.sessionId).items.isEmpty())
            assertEquals(SessionLifecycle.CLOSED, rt.sessionTree.inspect(child.node.sessionId).lifecycle)
        } finally {
            resumeClose.complete(Unit)
            rt.shutdown()
        }
    }

    @Test
    fun siblingSessionsWithIdenticalRequestIdsNeverCollideOnOperationIds() = runTest {
        val rt = DefaultAgentRuntime(
            store = MemorySessionStore(),
            config = RuntimeConfig(
                modelClient = scriptedModel { listOf(ModelEvent.TextDelta("ok"), ModelEvent.Completed) },
                executionLimits = ExecutionLimits(maxDepth = 2, maxConcurrentChildTurns = 4),
            ),
        )
        try {
            val root = rt.createSession()
            val a = rt.sessionTree.createChild(CreateChildRequest(OperationId("ca"), root.id)).session
            val b = rt.sessionTree.createChild(CreateChildRequest(OperationId("cb"), root.id)).session
            val ra = async { a.startTurn(TurnInput.text("hi-a"), TurnOptions(), TurnExecutionBinding(requestId = "same")).await() }
            val rb = async { b.startTurn(TurnInput.text("hi-b"), TurnOptions(), TurnExecutionBinding(requestId = "same")).await() }
            assertEquals(TurnStatus.COMPLETED, ra.await().status)
            assertEquals(TurnStatus.COMPLETED, rb.await().status)
            assertIs<TurnLookup.Finished>(rt.turnOutcomes.resolveRequest(a.id, "same"))
            assertIs<TurnLookup.Finished>(rt.turnOutcomes.resolveRequest(b.id, "same"))
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun closeSubtreeIsIdempotentUnderConcurrencyAndBlocksGrandchildLeak() = runTest {
        val rt = DefaultAgentRuntime(
            store = MemorySessionStore(),
            config = RuntimeConfig(
                modelClient = scriptedModel { listOf(ModelEvent.TextDelta("ok"), ModelEvent.Completed) },
                executionLimits = ExecutionLimits(maxDepth = 3, maxConcurrentChildTurns = 4),
            ),
        )
        try {
            val root = rt.createSession()
            val child = rt.sessionTree.createChild(CreateChildRequest(OperationId("c1"), root.id)).node
            val closes = listOf(
                async { rt.sessionTree.closeSubtree(child.sessionId, "reason-a") },
                async { rt.sessionTree.closeSubtree(child.sessionId, "reason-b") },
            ).awaitAll()
            assertEquals(1, closes.count { !it.alreadyClosed })
            assertEquals(1, closes.count { it.alreadyClosed })
            val closedEvs = rt.executionJournal.read(child.sessionId).entries.filterIsInstance<JournalEntry.SessionClosed>()
            assertEquals(1, closedEvs.size)
            assertFailsWith<IllegalStateException> {
                rt.sessionTree.createChild(CreateChildRequest(OperationId("gc-after"), child.sessionId))
            }
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun workClaimsEnforceAtomicExclusivityAndConditionalTakeover() = runTest {
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(scriptedModel { emptyList() }))
        try {
            val root = rt.createSession()
            val treeId = rt.sessionTree.inspect(root.id).treeId
            val ext = rt.scopedExtensions(setOf("jobs"))
            val stream = ExtensionStream("jobs")
            val did = DeliveryId("job-1")
            assertIs<CommitResult.Committed>(ext.commit(treeId, ExtensionBatch(OperationId("e1"), work = listOf(WorkMutation.Enqueue(did, stream, "run", "{}")))))
            assertIs<CommitResult.Conflict>(
                ext.commit(treeId, ExtensionBatch(OperationId("dual"), work = listOf(WorkMutation.Claim(did, "t1", "a"), WorkMutation.Claim(did, "t2", "b")))),
            )
            val results = (1..10).map { i ->
                async { ext.commit(treeId, ExtensionBatch(OperationId("c-$i"), work = listOf(WorkMutation.Claim(did, "tok-$i", "w-$i")))) }
            }.awaitAll()
            assertEquals(1, results.count { it is CommitResult.Committed })
            assertEquals(9, results.count { it is CommitResult.Conflict })
            val winnerTok = ext.pendingWork(treeId, stream).single().claimToken!!
            assertIs<CommitResult.Conflict>(
                ext.commit(treeId, ExtensionBatch(OperationId("to-bad"), work = listOf(WorkMutation.Claim(did, "tok-new", "rec", takeover = true, expectedPreviousToken = "wrong")))),
            )
            assertIs<CommitResult.Committed>(
                ext.commit(treeId, ExtensionBatch(OperationId("to-ok"), work = listOf(WorkMutation.Claim(did, "tok-new", "rec", takeover = true, expectedPreviousToken = winnerTok)))),
            )
            assertIs<CommitResult.Committed>(ext.commit(treeId, ExtensionBatch(OperationId("con"), work = listOf(WorkMutation.Consume(did, "tok-new")))))
            assertEquals(1, ext.listWork(treeId, stream, setOf(WorkStatus.CONSUMED)).size)
            assertIs<CommitResult.Conflict>(ext.commit(treeId, ExtensionBatch(OperationId("cmp-bad"), work = listOf(WorkMutation.Complete(did, "other-tok")))))
            assertIs<CommitResult.Committed>(ext.commit(treeId, ExtensionBatch(OperationId("cmp-ok"), work = listOf(WorkMutation.Complete(did, "tok-new")))))
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun scopedExtensionsIsolateStreamsWorkAndCanonicalDigests() = runTest {
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(scriptedModel { emptyList() }))
        try {
            assertFailsWith<IllegalArgumentException> { rt.scopedExtensions(emptySet()) }
            assertFailsWith<IllegalArgumentException> { rt.createSession(SessionOptions(sessionId = SessionId("ext:spoof"))) }
            val plain = rt.createSession(SessionOptions(sessionId = SessionId("plain")))
            val treeId = rt.sessionTree.inspect(plain.id).treeId
            val scopeA = rt.scopedExtensions(setOf("plain"))
            val scopeB = rt.scopedExtensions(setOf("other"))
            val streamA = ExtensionStream("plain")
            val did = DeliveryId("d-a")
            assertIs<CommitResult.Committed>(
                scopeA.commit(treeId, ExtensionBatch(OperationId("a1"), events = listOf(ExtensionWrite(streamA, "plain", "ev", "{}")), work = listOf(WorkMutation.Enqueue(did, streamA, "k", "{}")))),
            )
            assertTrue(rt.executionJournal.read(plain.id).entries.none { it is JournalEntry.Extension })
            assertTrue(scopeB.pendingWork(treeId).isEmpty())
            assertIs<CommitResult.Conflict>(scopeB.commit(treeId, ExtensionBatch(OperationId("b-cancel"), work = listOf(WorkMutation.Cancel(did)))))
            val op = OperationId("canon-child")
            rt.sessionTree.createChild(CreateChildRequest(op, plain.id, SessionOptions(title = "x")))
            assertFailsWith<IllegalStateException> {
                rt.sessionTree.createChild(CreateChildRequest(op, plain.id, SessionOptions(instructions = "x")))
            }
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun staleReceiptYieldsGracefulConflictAndListenerMatchesPersistedJournal() = runTest {
        val stream = ExtensionStream("deliveries")
        val did = DeliveryId("del-stale")
        var round = 0
        val observed = mutableListOf<ToolOutcomeEvent>()
        val provider = receiptProvider("deliveries", "ack_work", "MUTATING") { ctx ->
            ConsumptionReceipt(did, "stale-tok", requireNotNull(ctx.invocationRef))
        }
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = scriptedModel {
                    if (++round == 1) listOf(ModelEvent.ToolCall("c1", "ack_work", "{}"), ModelEvent.Completed)
                    else listOf(ModelEvent.TextDelta("handled-conflict"), ModelEvent.Completed)
                },
                toolProviders = listOf(provider),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            ),
        )
        try {
            val root = rt.createSession()
            val treeId = rt.sessionTree.inspect(root.id).treeId
            val ext = rt.scopedExtensions(setOf("deliveries"))
            ext.commit(treeId, ExtensionBatch(OperationId("e"), work = listOf(WorkMutation.Enqueue(did, stream, "r", "{}"))))
            ext.commit(treeId, ExtensionBatch(OperationId("c"), work = listOf(WorkMutation.Claim(did, "real-tok", "other"))))
            val res = root.startTurn(
                TurnInput.text("run"), TurnOptions(),
                TurnExecutionBinding(toolOutcomeListener = ToolOutcomeListener { observed += it }),
            ).await()
            assertEquals(TurnStatus.COMPLETED, res.status)
            assertEquals("CONSUMPTION_CONFLICT", observed.single().errorCode)
            val journalRes = rt.executionJournal.read(root.id).entries.filterIsInstance<JournalEntry.ToolResult>().single()
            assertEquals(ItemStatus.FAILED, journalRes.status)
            assertEquals("CONSUMPTION_CONFLICT", journalRes.errorCode)
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun readOnlyCrossNamespaceAndSpoofedInvocationReceiptsFailClosed() = runTest {
        val stream = ExtensionStream("deliveries")
        val did = DeliveryId("del-sec")
        var round = 0
        val roProvider = receiptProvider("deliveries", "ro_ack", "READ_ONLY") { ctx ->
            ConsumptionReceipt(did, "real-tok", requireNotNull(ctx.invocationRef))
        }
        val alienProvider = receiptProvider("alien", "alien_ack", "MUTATING") { ctx ->
            ConsumptionReceipt(did, "real-tok", requireNotNull(ctx.invocationRef))
        }
        val spoofProvider = receiptProvider("deliveries", "spoof_ack", "MUTATING") { ctx ->
            val real = requireNotNull(ctx.invocationRef)
            ConsumptionReceipt(did, "real-tok", real.copy(callId = "wrong-call"))
        }
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = scriptedModel {
                    when (++round) {
                        1 -> listOf(
                            ModelEvent.ToolCall("c1", "ro_ack", "{}"),
                            ModelEvent.ToolCall("c2", "alien_ack", "{}"),
                            ModelEvent.ToolCall("c3", "spoof_ack", "{}"),
                            ModelEvent.Completed,
                        )
                        else -> listOf(ModelEvent.TextDelta("all-rejected"), ModelEvent.Completed)
                    }
                },
                toolProviders = listOf(roProvider, alienProvider, spoofProvider),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            ),
        )
        try {
            val root = rt.createSession()
            val treeId = rt.sessionTree.inspect(root.id).treeId
            val ext = rt.scopedExtensions(setOf("deliveries"))
            ext.commit(treeId, ExtensionBatch(OperationId("e"), work = listOf(WorkMutation.Enqueue(did, stream, "r", "{}"))))
            ext.commit(treeId, ExtensionBatch(OperationId("c"), work = listOf(WorkMutation.Claim(did, "real-tok", "w"))))
            val res = root.startTurn(TurnInput.text("run")).await()
            assertEquals(TurnStatus.COMPLETED, res.status)
            val results = rt.executionJournal.read(root.id).entries.filterIsInstance<JournalEntry.ToolResult>()
            assertEquals(3, results.size)
            assertTrue(results.all { it.status == ItemStatus.FAILED && it.errorCode == "INVALID_CONSUMPTION_RECEIPT" })
            assertEquals(WorkStatus.CLAIMED, ext.pendingWork(treeId, stream).single().status)
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun requestIdentityConflictsAndReentrancyAndForkBoundariesAreEnforced() = runTest {
        lateinit var rt: DefaultAgentRuntime
        val hook = object : TurnLifecycleHook {
            override suspend fun onTurnAdmitted(sessionId: SessionId, handle: TurnHandle) {
                if (handle.id.value == "cancel-in-hook") rt.executionSupervisor.interrupt(sessionId, "hook-cancel")
            }
        }
        rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = scriptedModel { listOf(ModelEvent.TextDelta("ok"), ModelEvent.Completed) },
                turnLifecycleHook = hook,
                executionLimits = ExecutionLimits(maxDepth = 2, maxConcurrentChildTurns = 2),
            ),
        )
        try {
            val s = rt.createSession()
            s.startTurn(TurnInput.text("a"), TurnOptions(turnId = "t-explicit"), TurnExecutionBinding(requestId = "r-1")).await()
            assertFailsWith<IllegalStateException> {
                s.startTurn(TurnInput.text("a"), TurnOptions(turnId = "t-other"), TurnExecutionBinding(requestId = "r-1"))
            }
            assertFailsWith<IllegalStateException> {
                s.startTurn(TurnInput.text("a"), TurnOptions(turnId = "t-explicit"), TurnExecutionBinding(requestId = "r-2"))
            }
            val cancelled = s.startTurn(TurnInput.text("b"), TurnOptions(turnId = "cancel-in-hook")).await()
            assertEquals(TurnStatus.INTERRUPTED, cancelled.status)
            rt.sessionTree.closeSubtree(s.id, "secret=TOPSECRET")
            rt.registerSecrets(explicitShortLiterals = true) { listOf("TOPSECRET") }
            val closedEntry = rt.executionJournal.read(s.id).entries.filterIsInstance<JournalEntry.SessionClosed>().single()
            assertFalse(closedEntry.reason.contains("TOPSECRET"))
            val forked = rt.forkSession(s.id)
            assertEquals(SessionLifecycle.ACTIVE, rt.sessionTree.inspect(forked.id).lifecycle)
            assertEquals(TurnStatus.COMPLETED, forked.startTurn(TurnInput.text("fresh"), TurnOptions(), TurnExecutionBinding(requestId = "r-1")).await().status)
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun toolAccessSatisfiesExhaustiveBooleanHomomorphismAndImmutability() {
        val mutableInput = mutableSetOf("read")
        val mutCopy = ToolAccess.of(mutableInput)
        mutableInput.add("exec")
        assertFalse(mutCopy.allows(ToolId("fs", "exec")))

        val universe = listOf(
            ToolId("fs", "read"), ToolId("other", "read"), ToolId("fs", "write"),
            ToolId("sh", "exec"), ToolId("other", "exec"), ToolId("net", "fetch"),
        )
        val samples = listOf(
            ToolAccess.All, ToolAccess.None,
            ToolAccess.of(setOf("read")), ToolAccess.of(setOf("fs__read", "exec")),
            ToolAccess.All.minus(setOf("exec")), ToolAccess.All.minus(setOf("fs__read")),
            ToolAccess.of(setOf("read", "exec")).minus(setOf("fs__read")),
        )
        for (a in samples) {
            for (b in samples) {
                val inter = a.intersect(b)
                for (id in universe) assertEquals(a.allows(id) && b.allows(id), inter.allows(id))
            }
            for (deny in listOf(setOf("exec"), setOf("fs__read"), setOf("fs__read", "other__read"))) {
                val diff = a.minus(deny)
                val denySet = ToolAccess.of(deny)
                for (id in universe) assertEquals(a.allows(id) && !denySet.allows(id), diff.allows(id))
            }
        }
    }

    @Test
    fun queuedRequestsWithConflictingTurnIdNeverResolveToPriorResult() = runTest {
        val started = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var idx = 0
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                scriptedModel {
                    if (++idx == 1) { started.complete(Unit); release.await() }
                    listOf(ModelEvent.TextDelta("res-$idx"), ModelEvent.Completed)
                },
            ),
        )
        try {
            val s = rt.createSession()
            val t0 = s.startTurn(TurnInput.text("zero"))
            started.await()
            val t1 = s.startTurn(TurnInput.text("one"), TurnOptions(turnId = "shared"), TurnExecutionBinding(requestId = "r1"))
            assertFailsWith<IllegalStateException> {
                s.startTurn(TurnInput.text("two"), TurnOptions(turnId = "shared"), TurnExecutionBinding(requestId = "r2"))
            }
            release.complete(Unit)
            assertEquals("res-1", t0.await().finalResponse)
            assertEquals("res-2", t1.await().finalResponse)
            assertIs<TurnLookup.NotStarted>(rt.turnOutcomes.resolveRequest(s.id, "r2"))
        } finally {
            release.complete(Unit)
            rt.shutdown()
        }
    }

    @Test
    fun forkedSessionNeverResolvesInheritedPreForkRequestIds() = runTest {
        var calls = 0
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(scriptedModel { listOf(ModelEvent.TextDelta("ans-${++calls}"), ModelEvent.Completed) }),
        )
        try {
            val src = rt.createSession()
            val srcRes = src.startTurn(TurnInput.text("before-fork"), TurnOptions(), TurnExecutionBinding(requestId = "req-shared")).await()
            assertEquals("ans-1", srcRes.finalResponse)
            val forked = rt.forkSession(src.id)
            assertIs<TurnLookup.NotStarted>(rt.turnOutcomes.resolveRequest(forked.id, "req-shared"))
            val forkRes = forked.startTurn(TurnInput.text("after-fork"), TurnOptions(), TurnExecutionBinding(requestId = "req-shared")).await()
            assertEquals(2, calls)
            assertEquals("ans-2", forkRes.finalResponse)
            val resolved = assertIs<TurnLookup.Finished>(rt.turnOutcomes.resolveRequest(forked.id, "req-shared")).outcome
            assertEquals("ans-2", resolved.finalResponse)
            assertEquals(forkRes.turnId, resolved.turnId)
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun scopedExtensionCannotCancelNonExtensionSessionStreamWork() = runTest {
        val store = MemorySessionStore()
        val rt = DefaultAgentRuntime(store, RuntimeConfig(scriptedModel { emptyList() }))
        try {
            val root = rt.createSession()
            val treeId = rt.sessionTree.inspect(root.id).treeId
            val legacyReportId = DeliveryId("legacy-sub-report-1")
            val lease = assertIs<AcquireResult.Acquired>(store.acquire(treeId)).lease
            assertIs<CommitResult.Committed>(
                store.commit(
                    treeId,
                    SessionChange(
                        OperationId("seed-non-ext"), "d-seed", WriteAuthority.TreeOwner(treeId, lease.epoch),
                        work = listOf(WorkChange.Enqueue(legacyReportId, StreamId.forSession(root.id), "subagent_report", "{}", 1L)),
                        committedAtEpochMillis = 1L,
                    ),
                ),
            )
            lease.release()
            val ext = rt.scopedExtensions(setOf("board"))
            assertIs<CommitResult.Conflict>(ext.commit(treeId, ExtensionBatch(OperationId("bad-cancel"), work = listOf(WorkMutation.Cancel(legacyReportId)))))
            assertIs<CommitResult.Conflict>(ext.commit(treeId, ExtensionBatch(OperationId("bad-claim"), work = listOf(WorkMutation.Claim(legacyReportId, "t", "w")))))
            assertEquals(1, store.listPendingWork(treeId, StreamId.forSession(root.id)).size)
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun rejectedAndConflictingReceiptsKeepRequiredOnCallToolUnresolved() = runTest {
        val stream = ExtensionStream("deliveries")
        val did = DeliveryId("req-work-1")
        var round = 0
        val provider = object : ToolProvider {
            override val providerId: String = "deliveries"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun listTools() = listOf(
                ToolDescriptor("must_ack", "Must ack", """{"type":"object"}""", effectKind = "MUTATING", completionImpact = "REQUIRED_ON_CALL"),
            )
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) =
                ToolCallResult(true, """{"ok":true}""", consumptionReceipts = listOf(ConsumptionReceipt(did, "stale-tok", requireNotNull(context.invocationRef))))
        }
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = scriptedModel {
                    if (++round == 1) listOf(ModelEvent.ToolCall("c1", "must_ack", "{}"), ModelEvent.Completed)
                    else listOf(ModelEvent.TextDelta("done"), ModelEvent.Completed)
                },
                toolProviders = listOf(provider),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            ),
        )
        try {
            val root = rt.createSession()
            val treeId = rt.sessionTree.inspect(root.id).treeId
            val ext = rt.scopedExtensions(setOf("deliveries"))
            ext.commit(treeId, ExtensionBatch(OperationId("e"), work = listOf(WorkMutation.Enqueue(did, stream, "k", "{}"))))
            ext.commit(treeId, ExtensionBatch(OperationId("c"), work = listOf(WorkMutation.Claim(did, "real-tok", "w"))))
            val res = root.startTurn(TurnInput.text("go")).await()
            assertEquals(1, res.completion?.requiredTotal)
            assertEquals(0, res.completion?.requiredSucceeded)
            assertEquals(1, res.completion?.requiredUnresolved)
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun closeSubtreeWhileTurnInBeforeTurnNeverCommitsTurnStartedAfterClosed() = runTest {
        val enteredBeforeTurn = CompletableDeferred<Unit>()
        val closedCommitted = CompletableDeferred<Unit>()
        val resumeBeforeTurn = CompletableDeferred<Unit>()
        val store = BarrierSessionStore(MemorySessionStore()) { ch, res ->
            if (res is CommitResult.Committed && ch.events.any { it.type == "v2.session.closed" }) closedCommitted.complete(Unit)
        }
        val hook = object : TurnLifecycleHook {
            override suspend fun beforeTurn(sessionId: SessionId, turnId: TurnId, interactive: Boolean) {
                enteredBeforeTurn.complete(Unit)
                resumeBeforeTurn.await()
            }
        }
        val rt = DefaultAgentRuntime(
            store,
            RuntimeConfig(
                modelClient = scriptedModel { listOf(ModelEvent.TextDelta("never"), ModelEvent.Completed) },
                turnLifecycleHook = hook,
                executionLimits = ExecutionLimits(maxDepth = 2, maxConcurrentChildTurns = 2),
            ),
        )
        try {
            val root = rt.createSession()
            val child = rt.sessionTree.createChild(CreateChildRequest(OperationId("c-bt"), root.id))
            val handle = child.session.startTurn(TurnInput.text("hi"))
            enteredBeforeTurn.await()
            val closeJob = async { rt.sessionTree.closeSubtree(child.node.sessionId, "closing-now") }
            closedCommitted.await()
            resumeBeforeTurn.complete(Unit)
            val turnRes = handle.await()
            closeJob.await()
            assertEquals(TurnStatus.INTERRUPTED, turnRes.status)
            assertTrue(rt.executionJournal.read(child.node.sessionId).entries.none { it is JournalEntry.TurnStarted })
        } finally {
            resumeBeforeTurn.complete(Unit)
            rt.shutdown()
        }
    }

    private fun receiptProvider(
        providerId: String,
        toolName: String,
        effectKind: String,
        buildReceipt: (ToolCallContext) -> ConsumptionReceipt,
    ): ToolProvider = object : ToolProvider {
        override val providerId: String = providerId
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
        override suspend fun listTools() = listOf(ToolDescriptor(toolName, "Test", """{"type":"object"}""", effectKind = effectKind))
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult =
            ToolCallResult(success = true, resultJson = """{"ok":true}""", consumptionReceipts = listOf(buildReceipt(context)))
    }

    private fun scriptedModel(responder: suspend (ModelRequest) -> List<ModelEvent>): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(8)
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { responder(request).forEach { emit(it) } }
    }

    private class BarrierSessionStore(
        private val delegate: SessionStore,
        private val onAfterCommit: suspend (SessionChange, CommitResult) -> Unit,
    ) : SessionStore by delegate {
        override suspend fun commit(treeId: TreeId, change: SessionChange): CommitResult {
            val result = delegate.commit(treeId, change)
            onAfterCommit(change, result)
            return result
        }
    }
}
