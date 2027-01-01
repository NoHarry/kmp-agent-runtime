@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.ItemStatus
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnOptions
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.runtime.turn.TurnAdmission
import cc.noharry.agent.session.ConsumptionReceipt
import cc.noharry.agent.session.CreateChildRequest
import cc.noharry.agent.session.ExecutionLimits
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.InvocationRef
import cc.noharry.agent.session.JournalEntry
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnHandle
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnLookup
import cc.noharry.agent.session.WorkMutation
import cc.noharry.agent.spi.OperationResolution
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.RuntimeCommitStatus
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolInitializeContext
import cc.noharry.agent.spi.ToolInitializeResult
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.AcquireResult
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.CreateTreeRequest
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.PendingEvent
import cc.noharry.agent.store.SessionChange
import cc.noharry.agent.store.SessionStore
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.WorkStatus
import cc.noharry.agent.store.WriteAuthority
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest

/** Regression tests for all 7 Round-3 Codex findings plus replay required-count parity. */
class Ring1Round3RegressionTest {

    @Test
    fun retryRacingQueueExitRunsModelOnceWithSingleStartAndFinish() = runTest {
        val finishedCommitted = CompletableDeferred<Unit>()
        val resumeAfterFinish = CompletableDeferred<Unit>()
        val store = HookSessionStore(MemorySessionStore()) { ch, res ->
            if (res is CommitResult.Committed && ch.events.any { it.type == "v2.turn.finished" }) {
                finishedCommitted.complete(Unit)
                resumeAfterFinish.await()
            }
        }
        var modelCalls = 0
        val rt = DefaultAgentRuntime(
            store,
            RuntimeConfig(scriptedModel { modelCalls++; listOf(ModelEvent.TextDelta("only-once"), ModelEvent.Completed) }),
        )
        try {
            val s = rt.createSession()
            val t1 = async { s.startTurn(TurnInput.text("same"), TurnOptions(), TurnExecutionBinding(requestId = "race-req")).await() }
            finishedCommitted.await()
            val t2 = async { s.startTurn(TurnInput.text("same"), TurnOptions(), TurnExecutionBinding(requestId = "race-req")).await() }
            resumeAfterFinish.complete(Unit)
            assertEquals("only-once", t1.await().finalResponse)
            assertEquals("only-once", t2.await().finalResponse)
            assertEquals(1, modelCalls)
            val entries = rt.executionJournal.read(s.id).entries
            assertEquals(1, entries.count { it is JournalEntry.TurnStarted })
            assertEquals(1, entries.count { it is JournalEntry.TurnFinished })
        } finally {
            resumeAfterFinish.complete(Unit)
            rt.shutdown()
        }
    }

    @Test
    fun cancelledQueuedRequestNeverResolvesToLaterRequestReusingTurnId() = runTest {
        val started = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        var calls = 0
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                scriptedModel {
                    if (++calls == 1) { started.complete(Unit); release.await() }
                    listOf(ModelEvent.TextDelta("ans-$calls"), ModelEvent.Completed)
                },
            ),
        )
        try {
            val s = rt.createSession()
            val t0 = s.startTurn(TurnInput.text("zero"))
            started.await()
            val t1 = s.startTurn(TurnInput.text("one"), TurnOptions(turnId = "reused-id"), TurnExecutionBinding(requestId = "r-cancelled"))
            rt.executionSupervisor.interrupt(s.id, "cancel-all")
            release.complete(Unit)
            t0.await(); t1.await()
            val t2 = s.startTurn(TurnInput.text("two"), TurnOptions(turnId = "reused-id"), TurnExecutionBinding(requestId = "r-real")).await()
            assertEquals(TurnStatus.COMPLETED, t2.status)
            assertIs<TurnLookup.NotStarted>(rt.turnOutcomes.resolveRequest(s.id, "r-cancelled"))
            assertEquals(t2.finalResponse, assertIs<TurnLookup.Finished>(rt.turnOutcomes.resolveRequest(s.id, "r-real")).outcome.finalResponse)
        } finally {
            release.complete(Unit)
            rt.shutdown()
        }
    }

    @Test
    fun legacyForkWithoutInheritedThroughSeqIsolatesPreForkRequests() = runTest {
        val store = MemorySessionStore()
        val sid = SessionId("s-legacy-fork")
        val treeId = TreeId(sid.value)
        val legacyTid = TurnAdmission.legacyRequestTurnId("r-old")
        seedLegacyForkWithoutThroughSeq(store, treeId, sid, legacyTid)
        var calls = 0
        val rt = DefaultAgentRuntime(store, RuntimeConfig(scriptedModel { listOf(ModelEvent.TextDelta("new-${++calls}"), ModelEvent.Completed) }))
        try {
            assertIs<TurnLookup.NotStarted>(rt.turnOutcomes.resolveRequest(sid, "r-old"))
            val res = rt.openSession(sid).startTurn(TurnInput.text("fresh"), TurnOptions(), TurnExecutionBinding(requestId = "r-old")).await()
            assertEquals(1, calls)
            assertEquals("new-1", res.finalResponse)
            assertEquals("new-1", assertIs<TurnLookup.Finished>(rt.turnOutcomes.resolveRequest(sid, "r-old")).outcome.finalResponse)
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun receiptScopeMatchesDotSubstreamRejectsSlashAndMissingWorkFailsClosed() = runTest {
        val dotWork = DeliveryId("dot-1")
        val slashWork = DeliveryId("slash-1")
        var round = 0
        val jobsProvider = object : ToolProvider {
            override val providerId: String = "jobs"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun listTools() = listOf(
                ToolDescriptor("ack_dot", "Dot", """{"type":"object"}""", effectKind = "MUTATING"),
                ToolDescriptor("ack_slash", "Slash", """{"type":"object"}""", effectKind = "MUTATING"),
            )
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                val inv = requireNotNull(context.invocationRef)
                val target = if (toolName == "ack_dot") dotWork else slashWork
                return ToolCallResult(true, """{"ok":true}""", consumptionReceipts = listOf(ConsumptionReceipt(target, "tok", inv)))
            }
        }
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = scriptedModel {
                    when (++round) {
                        1 -> listOf(ModelEvent.ToolCall("c1", "ack_dot", "{}"), ModelEvent.Completed)
                        2 -> listOf(ModelEvent.ToolCall("c2", "ack_slash", "{}"), ModelEvent.Completed)
                        else -> listOf(ModelEvent.TextDelta("done"), ModelEvent.Completed)
                    }
                },
                toolProviders = listOf(jobsProvider),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            ),
        )
        try {
            val root = rt.createSession()
            val treeId = rt.sessionTree.inspect(root.id).treeId
            val extJobs = rt.scopedExtensions(setOf("jobs"))
            val extSlash = rt.scopedExtensions(setOf("jobs/other"))
            extJobs.commit(treeId, ExtensionBatch(OperationId("e1"), work = listOf(WorkMutation.Enqueue(dotWork, ExtensionStream("jobs.queue"), "k", "{}"), WorkMutation.Claim(dotWork, "tok", "w"))))
            extSlash.commit(treeId, ExtensionBatch(OperationId("e2"), work = listOf(WorkMutation.Enqueue(slashWork, ExtensionStream("jobs/other"), "k", "{}"), WorkMutation.Claim(slashWork, "tok", "w"))))
            assertIs<CommitResult.Conflict>(extJobs.commit(treeId, ExtensionBatch(OperationId("miss"), work = listOf(WorkMutation.Cancel(DeliveryId("does-not-exist"))))))
            assertEquals(TurnStatus.COMPLETED, root.startTurn(TurnInput.text("go")).await().status)
            val results = rt.executionJournal.read(root.id).entries.filterIsInstance<JournalEntry.ToolResult>()
            assertEquals(ItemStatus.COMPLETED, results[0].status)
            assertEquals(ItemStatus.FAILED, results[1].status)
            assertEquals("INVALID_CONSUMPTION_RECEIPT", results[1].errorCode)
            assertEquals(WorkStatus.CLAIMED, extSlash.pendingWork(treeId).single().status)
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun providerInitFailureAfterCloseNeverWritesTurnStarted() = runTest {
        val initEntered = CompletableDeferred<Unit>()
        val closedCommitted = CompletableDeferred<Unit>()
        val releaseInit = CompletableDeferred<Unit>()
        val store = HookSessionStore(MemorySessionStore()) { ch, res ->
            if (res is CommitResult.Committed && ch.events.any { it.type == "v2.session.closed" }) closedCommitted.complete(Unit)
        }
        val failingProvider = object : ToolProvider {
            override val providerId: String = "reqprov"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun initialize(context: ToolInitializeContext): ToolInitializeResult {
                initEntered.complete(Unit); releaseInit.await()
                return ToolInitializeResult.failed("boom")
            }
            override suspend fun listTools(): List<ToolDescriptor> = emptyList()
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) = ToolCallResult(false, "{}")
        }
        val rt = DefaultAgentRuntime(store, RuntimeConfig(scriptedModel { emptyList() }, executionLimits = ExecutionLimits(maxDepth = 2, maxConcurrentChildTurns = 2)))
        try {
            val root = rt.createSession()
            val child = rt.sessionTree.createChild(CreateChildRequest(OperationId("c-init"), root.id))
            val handle = child.session.startTurn(
                TurnInput.text("go"), TurnOptions(),
                TurnExecutionBinding(toolProviders = listOf(failingProvider), requiredProviderIds = setOf("reqprov")),
            )
            initEntered.await()
            val closing = async { rt.sessionTree.closeSubtree(child.node.sessionId, "closing") }
            closedCommitted.await()
            releaseInit.complete(Unit)
            assertEquals(TurnStatus.INTERRUPTED, handle.await().status)
            closing.await()
            assertTrue(rt.executionJournal.read(child.node.sessionId).entries.none { it is JournalEntry.TurnStarted })
        } finally {
            releaseInit.complete(Unit)
            rt.shutdown()
        }
    }

    @Test
    fun selfReconciliationAndReusedCallIdsCannotBypassConflictAndReplayPreservesCounts() = runTest {
        val did = DeliveryId("req-del-1")
        var round = 0
        val provider = object : ToolProvider {
            override val providerId: String = "deliveries"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun listTools() = listOf(
                ToolDescriptor("ok_req", "Ok", """{"type":"object"}""", effectKind = "MUTATING", completionImpact = "REQUIRED_ON_CALL"),
                ToolDescriptor("bad_req", "Bad", """{"type":"object"}""", effectKind = "MUTATING", completionImpact = "REQUIRED_ON_CALL"),
            )
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                if (toolName == "ok_req") return ToolCallResult(true, """{"ok":true}""", commitStatus = RuntimeCommitStatus.COMMITTED)
                val inv = requireNotNull(context.invocationRef)
                val selfRes = OperationResolution(context.operationId, true, RuntimeCommitStatus.COMMITTED)
                return ToolCallResult(true, """{"ok":true}""", reconciledOperations = listOf(selfRes), consumptionReceipts = listOf(ConsumptionReceipt(did, "stale", inv)))
            }
        }
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = scriptedModel {
                    when (++round) {
                        1 -> listOf(ModelEvent.ToolCall("same-cid", "ok_req", "{}"), ModelEvent.Completed)
                        2 -> listOf(ModelEvent.ToolCall("same-cid", "bad_req", "{}"), ModelEvent.Completed)
                        else -> listOf(ModelEvent.TextDelta("done"), ModelEvent.Completed)
                    }
                },
                toolProviders = listOf(provider),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            ),
        )
        try {
            val root = rt.createSession()
            val treeId = rt.sessionTree.inspect(root.id).treeId
            val ext = rt.scopedExtensions(setOf("deliveries"))
            ext.commit(treeId, ExtensionBatch(OperationId("e"), work = listOf(WorkMutation.Enqueue(did, ExtensionStream("deliveries"), "k", "{}"), WorkMutation.Claim(did, "real", "w"))))
            val res = root.startTurn(TurnInput.text("go")).await()
            assertEquals(TurnStatus.FAILED, res.status)
            assertEquals(2, res.completion?.requiredTotal)
            assertEquals(1, res.completion?.requiredSucceeded)
            assertEquals(1, res.completion?.requiredUnresolved)
            assertEquals(WorkStatus.CLAIMED, ext.pendingWork(treeId).single().status)
            val lookedUp = assertIs<TurnLookup.Finished>(rt.turnOutcomes.inspectTurn(root.id, res.turnId)).outcome
            assertEquals(2, lookedUp.completion?.requiredTotal)
            assertEquals(1, lookedUp.completion?.requiredSucceeded)
            assertEquals(1, lookedUp.completion?.requiredUnresolved)
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun invocationRefIncludesRoundAndRejectsEarlierRoundReceiptReusingCallId() = runTest {
        val did = DeliveryId("round-inv-1")
        var round = 0
        var savedInv: InvocationRef? = null
        val provider = object : ToolProvider {
            override val providerId: String = "deliveries"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun listTools() = listOf(
                ToolDescriptor("step", "Step", """{"type":"object"}""", effectKind = "MUTATING"),
            )
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                val inv = requireNotNull(context.invocationRef)
                val prev = savedInv
                if (prev == null) { savedInv = inv; return ToolCallResult(true, """{"round":1}""") }
                return ToolCallResult(true, """{"round":2}""", consumptionReceipts = listOf(ConsumptionReceipt(did, "tok", prev)))
            }
        }
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = scriptedModel {
                    when (++round) {
                        1 -> listOf(ModelEvent.ToolCall("c1", "step", "{}"), ModelEvent.Completed)
                        2 -> listOf(ModelEvent.ToolCall("c1", "step", "{}"), ModelEvent.Completed)
                        else -> listOf(ModelEvent.TextDelta("done"), ModelEvent.Completed)
                    }
                },
                toolProviders = listOf(provider),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            ),
        )
        try {
            val root = rt.createSession()
            val treeId = rt.sessionTree.inspect(root.id).treeId
            val ext = rt.scopedExtensions(setOf("deliveries"))
            ext.commit(treeId, ExtensionBatch(OperationId("e"), work = listOf(WorkMutation.Enqueue(did, ExtensionStream("deliveries"), "k", "{}"), WorkMutation.Claim(did, "tok", "w"))))
            assertEquals(TurnStatus.COMPLETED, root.startTurn(TurnInput.text("go")).await().status)
            val results = rt.executionJournal.read(root.id).entries.filterIsInstance<JournalEntry.ToolResult>()
            assertEquals("INVALID_CONSUMPTION_RECEIPT", results[1].errorCode)
            assertEquals(WorkStatus.CLAIMED, ext.pendingWork(treeId).single().status)
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun reconciledRequiredOperationCountsMatchAcrossLiveLookupAndIdempotentRetry() = runTest {
        var round = 0
        var firstOpId = ""
        val provider = object : ToolProvider {
            override val providerId: String = "ops"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun listTools() = listOf(
                ToolDescriptor("req_op", "Req", """{"type":"object"}""", effectKind = "MUTATING", completionImpact = "REQUIRED_ON_CALL"),
                ToolDescriptor("reconcile_op", "Rec", """{"type":"object"}""", effectKind = "MUTATING"),
            )
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult =
                if (toolName == "req_op") {
                    firstOpId = context.operationId
                    ToolCallResult(false, """{"ok":false}""", commitStatus = RuntimeCommitStatus.UNKNOWN)
                } else {
                    ToolCallResult(true, """{"ok":true}""", reconciledOperations = listOf(OperationResolution(firstOpId, true, RuntimeCommitStatus.COMMITTED)))
                }
        }
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = scriptedModel {
                    when (++round) {
                        1 -> listOf(ModelEvent.ToolCall("c1", "req_op", "{}"), ModelEvent.Completed)
                        2 -> listOf(ModelEvent.ToolCall("c2", "reconcile_op", "{}"), ModelEvent.Completed)
                        else -> listOf(ModelEvent.TextDelta("all-good"), ModelEvent.Completed)
                    }
                },
                toolProviders = listOf(provider),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            ),
        )
        try {
            val s = rt.createSession()
            val live = s.startTurn(TurnInput.text("work"), TurnOptions(), TurnExecutionBinding(requestId = "rec-req")).await()
            val lookup = assertIs<TurnLookup.Finished>(rt.turnOutcomes.resolveRequest(s.id, "rec-req")).outcome
            val retry = s.startTurn(TurnInput.text("work"), TurnOptions(), TurnExecutionBinding(requestId = "rec-req")).await()
            for (c in listOf(live.completion, lookup.completion, retry.completion)) {
                assertEquals(1, c?.requiredTotal); assertEquals(1, c?.requiredSucceeded); assertEquals(0, c?.requiredUnresolved)
            }
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun resolveRequestReturnsFinishedWhenQueuedTurnFinishesMidLookup() = runTest {
        val t0Started = CompletableDeferred<Unit>()
        val releaseT0 = CompletableDeferred<Unit>()
        val secondReadReached = CompletableDeferred<Unit>()
        val t1Finished = CompletableDeferred<Unit>()
        var lookupStarted = false
        var loadCount = 0
        var calls = 0
        val delegate = MemorySessionStore()
        val store = object : SessionStore by delegate {
            override suspend fun loadEvents(treeId: TreeId, streamId: StreamId, afterSeq: Long, turnId: TurnId?, limit: Int?) =
                delegate.loadEvents(treeId, streamId, afterSeq, turnId, limit).also {
                    if (lookupStarted && ++loadCount == 2) {
                        secondReadReached.complete(Unit)
                        t1Finished.await()
                    }
                }
        }
        val rt = DefaultAgentRuntime(
            store,
            RuntimeConfig(
                scriptedModel {
                    if (++calls == 1) { t0Started.complete(Unit); releaseT0.await() }
                    listOf(ModelEvent.TextDelta("out-$calls"), ModelEvent.Completed)
                },
            ),
        )
        try {
            val s = rt.createSession()
            val t0 = s.startTurn(TurnInput.text("t0"))
            t0Started.await()
            val t1 = s.startTurn(TurnInput.text("t1"), TurnOptions(), TurnExecutionBinding(requestId = "q-fin"))
            lookupStarted = true
            val lookupJob = async { rt.turnOutcomes.resolveRequest(s.id, "q-fin") }
            secondReadReached.await()
            releaseT0.complete(Unit)
            assertEquals("out-1", t0.await().finalResponse)
            assertEquals("out-2", t1.await().finalResponse)
            t1Finished.complete(Unit)
            val resolved = assertIs<TurnLookup.Finished>(lookupJob.await()).outcome
            assertEquals("out-2", resolved.finalResponse)
        } finally {
            releaseT0.complete(Unit); t1Finished.complete(Unit)
            rt.shutdown()
        }
    }

    @Test
    fun receiptCommitOnFinalMaxRoundPersistsExactCountsAcrossLiveLookupAndRetry() = runTest {
        val did = DeliveryId("maxround-del-1")
        val provider = object : ToolProvider {
            override val providerId: String = "deliveries"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun listTools() = listOf(
                ToolDescriptor("req_ack", "Ack", """{"type":"object"}""", effectKind = "MUTATING", completionImpact = "REQUIRED_ON_CALL"),
            )
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) =
                ToolCallResult(true, """{"ok":true}""", consumptionReceipts = listOf(ConsumptionReceipt(did, "tok", requireNotNull(context.invocationRef))))
        }
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                modelClient = scriptedModel { listOf(ModelEvent.ToolCall("c1", "req_ack", "{}"), ModelEvent.Completed) },
                toolProviders = listOf(provider),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            ),
        )
        try {
            val s = rt.createSession()
            val treeId = rt.sessionTree.inspect(s.id).treeId
            val ext = rt.scopedExtensions(setOf("deliveries"))
            ext.commit(treeId, ExtensionBatch(OperationId("e"), work = listOf(WorkMutation.Enqueue(did, ExtensionStream("deliveries"), "k", "{}"), WorkMutation.Claim(did, "tok", "w"))))
            val binding = TurnExecutionBinding(requestId = "mr-1", maxRounds = 1)
            val live = s.startTurn(TurnInput.text("go"), TurnOptions(), binding).await()
            val lookup = assertIs<TurnLookup.Finished>(rt.turnOutcomes.resolveRequest(s.id, "mr-1")).outcome
            val retry = s.startTurn(TurnInput.text("go"), TurnOptions(), binding).await()
            assertEquals(TurnStatus.FAILED, live.status)
            for (c in listOf(live.completion, lookup.completion, retry.completion)) {
                assertEquals(1, c?.requiredTotal); assertEquals(1, c?.requiredSucceeded); assertEquals(0, c?.requiredUnresolved)
            }
        } finally {
            rt.shutdown()
        }
    }

    @Test
    fun idempotentRetryDuringAfterTurnReusesLiveHandleUntilDequeue() = runTest {
        val afterTurnEntered = CompletableDeferred<Unit>()
        val releaseAfterTurn = CompletableDeferred<Unit>()
        val hook = object : cc.noharry.agent.session.TurnLifecycleHook {
            override suspend fun afterTurn(sessionId: SessionId, turnId: TurnId, outcome: cc.noharry.agent.session.TurnLifecycleOutcome) {
                afterTurnEntered.complete(Unit)
                releaseAfterTurn.await()
            }
        }
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(scriptedModel { listOf(ModelEvent.TextDelta("done-once"), ModelEvent.Completed) }, turnLifecycleHook = hook),
        )
        try {
            val s = rt.createSession()
            val h1 = s.startTurn(TurnInput.text("work"), TurnOptions(), TurnExecutionBinding(requestId = "req-afterturn"))
            afterTurnEntered.await()
            val h2 = s.startTurn(TurnInput.text("work"), TurnOptions(), TurnExecutionBinding(requestId = "req-afterturn"))
            assertEquals(h1.id, h2.id)
            val replayWait = async { h2.await() }
            kotlinx.coroutines.yield()
            kotlin.test.assertFalse(replayWait.isCompleted, "Retry handle must NOT complete while original turn is still in afterTurn")
            releaseAfterTurn.complete(Unit)
            assertEquals("done-once", h1.await().finalResponse)
            assertEquals("done-once", replayWait.await().finalResponse)
            assertEquals(0, rt.executionSupervisor.resources(s.id).runningTurns)
        } finally {
            releaseAfterTurn.complete(Unit)
            rt.shutdown()
        }
    }

    @Test
    fun promotedWaitingTurnAdmissionRollbackDequeuesBeforeHandleCompletes() = runTest {
        val turnAStarted = CompletableDeferred<Unit>()
        val releaseTurnA = CompletableDeferred<Unit>()
        val turnBAdmitEntered = CompletableDeferred<Unit>()
        val releaseTurnBAdmit = CompletableDeferred<Unit>()
        val turnBHandle = CompletableDeferred<TurnHandle>()
        val hook = object : cc.noharry.agent.session.TurnLifecycleHook {
            override suspend fun onTurnAdmitted(sessionId: SessionId, handle: TurnHandle) {
                if (handle.id.value.contains("req-b")) {
                    turnBHandle.complete(handle)
                    turnBAdmitEntered.complete(Unit)
                    releaseTurnBAdmit.await()
                }
            }
        }
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                scriptedModel { req ->
                    val txt = req.messages.lastOrNull()?.content.orEmpty()
                    if ("turn-a" in txt) { turnAStarted.complete(Unit); releaseTurnA.await(); listOf(ModelEvent.TextDelta("a-ok"), ModelEvent.Completed) }
                    else listOf(ModelEvent.TextDelta("b-ok"), ModelEvent.Completed)
                },
                turnLifecycleHook = hook,
            ),
        )
        try {
            val s = rt.createSession()
            val hA = s.startTurn(TurnInput.text("turn-a"), TurnOptions(), TurnExecutionBinding(requestId = "req-a"))
            turnAStarted.await()
            val startB = async { s.startTurn(TurnInput.text("turn-b"), TurnOptions(turnId = "t-req-b"), TurnExecutionBinding(requestId = "req-b")) }
            turnBAdmitEntered.await()
            releaseTurnA.complete(Unit)
            assertEquals("a-ok", hA.await().finalResponse)
            // Turn B is now promoted into q.running while suspended inside onTurnAdmitted.
            turnBHandle.await().interrupt()
            releaseTurnBAdmit.complete(Unit)
            val hB = startB.await()
            assertEquals(TurnStatus.INTERRUPTED, hB.await().status)
            assertEquals(0, rt.executionSupervisor.resources(s.id).runningTurns)
            assertIs<TurnLookup.NotStarted>(rt.turnOutcomes.resolveRequest(s.id, "req-b"))
            val retryB = s.startTurn(TurnInput.text("turn-b"), TurnOptions(), TurnExecutionBinding(requestId = "req-b"))
            assertEquals("b-ok", retryB.await().finalResponse)
        } finally {
            releaseTurnA.complete(Unit); releaseTurnBAdmit.complete(Unit); rt.shutdown()
        }
    }

    @Test
    fun unexpectedFailureStillCompletesHandleWhenTerminalSummaryLookupFails() = runTest {
        var failSummary = false
        val base = MemorySessionStore()
        val flaky = object : SessionStore by base {
            override suspend fun getSummary(sessionId: SessionId, includeDeleted: Boolean) =
                if (failSummary) throw IllegalStateException("summary read failed") else base.getSummary(sessionId, includeDeleted)
        }
        val hook = object : cc.noharry.agent.session.TurnLifecycleHook {
            override suspend fun beforeTurn(sessionId: SessionId, turnId: TurnId, interactive: Boolean) {
                failSummary = true
                throw IllegalStateException("beforeTurn exploded")
            }
        }
        val rt = DefaultAgentRuntime(flaky, RuntimeConfig(scriptedModel { listOf(ModelEvent.TextDelta("ok"), ModelEvent.Completed) }, turnLifecycleHook = hook))
        try {
            val s = rt.createSession()
            val handle = s.startTurn(TurnInput.text("boom"))
            val result = handle.await()
            assertEquals(TurnStatus.FAILED, result.status)
            assertEquals("TURN_INTERNAL_ERROR", result.error?.code)
        } finally {
            failSummary = false
            rt.shutdown()
        }
    }

    @Test
    fun interruptedTurnWithSucceededRequiredOpPersistsPartialOutcomeMatchingLiveResult() = runTest {
        val holdSecond = CompletableDeferred<Unit>()
        val secondStarted = CompletableDeferred<Unit>()
        var round = 0
        val provider = object : ToolProvider {
            override val providerId: String = "req"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(2)
            override suspend fun listTools() = listOf(
                ToolDescriptor("op1", "Op1", """{"type":"object"}""", effectKind = "MUTATING", completionImpact = "REQUIRED_ON_CALL"),
                ToolDescriptor("op2", "Op2", """{"type":"object"}""", effectKind = "MUTATING", completionImpact = "REQUIRED_ON_CALL"),
            )
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult =
                if (toolName == "op1") ToolCallResult(true, """{"ok":true}""", commitStatus = RuntimeCommitStatus.COMMITTED)
                else { secondStarted.complete(Unit); holdSecond.await(); ToolCallResult(true, """{"ok":true}""") }
        }
        val rt = DefaultAgentRuntime(
            MemorySessionStore(),
            RuntimeConfig(
                scriptedModel {
                    when (++round) {
                        1 -> listOf(ModelEvent.ToolCall("c1", "op1", "{}"), ModelEvent.Completed)
                        2 -> listOf(ModelEvent.ToolCall("c2", "op2", "{}"), ModelEvent.Completed)
                        else -> listOf(ModelEvent.TextDelta("done"), ModelEvent.Completed)
                    }
                },
                toolProviders = listOf(provider),
                defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL,
            ),
        )
        try {
            val s = rt.createSession()
            val handle = s.startTurn(TurnInput.text("go"), TurnOptions(), TurnExecutionBinding(requestId = "req-partial"))
            secondStarted.await()
            handle.interrupt()
            val live = handle.await()
            assertEquals(TurnStatus.INTERRUPTED, live.status)
            assertEquals(cc.noharry.agent.spi.reliability.RuntimeCompletionOutcome.PARTIAL, live.completion?.outcome)
            val lookedUp = assertIs<TurnLookup.Finished>(rt.turnOutcomes.resolveRequest(s.id, "req-partial")).outcome
            assertEquals(cc.noharry.agent.spi.reliability.RuntimeCompletionOutcome.PARTIAL, lookedUp.completion?.outcome)
            assertEquals(live.completion?.requiredTotal, lookedUp.completion?.requiredTotal)
            assertEquals(live.completion?.requiredSucceeded, lookedUp.completion?.requiredSucceeded)
        } finally {
            holdSecond.complete(Unit)
            rt.shutdown()
        }
    }

    private suspend fun seedLegacyForkWithoutThroughSeq(store: SessionStore, treeId: TreeId, sid: SessionId, legacyTid: TurnId) {
        store.createTree(CreateTreeRequest(treeId, sid, createdAtEpochMillis = 1L))
        val lease = assertIs<AcquireResult.Acquired>(store.acquire(treeId)).lease
        store.commit(
            treeId,
            SessionChange(
                OperationId("legacy-fork"), "d-fork", WriteAuthority.TreeOwner(treeId, lease.epoch),
                events = listOf(
                    PendingEvent(StreamId.forSession(sid), "v2.session.created", "{}", null, null, 1L),
                    PendingEvent(StreamId.forSession(sid), "v2.session.forked", """{"sourceSessionId":"s-src"}""", null, null, 1L),
                    PendingEvent(StreamId.forSession(sid), "v2.turn.started", """{"turnId":"${legacyTid.value}","spanId":"sp1","inputText":"old"}""", legacyTid, "sp1", 1L),
                    PendingEvent(StreamId.forSession(sid), "v2.turn.finished", """{"turnId":"${legacyTid.value}","spanId":"sp1","status":"COMPLETED","finalResponse":"old-ans"}""", legacyTid, "sp1", 1L),
                ),
                committedAtEpochMillis = 1L,
            ),
        )
        lease.release()
    }

    private fun scriptedModel(responder: suspend (ModelRequest) -> List<ModelEvent>): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(8)
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { responder(request).forEach { emit(it) } }
    }

    private class HookSessionStore(
        private val delegate: SessionStore,
        private val afterCommit: suspend (SessionChange, CommitResult) -> Unit,
    ) : SessionStore by delegate {
        override suspend fun commit(treeId: TreeId, change: SessionChange): CommitResult {
            val res = delegate.commit(treeId, change)
            afterCommit(change, res)
            return res
        }
    }
}
