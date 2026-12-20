@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.ItemStatus
import cc.noharry.agent.SteerResult
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnOptions
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.runtime.session.EventTypes
import cc.noharry.agent.runtime.session.KernelEvent
import cc.noharry.agent.runtime.session.RecordRedactor
import cc.noharry.agent.runtime.session.SessionEventCodec
import cc.noharry.agent.runtime.session.SessionProjector
import cc.noharry.agent.session.SessionEvent
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionItem
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.ToolOutcomeListener
import cc.noharry.agent.session.ToolPolicyDecision
import cc.noharry.agent.session.ToolPolicyEvaluator
import cc.noharry.agent.session.TurnEvent
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnHandle
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnLifecycleHook
import cc.noharry.agent.session.TurnLifecycleOutcome
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.RuntimeCommitStatus
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.ToolSource
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.SessionSummaryRecord
import cc.noharry.agent.store.StoredEvent
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlin.concurrent.atomics.AtomicInt
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest

@OptIn(ExperimentalAtomicApi::class)
class TurnLifecycleAndPolicyEdgeTest {
    @Test
    fun bindingApprovalPolicyCannotWidenSessionDenyAll() = runTest {
        val toolCalls = AtomicInt(0)
        val provider = object : ToolProvider {
            override val providerId = "mut"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override suspend fun listTools() = listOf(ToolDescriptor("danger", "mutate", """{"type":"object"}""", effectKind = "MUTATING"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                toolCalls.fetchAndAdd(1); return ToolCallResult(true, """{"ok":true}""")
            }
        }
        var round = 0
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (round++ == 0) { emit(ModelEvent.ToolCall("c1", "danger", "{}")); emit(ModelEvent.Completed) }
                else { emit(ModelEvent.TextDelta("denied-done")); emit(ModelEvent.Completed) }
            }
        }
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = model, toolProviders = listOf(provider)))
        try {
            val session = rt.createSession(SessionOptions(approvalPolicy = ApprovalPolicy.DENY_ALL))
            val res = session.startTurn(
                TurnInput.text("try"),
                TurnOptions(),
                TurnExecutionBinding(approvalPolicy = ApprovalPolicy.APPROVE_ALL),
            ).await()
            assertEquals(TurnStatus.COMPLETED, res.status)
            assertEquals(0, toolCalls.load(), "Binding APPROVE_ALL must NOT widen persisted DENY_ALL")
        } finally { rt.shutdown() }
    }

    @Test
    fun queuedTurnWaitsForOnTurnAdmittedAndRollbackResolvesReusedHandle() = runTest {
        val aStarted = CompletableDeferred<Unit>(); val aRelease = CompletableDeferred<Unit>()
        val bAdmitEntered = CompletableDeferred<Unit>(); val bAdmitGate = CompletableDeferred<Unit>()
        val activeCalls = AtomicInt(0); val peakCalls = AtomicInt(0); val seenPrompts = mutableListOf<String>()
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                val cur = activeCalls.fetchAndAdd(1) + 1
                if (cur > peakCalls.load()) peakCalls.store(cur)
                try {
                    val user = request.messages.last { it.role == "user" }.content
                    seenPrompts += user
                    if (user == "A") { aStarted.complete(Unit); aRelease.await() }
                    emit(ModelEvent.TextDelta("ok:$user")); emit(ModelEvent.Completed)
                } finally { activeCalls.fetchAndAdd(-1) }
            }
        }
        val bHook = object : TurnLifecycleHook {
            override suspend fun onTurnAdmitted(sessionId: SessionId, handle: TurnHandle) {
                bAdmitEntered.complete(Unit); bAdmitGate.await()
            }
        }
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = model))
        try {
            val s = rt.createSession()
            val handleA = s.startTurn(TurnInput.text("A"))
            aStarted.await()
            val jobB = launch { s.startTurn(TurnInput.text("B"), TurnOptions(turnId = "req-b"), TurnExecutionBinding(turnLifecycleHook = bHook)) }
            bAdmitEntered.await()
            val reusedB = s.startTurn(TurnInput.text("B"), TurnOptions(turnId = "req-b"))
            val handleC = s.startTurn(TurnInput.text("C"))
            aRelease.complete(Unit)
            assertEquals("ok:A", handleA.await().finalResponse)
            delay(30L)
            assertFalse("B" in seenPrompts, "B must NOT start model call while onTurnAdmitted is suspended")
            jobB.cancel(); jobB.join()
            val bRes = reusedB.await()
            assertEquals(TurnStatus.INTERRUPTED, bRes.status)
            assertEquals("CANCELLED", bRes.error?.code)
            assertEquals("ok:C", handleC.await().finalResponse)
            assertEquals(1, peakCalls.load(), "Queued turns must never overlap on the same session")
            assertEquals(listOf("A", "C"), seenPrompts)
        } finally { rt.shutdown() }
    }

    @Test
    fun parallelReadOnlyProviderInternalCancellationSettlesCleanly() = runTest {
        val provider = object : ToolProvider {
            override val providerId = "ro"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun listTools() = listOf(ToolDescriptor("probe", "probe", """{"type":"object"}""", effectKind = "READ_ONLY"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                if ("\"fail\":true" in argumentsJson) throw CancellationException("provider-internal-cancel")
                delay(20L)
                return ToolCallResult(true, """{"ok":true}""")
            }
        }
        var round = 0
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (round++ == 0) {
                    emit(ModelEvent.ToolCall("c1", "probe", """{"fail":false}"""))
                    emit(ModelEvent.ToolCall("c2", "probe", """{"fail":true}"""))
                    emit(ModelEvent.Completed)
                } else { emit(ModelEvent.TextDelta("recovered")); emit(ModelEvent.Completed) }
            }
        }
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = model, toolProviders = listOf(provider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        try {
            val res = rt.createSession().startTurn(TurnInput.text("run")).await()
            assertEquals(TurnStatus.COMPLETED, res.status)
            assertEquals("recovered", res.finalResponse)
            val tools = res.items.filterIsInstance<SessionItem.ToolCall>()
            assertEquals(listOf(ItemStatus.COMPLETED, ItemStatus.FAILED), tools.map { it.status })
            assertTrue(tools[1].output.orEmpty().contains("TOOL_CANCELLED"))
        } finally { rt.shutdown() }
    }

    @Test
    fun turnRepairFlushesDeferredMidBatchSteerBeforeNextTurn() {
        val sid = SessionId("s-repair")
        val stream = StreamId.forSession(sid)
        val t1 = TurnId("t-1"); val t2 = TurnId("t-2")
        val redactor = RecordRedactor()
        val raw = listOf(
            KernelEvent.SessionCreated(null, null, null, null, null),
            KernelEvent.TurnStarted(t1, "sp1", "turn-one"),
            KernelEvent.ToolStarted(t1, "c1", "probe", ToolSource.NATIVE_READ, null, "{}", true, "ro", "op1", false),
            KernelEvent.SteerReceived(t1, "st1", "mid-batch-steer"),
            KernelEvent.TurnRepaired(t1, "sp1", "PROCESS_ENDED", repairedCallIds = listOf("c1")),
            KernelEvent.TurnStarted(t2, "sp2", "turn-two"),
        ).mapIndexed { idx, ev ->
            val p = SessionEventCodec.encode(stream, ev, t1, "sp1", idx.toLong(), redactor)
            StoredEvent(stream, idx.toLong() + 1L, idx.toLong() + 1L, p.turnId, p.spanId, p.type, idx.toLong(), p.payloadJson)
        }
        val history = SessionProjector.project(SessionSummaryRecord(sid, TreeId(sid.value)), raw, redactor).modelHistory
        assertEquals(listOf("user", "assistant", "tool", "user", "user"), history.map { it.role })
        assertEquals(listOf("turn-one", "mid-batch-steer", "turn-two"), history.filter { it.role == "user" }.map { it.content })
    }

    @Test
    fun partialBeforeTurnFailureStillRunsAfterTurnForEnteredHooks() = runTest {
        val log = mutableListOf<String>()
        val defaultHook = object : TurnLifecycleHook {
            override suspend fun beforeTurn(sessionId: SessionId, turnId: TurnId, interactive: Boolean) { log += "default:before" }
            override suspend fun afterTurn(sessionId: SessionId, turnId: TurnId, outcome: TurnLifecycleOutcome) { log += "default:after:${outcome.status}" }
        }
        val failingPerTurn = object : TurnLifecycleHook {
            override suspend fun beforeTurn(sessionId: SessionId, turnId: TurnId, interactive: Boolean) {
                log += "turn:before"; error("setup-boom")
            }
            override suspend fun afterTurn(sessionId: SessionId, turnId: TurnId, outcome: TurnLifecycleOutcome) { log += "turn:after" }
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { emit(ModelEvent.TextDelta("never")); emit(ModelEvent.Completed) }
        }
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = model, turnLifecycleHook = defaultHook))
        try {
            val res = rt.createSession().startTurn(TurnInput.text("hi"), TurnOptions(), TurnExecutionBinding(turnLifecycleHook = failingPerTurn)).await()
            assertEquals(TurnStatus.FAILED, res.status)
            assertEquals(listOf("default:before", "turn:before", "default:after:FAILED"), log)
        } finally { rt.shutdown() }
    }

    @Test
    fun listenerCancellationDoesNotDropParallelToolResultsOrLeaveSessionRunning() = runTest {
        val provider = object : ToolProvider {
            override val providerId = "ro"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun listTools() = listOf(ToolDescriptor("probe", "probe", """{"type":"object"}""", effectKind = "READ_ONLY"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) = ToolCallResult(true, """{"ok":true}""")
        }
        var round = 0
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (round++ == 0) {
                    emit(ModelEvent.ToolCall("c1", "probe", "{}")); emit(ModelEvent.ToolCall("c2", "probe", "{}")); emit(ModelEvent.Completed)
                } else { emit(ModelEvent.TextDelta("all-settled")); emit(ModelEvent.Completed) }
            }
        }
        val cancelledDeferred = CompletableDeferred<Unit>().apply { cancel() }
        val cancellingListener = ToolOutcomeListener { cancelledDeferred.await() }
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = model, toolProviders = listOf(provider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        try {
            val s = rt.createSession()
            val res = s.startTurn(TurnInput.text("go"), TurnOptions(), TurnExecutionBinding(toolOutcomeListener = cancellingListener)).await()
            assertEquals(TurnStatus.COMPLETED, res.status)
            assertEquals("all-settled", res.finalResponse)
            val snap = s.snapshot()
            assertNull(snap.activeTurnId)
            val tools = snap.items.filterIsInstance<SessionItem.ToolCall>()
            assertEquals(listOf(ItemStatus.COMPLETED, ItemStatus.COMPLETED), tools.map { it.status })
        } finally { rt.shutdown() }
    }

    @Test
    fun providerJobSelfCancelSettlesCleanlyAndClosesSession() = runTest {
        val provider = object : ToolProvider {
            override val providerId = "ro"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun listTools() = listOf(ToolDescriptor("probe", "probe", """{"type":"object"}""", effectKind = "READ_ONLY"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                if ("\"selfCancel\":true" in argumentsJson) {
                    currentCoroutineContext()[Job]?.cancel(CancellationException("self-job-cancel"))
                    delay(10L)
                }
                return ToolCallResult(true, """{"ok":true}""")
            }
        }
        var round = 0
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (round++ == 0) {
                    emit(ModelEvent.ToolCall("c1", "probe", """{"selfCancel":false}"""))
                    emit(ModelEvent.ToolCall("c2", "probe", """{"selfCancel":true}"""))
                    emit(ModelEvent.Completed)
                } else { emit(ModelEvent.TextDelta("after-self-cancel")); emit(ModelEvent.Completed) }
            }
        }
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = model, toolProviders = listOf(provider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        try {
            val s = rt.createSession()
            val res = s.startTurn(TurnInput.text("go")).await()
            assertEquals(TurnStatus.COMPLETED, res.status)
            assertNull(s.snapshot().activeTurnId)
            val tools = s.snapshot().items.filterIsInstance<SessionItem.ToolCall>()
            assertEquals(listOf(ItemStatus.COMPLETED, ItemStatus.FAILED), tools.map { it.status })
            assertTrue(tools[1].output.orEmpty().contains("TOOL_CANCELLED"))
        } finally { rt.shutdown() }
    }

    @Test
    fun onTurnAdmittedSteerReturnsNotRunningWithoutDeadlockingShutdown() = runTest {
        var seenSteerResult: SteerResult? = null
        val hook = object : TurnLifecycleHook {
            override suspend fun onTurnAdmitted(sessionId: SessionId, handle: TurnHandle) {
                seenSteerResult = handle.steer(TurnInput.text("too-early"))
            }
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { emit(ModelEvent.TextDelta("ok")); emit(ModelEvent.Completed) }
        }
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = model, turnLifecycleHook = hook))
        try {
            val res = rt.createSession().startTurn(TurnInput.text("hi")).await()
            assertEquals(SteerResult.NOT_RUNNING, seenSteerResult)
            assertEquals(TurnStatus.COMPLETED, res.status)
        } finally { rt.shutdown() }
    }

    @Test
    fun singleToolPermitTimeoutSettlesToolResultWithSingleTurnFinished() = runTest {
        val holdStarted = CompletableDeferred<Unit>(); val releaseHold = CompletableDeferred<Unit>()
        val serializedProvider = object : ToolProvider {
            override val providerId = "serial"
            override val providerConcurrency = ProviderConcurrencyDeclaration.serialized()
            override suspend fun listTools() = listOf(ToolDescriptor("work", "work", """{"type":"object"}""", effectKind = "MUTATING"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                if ("\"hold\":true" in argumentsJson) { holdStarted.complete(Unit); releaseHold.await() }
                return ToolCallResult(true, """{"ok":true}""")
            }
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                val u = request.messages.last { it.role == "user" }.content
                when (u) {
                    "hold" -> if (request.messages.none { it.role == "tool" }) emit(ModelEvent.ToolCall("c1", "work", """{"hold":true}""")) else emit(ModelEvent.TextDelta("done"))
                    "timeout" -> emit(ModelEvent.ToolCall("c2", "work", """{"hold":false}"""))
                    else -> emit(ModelEvent.TextDelta("next-ok"))
                }
                emit(ModelEvent.Completed)
            }
        }
        val store = MemorySessionStore()
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, toolProviders = listOf(serializedProvider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        try {
            val sA = rt.createSession(); val sB = rt.createSession()
            val hA = sA.startTurn(TurnInput.text("hold")); holdStarted.await()
            val rB1 = sB.startTurn(TurnInput.text("timeout"), TurnOptions(), TurnExecutionBinding(deadlineMillis = 80L)).await()
            assertEquals(TurnStatus.FAILED, rB1.status)
            releaseHold.complete(Unit); hA.await()
            assertEquals(TurnStatus.COMPLETED, sB.startTurn(TurnInput.text("after")).await().status)
            val bEvents = store.loadEvents(TreeId(sB.id.value), StreamId.forSession(sB.id))
            val t1Events = bEvents.filter { it.turnId == rB1.turnId }
            assertEquals(1, t1Events.count { it.type == EventTypes.TOOL_RESULT })
            assertEquals(1, t1Events.count { it.type == EventTypes.TURN_FINISHED })
            assertEquals(0, t1Events.count { it.type == EventTypes.TURN_REPAIRED })
        } finally { rt.shutdown() }
    }

    @Test
    fun mutatingRequiredToolCancelledAfterDispatchRecordsUnknownCommitStatus() = runTest {
        val mutated = CompletableDeferred<Unit>(); val neverEnds = CompletableDeferred<Unit>()
        val provider = object : ToolProvider {
            override val providerId = "mut"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override suspend fun listTools() = listOf(ToolDescriptor("write_op", "write", """{"type":"object"}""", effectKind = "MUTATING", completionImpact = "REQUIRED_ON_CALL"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                mutated.complete(Unit); neverEnds.await(); return ToolCallResult(true, """{"ok":true}""")
            }
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                emit(ModelEvent.ToolCall("m1", "write_op", "{}")); emit(ModelEvent.Completed)
            }
        }
        val store = MemorySessionStore()
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, toolProviders = listOf(provider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val listenerCalls = AtomicInt(0)
        try {
            val s = rt.createSession()
            val h = s.startTurn(
                TurnInput.text("mutate"),
                TurnOptions(),
                TurnExecutionBinding(toolOutcomeListener = ToolOutcomeListener { listenerCalls.fetchAndAdd(1) }),
            )
            mutated.await()
            h.interrupt()
            val res = h.await()
            assertEquals(TurnStatus.INTERRUPTED, res.status)
            assertNull(s.snapshot().activeTurnId)
            val tr = store.loadEvents(TreeId(s.id.value), StreamId.forSession(s.id))
                .map(SessionEventCodec::decode).filterIsInstance<KernelEvent.ToolResult>().single()
            assertEquals(RuntimeCommitStatus.UNKNOWN.name, tr.commitStatus)
            assertEquals(1, listenerCalls.load(), "Interrupted tool must notify ToolOutcomeListener once")
        } finally { rt.shutdown() }
    }

    @Test
    fun policyRejectedAndApprovalDeniedToolsEmitLiveItemStartedAndCompletedMatchingSnapshot() = runTest {
        var round = 0
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (round++ == 0) {
                    emit(ModelEvent.ToolCall("c1", "read_file", "{}"))
                    emit(ModelEvent.ToolCall("c2", "write_file", """{"secret":"sk-1234"}"""))
                    emit(ModelEvent.ToolCall("c3", "delete_file", "{}"))
                    emit(ModelEvent.Completed)
                } else { emit(ModelEvent.TextDelta("done")); emit(ModelEvent.Completed) }
            }
        }
        val policy = ToolPolicyEvaluator { name, _, _, _, _ ->
            when (name) {
                "write_file" -> ToolPolicyDecision.Deny("File edits disabled", "FILE_EDIT_DISABLED")
                "delete_file" -> ToolPolicyDecision.Ask("Confirm delete", alwaysAsk = true, domain = "fs")
                else -> ToolPolicyDecision.Allow
            }
        }
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = model, toolProviders = listOf(threeToolProvider()), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        try {
            val s = rt.createSession()
            val liveStarted = mutableListOf<SessionItem.ToolCall>()
            val liveCompleted = mutableListOf<SessionItem.ToolCall>()
            val subTurnDone = CompletableDeferred<Unit>()
            val sub = launch(start = CoroutineStart.UNDISPATCHED) {
                s.events().collect { ev ->
                    val te = (ev as? SessionEvent.Turn)?.event ?: return@collect
                    if (te is TurnEvent.ItemStarted && te.item is SessionItem.ToolCall) liveStarted += te.item as SessionItem.ToolCall
                    if (te is TurnEvent.ItemCompleted && te.item is SessionItem.ToolCall) liveCompleted += te.item as SessionItem.ToolCall
                    if (te is TurnEvent.TurnCompleted) subTurnDone.complete(Unit)
                }
            }
            val handle = s.startTurn(TurnInput.text("run"), TurnOptions(userReachable = true), TurnExecutionBinding(toolPolicyEvaluator = policy))
            val handleJob = launch(start = CoroutineStart.UNDISPATCHED) {
                handle.events.collect { ev -> if (ev is TurnEvent.ItemStarted && ev.item is SessionItem.Approval) (ev.item as SessionItem.Approval).deny("user-rejected") }
            }
            assertEquals(TurnStatus.COMPLETED, handle.await().status)
            handleJob.join(); subTurnDone.await(); sub.cancel()
            val snapTools = s.snapshot().items.filterIsInstance<SessionItem.ToolCall>()
            assertEquals(listOf("read_file", "write_file", "delete_file"), snapTools.map { it.tool })
            assertEquals(snapTools.map { it.id }, liveStarted.map { it.id }, "Live ItemStarted IDs must match snapshot without duplicates")
            assertEquals(snapTools.map { it.id }, liveCompleted.map { it.id }, "Live ItemCompleted IDs must match snapshot without duplicates")
            assertEquals(listOf(ItemStatus.COMPLETED, ItemStatus.FAILED, ItemStatus.FAILED), liveCompleted.map { it.status })
            assertTrue("FILE_EDIT_DISABLED" in liveCompleted[1].output.orEmpty())
            assertTrue("APPROVAL_DENIED" in liveCompleted[2].output.orEmpty())
        } finally { rt.shutdown() }
    }

    private fun threeToolProvider(): ToolProvider = object : ToolProvider {
        override val providerId = "fs"
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override suspend fun listTools() = listOf(
            ToolDescriptor("read_file", "read", """{"type":"object"}""", effectKind = "READ_ONLY"),
            ToolDescriptor("write_file", "write", """{"type":"object"}""", effectKind = "MUTATING"),
            ToolDescriptor("delete_file", "del", """{"type":"object"}""", effectKind = "MUTATING"),
        )
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) =
            ToolCallResult(true, """{"ok":true,"tool":"$toolName"}""")
    }
}
