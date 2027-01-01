@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.execution

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.TurnInput
import cc.noharry.agent.appserver.core.AppServer
import cc.noharry.agent.appserver.core.AppServerConfig
import cc.noharry.agent.appserver.core.ConnectionCeiling
import cc.noharry.agent.appserver.core.PermissionIntersector
import cc.noharry.agent.appserver.core.ProfilePermissionPolicy
import cc.noharry.agent.appserver.core.TurnPermissionPolicy
import cc.noharry.agent.model.WireModelClientFactory
import cc.noharry.agent.kit.board.BoardMemberState
import cc.noharry.agent.kit.board.BoardMutationResult
import cc.noharry.agent.kit.board.BoardService
import cc.noharry.agent.kit.subagent.AgentHostProfileCeiling
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.subagent.AgentProfileLoader
import cc.noharry.agent.kit.swarm.SwarmCoordinator
import cc.noharry.agent.kit.swarm.SwarmMemberSpec
import cc.noharry.agent.kit.swarm.SwarmToolProvider
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.CloseResult
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.SessionTree
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.SessionChange
import cc.noharry.agent.store.SessionStore
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.file.engine.FlogSessionStore
import cc.noharry.agent.store.file.platform.FlogConfig
import java.io.File
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull

/** Targeted regression tests for all 6 Phase 2 final-signoff findings (4 P1 + 2 P2). */
class ChildExecutionRound5RegressionTest {
    @Test
    fun wildcardMatchingAndIntersectionEnforceSeparateProviderAndDescriptorBounds() {
        val fsWildcard = PermissionIntersector.intersect(
            ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL),
            turn = TurnPermissionPolicy(allowedTools = setOf("fs__*")),
        )
        assertTrue(PermissionIntersector.isToolPermitted(fsWildcard, "read_file", "fs"))
        assertFalse(PermissionIntersector.isToolPermitted(fsWildcard, "read_file", "fs__other"), "fs__* must NOT match provider fs__other")
        assertFalse(PermissionIntersector.isToolPermitted(fsWildcard, "fs__read_file", "other"), "fs__* must NOT match literal descriptor on provider other")
        assertEquals(setOf("fs__read_file"), PermissionIntersector.intersectToolAllowLists(setOf("fs__*"), setOf("read_file")))
        assertEquals(setOf("readers__read*"), PermissionIntersector.intersectToolAllowLists(setOf("read*"), setOf("readers__*")))
        assertEquals(emptySet<String>(), PermissionIntersector.intersectToolAllowLists(setOf("fs__read*"), setOf("fs__write*")))
    }

    @Test
    fun standaloneWildcardAllowlistAndDenylistEnforcedWithoutBypassingDenyAll() = withDiskScope("p2r5-sw-") { dir, scope ->
        val fsReads = AtomicInteger(0); val otherReads = AtomicInteger(0); val deletes = AtomicInteger(0)
        val pFs = singleTool("fs", "read_file", "READ_ONLY") { fsReads.incrementAndGet(); ToolCallResult(true, """{"ok":true}""") }
        val pOther = singleTool("other", "read_file", "READ_ONLY") { otherReads.incrementAndGet(); ToolCallResult(true, """{"ok":true}""") }
        val pDel = singleTool("fs", "delete_file", "MUTATING") { deletes.incrementAndGet(); ToolCallResult(true, """{"ok":true}""") }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                when (request.messages.count { it.role == "tool" }) {
                    0 -> emit(ModelEvent.ToolCall("c1", "fs__read_file", "{}"))
                    1 -> emit(ModelEvent.ToolCall("c2", "other__read_file", "{}"))
                    2 -> emit(ModelEvent.ToolCall("c3", "delete_file", "{}"))
                    else -> emit(ModelEvent.TextDelta("done"))
                }
                emit(ModelEvent.Completed)
            }
        }
        val store = openFlog(dir)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, toolProviders = listOf(pFs, pOther, pDel), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val policy = AgentProfileLoader.resolveProfile(
                AgentPreset.WORKER,
                hostCeiling = AgentHostProfileCeiling(allowedTools = setOf("fs__*"), deniedTools = setOf("delete_*"), restrictToAllowedTools = true),
            )
            val a = exec.launchAssignment(AssignmentSpec(OperationId("op-sw"), root.id, ExecutionMode.ONE_SHOT, "w", preset = AgentPreset.WORKER, brief = "b", policy = policy))
            assertEquals(AssignmentResultStatus.SUCCEEDED, exec.awaitAssignment(TreeId(root.id.value), a.assignmentId, 5_000L)?.status)
            assertEquals(1, fsReads.get(), "fs__read_file must run under standalone fs__*")
            assertEquals(0, otherReads.get(), "other__read_file must be blocked under standalone fs__*")
            assertEquals(0, deletes.get(), "delete_file must be blocked under standalone delete_* deny")
        } finally { exec.shutdown(); rt.shutdown(); store.close() }
    }

    @Test
    fun recoveryListenerCanAwaitAnotherRecoveredAssignmentWithoutDeadlock() = withDiskScope("p2r5-awaitb-") { dir, scope ->
        val store1 = openFlog(dir)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = simpleModel("done"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope)
        val (tid, idB) = try {
            val root = rt1.createSession(SessionOptions(title = "root"))
            val a = exec1.launchAssignment(AssignmentSpec(OperationId("op-a"), root.id, ExecutionMode.ONE_SHOT, "a", brief = "a", autoLaunch = false))
            val b = exec1.launchAssignment(AssignmentSpec(OperationId("op-b"), root.id, ExecutionMode.ONE_SHOT, "b", brief = "b", autoLaunch = false))
            rt1.openSession(SessionId(a.childSessionId)).startTurn(TurnInput.text("a"), binding = TurnExecutionBinding(requestId = ExecutionRecovery.defaultRequestId(a.assignmentId, "a1"))).await()
            TreeId(root.id.value) to b.assignmentId
        } finally { exec1.shutdown(); rt1.shutdown(); store1.close() }

        val store2 = openFlog(dir)
        val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = simpleModel("b-done"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val awaitedB = CompletableDeferred<AssignmentResultStatus?>()
        lateinit var exec2: ChildExecutionService
        exec2 = ChildExecutionService(rt2, scope, listener = object : ExecutionEventListener {
            override suspend fun onResultSettled(treeId: TreeId, record: AssignmentRecord, result: AssignmentResult) {
                if (record.handle == "a") awaitedB.complete(exec2.awaitAssignment(treeId, idB, timeoutMillis = 5_000L)?.status)
            }
        })
        try {
            withTimeout(5_000L) { exec2.recoverTree(tid) }
            assertEquals(AssignmentResultStatus.SUCCEEDED, withTimeout(5_000L) { awaitedB.await() })
        } finally { exec2.shutdown(); rt2.shutdown(); store2.close() }
    }

    @Test
    fun swarmRecoveryHandlesNotStartedWakeWhenAttemptAlreadySettledInRing2() = withDiskScope("p2r5-settled-wake-") { dir, scope ->
        val store1 = openFlog(dir)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = simpleModel("init-ok"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope)
        val board1 = newBoard(store1, rt1)
        val coord1 = SwarmCoordinator(rt1, exec1, board1, scope)
        val (tid, mid) = try {
            val root = rt1.createSession(SessionOptions(title = "root"))
            val t = TreeId(root.id.value)
            val m = coord1.addMember(t, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "init"))
            awaitCondition { board1.snapshot(t).members[m.memberId]?.state == BoardMemberState.PARKED }
            val rec = requireNotNull(board1.snapshot(t).members[m.memberId])
            val post = board1.postMessage(t, "coordinator", "@w1 wake", fromName = "coordinator") as BoardMutationResult.Applied
            val wakeId = "wake:${rec.memberId}:${rec.generation}"
            board1.reserveWake(t, wakeId, rec.memberId, rec.generation, rec.parkedSinceSeq ?: 0L, post.assignedSeq, listOf(post.assignedSeq), post.headSeq)
            // Simulate provider-init interruption: Ring-2 settled g1 as INTERRUPTED while Ring-1 never wrote TurnStarted.
            val aid = requireNotNull(m.assignmentId)
            val ext = rt1.scopedExtensions(setOf(ExecutionNamespaces.EXECUTION))
            val settled = AssignmentResult(aid, "g${rec.generation}", rec.sessionId, status = AssignmentResultStatus.INTERRUPTED, errorCode = "INTERRUPTED", settledAtEpochMillis = 100L)
            val payload = ExecutionProjection.json.encodeToString(AssignmentSettledPayload.serializer(), AssignmentSettledPayload(settled, "del:$aid:g${rec.generation}"))
            ext.commit(t, ExtensionBatch(OperationId("exec:settle:$aid:g${rec.generation}"), events = listOf(ExtensionWrite(ExecutionNamespaces.STREAM, ExecutionNamespaces.EXECUTION, ExecutionNamespaces.EVENT_ASSIGNMENT_SETTLED, payload))))
            t to m.memberId
        } finally { coord1.shutdown(); exec1.shutdown(); rt1.shutdown(); store1.close() }

        val store2 = openFlog(dir)
        val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = simpleModel("ok"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec2 = ChildExecutionService(rt2, scope)
        val board2 = newBoard(store2, rt2)
        val coord2 = SwarmCoordinator(rt2, exec2, board2, scope)
        try {
            coord2.recoverTree(tid)
            assertTrue(board2.snapshot(tid).pendingWakes().isEmpty(), "Pending wake whose Ring-2 attempt already settled must settle cleanly without throwing")
            assertEquals(BoardMemberState.PARKED, board2.snapshot(tid).members[mid]?.state)
        } finally { coord2.shutdown(); exec2.shutdown(); rt2.shutdown(); store2.close() }
    }

    @Test
    fun failedCancelOverlappingNaturalCompletionResumesSettlementAndCallbackOnce() = withDiskScope("p2r5-overlap-") { dir, scope ->
        val turnEntered = CompletableDeferred<Unit>()
        val releaseTurn = CompletableDeferred<Unit>()
        val closeEntered = CompletableDeferred<Unit>()
        val releaseCloseFail = CompletableDeferred<Unit>()
        val pauseChildSummary = AtomicBoolean(false)
        val targetChildId = java.util.concurrent.atomic.AtomicReference<SessionId?>(null)
        val raw = openFlog(dir)
        val intercepting = object : SessionStore by raw {
            override suspend fun getSummary(sessionId: SessionId, includeDeleted: Boolean) =
                if (pauseChildSummary.get() && sessionId == targetChildId.get()) {
                    closeEntered.complete(Unit); releaseCloseFail.await()
                    throw IllegalStateException("closeSubtree failed after overlap")
                } else raw.getSummary(sessionId, includeDeleted)
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                turnEntered.complete(Unit); releaseTurn.await()
                emit(ModelEvent.TextDelta("natural-ok")); emit(ModelEvent.Completed)
            }
        }
        val rt = DefaultAgentRuntime(intercepting, RuntimeConfig(modelClient = model, defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        val callbackCount = AtomicInteger(0)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val rec = exec.launchAssignment(AssignmentSpec(OperationId("op-ov"), root.id, ExecutionMode.PERSISTENT, "w", brief = "init", autoLaunch = false))
            targetChildId.set(SessionId(rec.childSessionId))
            assertTrue(exec.launchAttempt(tid, rec.assignmentId, "g0", "req-ov", "run") { callbackCount.incrementAndGet() })
            withTimeout(5_000L) { turnEntered.await() }
            val waiter = scope.async(start = CoroutineStart.UNDISPATCHED) { exec.awaitAssignment(tid, rec.assignmentId, 5_000L) }
            pauseChildSummary.set(true)
            val cancelJob = scope.async(start = CoroutineStart.UNDISPATCHED) { runCatching { exec.cancelAssignment(tid, rec.assignmentId, "abort") } }
            withTimeout(5_000L) { closeEntered.await() }
            pauseChildSummary.set(false)
            releaseTurn.complete(Unit)
            delay(150L)
            releaseCloseFail.complete(Unit)
            assertTrue(cancelJob.await().isFailure)
            assertEquals(AssignmentResultStatus.SUCCEEDED, withTimeout(5_000L) { waiter.await()?.status })
            assertEquals(AssignmentState.SETTLED, exec.snapshot(tid).assignments[rec.assignmentId]?.state)
            assertEquals(1, callbackCount.get(), "onFinished must fire exactly once when failed cancellation resumes deferred settlement")
        } finally { pauseChildSummary.set(false); releaseTurn.complete(Unit); releaseCloseFail.complete(Unit); exec.shutdown(); rt.shutdown(); raw.close() }
    }

    @Test
    fun concurrentRegistrationRetryRespectsReservedOrphanCancellation() = withDiskScope("p2r5-orphan-race-") { dir, scope ->
        val orphanCancelStarted = CompletableDeferred<Unit>()
        val releaseOrphanCancel = CompletableDeferred<Unit>()
        val raw = openFlog(dir)
        val gateClose = AtomicBoolean(false)
        val orphanChildId = java.util.concurrent.atomic.AtomicReference<SessionId?>(null)
        val gated = object : SessionStore by raw {
            override suspend fun getSummary(sessionId: SessionId, includeDeleted: Boolean) =
                if (gateClose.get() && sessionId == orphanChildId.get()) {
                    orphanCancelStarted.complete(Unit); releaseOrphanCancel.await()
                    raw.getSummary(sessionId, includeDeleted)
                } else raw.getSummary(sessionId, includeDeleted)
        }
        val rt = DefaultAgentRuntime(gated, RuntimeConfig(modelClient = simpleModel("fresh"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        val board = newBoard(gated, rt)
        val coord = SwarmCoordinator(rt, exec, board, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val orphan = exec.launchAssignment(AssignmentSpec(
                OperationId("swarm:add:${tid.value}:arch:0"), root.id, ExecutionMode.PERSISTENT, "arch",
                preferredHandle = "arch", preset = AgentPreset.WORKER, brief = "analyze",
                deliveryNamespace = SwarmToolProvider.DEFAULT_PROVIDER_ID, autoLaunch = false,
            ))
            orphanChildId.set(SessionId(orphan.childSessionId))
            gateClose.set(true)
            val recoverJob = scope.async(start = CoroutineStart.UNDISPATCHED) { coord.recoverTree(tid) }
            withTimeout(5_000L) { orphanCancelStarted.await() }
            val added = coord.addMember(tid, root.id, SwarmMemberSpec("arch", AgentPreset.WORKER, "analyze"))
            assertTrue(added.assignmentId != orphan.assignmentId, "Concurrent addMember retry must skip reserved cancelling orphan and create a fresh session")
            gateClose.set(false)
            releaseOrphanCancel.complete(Unit)
            withTimeout(5_000L) { recoverJob.await() }
            assertEquals(AssignmentState.CANCELLED, exec.snapshot(tid).assignments[orphan.assignmentId]?.state)
            assertEquals(AssignmentResultStatus.SUCCEEDED, exec.awaitAssignment(tid, requireNotNull(added.assignmentId), 5_000L)?.status)
        } finally { gateClose.set(false); releaseOrphanCancel.complete(Unit); coord.shutdown(); exec.shutdown(); rt.shutdown(); raw.close() }
    }

    @Test
    fun profileCeilingIntersectionAndLiteralDescriptorRejected() {
        val baseWorker = cc.noharry.agent.kit.subagent.AgentPresets.forPreset(AgentPreset.WORKER)
        val profEscape = baseWorker.copy(allowedTools = setOf("other__fs__*"), restrictToAllowedTools = true)
            .intersectWith(AgentHostProfileCeiling(allowedTools = setOf("fs__*"), restrictToAllowedTools = true))
        assertTrue(profEscape.restrictToAllowedTools && profEscape.allowedTools.isEmpty(), "other__fs__* ∩ fs__* must be empty")
        val profNarrow = baseWorker.copy(allowedTools = setOf("read_file"), restrictToAllowedTools = true)
            .intersectWith(AgentHostProfileCeiling(allowedTools = setOf("fs__*"), restrictToAllowedTools = true))
        assertEquals(setOf("fs__read_file"), profNarrow.allowedTools)

        val fsReadWild = PermissionIntersector.intersect(ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL), turn = TurnPermissionPolicy(allowedTools = setOf("fs__read*")))
        assertFalse(PermissionIntersector.isToolPermitted(fsReadWild, "fs__read_file", "fs", actualDescriptorName = "fs__read_file"))
        assertFalse(PermissionIntersector.isToolPermitted(fsReadWild, "fs__read_file", "fs"))
        assertTrue(PermissionIntersector.isToolPermitted(fsReadWild, "fs__read_file", "fs", actualDescriptorName = "read_file"))
    }

    @Test
    fun standaloneWildcardPreservesDenyAllAndSessionStrictness() = withDiskScope("p2r6-wild-") { dir, scope ->
        val mutHits = AtomicInteger(0); val literalHits = AtomicInteger(0)
        val pMut = singleTool("fs", "write_file", "MUTATING") { mutHits.incrementAndGet(); ToolCallResult(true, """{"ok":true}""") }
        val pLit = singleTool("fs", "fs__read_file", "READ_ONLY") { literalHits.incrementAndGet(); ToolCallResult(true, """{"ok":true}""") }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                when (request.messages.count { it.role == "tool" }) {
                    0 -> emit(ModelEvent.ToolCall("c1", "write_file", "{}"))
                    1 -> emit(ModelEvent.ToolCall("c2", "fs__read_file", "{}"))
                    else -> emit(ModelEvent.TextDelta("done"))
                }
                emit(ModelEvent.Completed)
            }
        }
        val store = openFlog(dir)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, toolProviders = listOf(pMut, pLit), defaultApprovalPolicy = ApprovalPolicy.DENY_ALL))
        val exec = ChildExecutionService(rt, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val policy = AgentProfileLoader.resolveProfile(AgentPreset.WORKER, hostCeiling = AgentHostProfileCeiling(allowedTools = setOf("fs__write*", "fs__read*"), restrictToAllowedTools = true))
            val a1 = exec.launchAssignment(AssignmentSpec(OperationId("op-d1"), root.id, ExecutionMode.ONE_SHOT, "w1", preset = AgentPreset.WORKER, brief = "b", policy = policy))
            exec.awaitAssignment(TreeId(root.id.value), a1.assignmentId, 5_000L)
            assertEquals(0, mutHits.get(), "Standalone wildcard allowlist must NOT bypass runtime DENY_ALL on mutating tool")
            assertEquals(0, literalHits.get(), "Literal descriptor fs__read_file on provider fs must NOT match fs__read*")
            val a2 = exec.launchAssignment(AssignmentSpec(
                OperationId("op-d2"), root.id, ExecutionMode.ONE_SHOT, "w2", preset = AgentPreset.WORKER, brief = "b",
                policy = policy, sessionOptions = SessionOptions(approvalPolicy = ApprovalPolicy.DENY_ALL),
            ), bindingFactoryOverride = ChildExecutionBindingFactory { TurnExecutionBinding(approvalPolicy = ApprovalPolicy.APPROVE_ALL) })
            exec.awaitAssignment(TreeId(root.id.value), a2.assignmentId, 5_000L)
            assertEquals(0, mutHits.get(), "Session DENY_ALL must remain stricter than binding APPROVE_ALL")
        } finally { exec.shutdown(); rt.shutdown(); store.close() }
    }

    @Test
    fun failedSwarmCloseOverlappingCompletionParksMemberAndAllowsNextWake() = withDiskScope("p2r6-swarm-") { dir, scope ->
        val turnEntered = CompletableDeferred<Unit>(); val releaseTurn = CompletableDeferred<Unit>()
        val closeEntered = CompletableDeferred<Unit>(); val releaseCloseFail = CompletableDeferred<Unit>()
        val pauseChildSummary = AtomicBoolean(false)
        val targetChildId = java.util.concurrent.atomic.AtomicReference<SessionId?>(null)
        val raw = openFlog(dir)
        val store = object : SessionStore by raw {
            override suspend fun getSummary(sessionId: SessionId, includeDeleted: Boolean) =
                if (pauseChildSummary.get() && sessionId == targetChildId.get()) {
                    closeEntered.complete(Unit); releaseCloseFail.await(); throw IllegalStateException("close failed")
                } else raw.getSummary(sessionId, includeDeleted)
        }
        val wakes = AtomicInteger(0)
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (wakes.incrementAndGet() == 1) { turnEntered.complete(Unit); releaseTurn.await() }
                emit(ModelEvent.TextDelta("wake-${wakes.get()}")); emit(ModelEvent.Completed)
            }
        }
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        val board = newBoard(store, rt)
        val coord = SwarmCoordinator(rt, exec, board, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val m = coord.addMember(tid, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "first"))
            targetChildId.set(SessionId(m.sessionId))
            withTimeout(5_000L) { turnEntered.await() }
            pauseChildSummary.set(true)
            val closeJob = scope.async(start = CoroutineStart.UNDISPATCHED) { runCatching { coord.closeMember(tid, "w1", "abort") } }
            withTimeout(5_000L) { closeEntered.await() }
            pauseChildSummary.set(false)
            releaseTurn.complete(Unit); delay(150L); releaseCloseFail.complete(Unit)
            assertTrue(closeJob.await().isFailure)
            awaitCondition { board.snapshot(tid).members[m.memberId]?.state == BoardMemberState.PARKED }
            coord.postMessage(tid, root.id, "@w1 second-wake")
            awaitCondition { wakes.get() >= 2 && (board.snapshot(tid).members[m.memberId]?.generation ?: 0L) >= 2L }
        } finally { pauseChildSummary.set(false); releaseTurn.complete(Unit); releaseCloseFail.complete(Unit); coord.shutdown(); exec.shutdown(); rt.shutdown(); raw.close() }
    }

    @Test
    fun postCommitSnapshotFailureStillCompletesCancelledWaiterAndRejectedBoardRecoveryPropagates() = withDiskScope("p2r6-snap-") { dir, scope ->
        val failBoardCommit = AtomicBoolean(false); val failSnapshotAfterCancel = AtomicBoolean(false)
        val raw = openFlog(dir)
        val flaky = object : SessionStore by raw {
            override suspend fun commit(treeId: TreeId, change: SessionChange): CommitResult {
                if (failBoardCommit.get() && change.events.any { "board" in it.streamId.value }) return CommitResult.StoreBusy
                val res = raw.commit(treeId, change)
                if (res is CommitResult.Committed && "exec:cancel:" in change.operationId.value) failSnapshotAfterCancel.set(true)
                return res
            }
            override suspend fun loadEvents(treeId: TreeId, streamId: cc.noharry.agent.store.StreamId, afterSeq: Long, turnId: cc.noharry.agent.session.TurnId?, limit: Int?) =
                if (failSnapshotAfterCancel.compareAndSet(true, false)) throw IllegalStateException("post-cancel snapshot read failed")
                else raw.loadEvents(treeId, streamId, afterSeq, turnId, limit)
        }
        val started = CompletableDeferred<Unit>(); val hold = CompletableDeferred<Unit>()
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if ("hold-me" in request.messages.joinToString { it.content }) { started.complete(Unit); hold.await() }
                emit(ModelEvent.TextDelta("ok")); emit(ModelEvent.Completed)
            }
        }
        val rt = DefaultAgentRuntime(flaky, RuntimeConfig(modelClient = model, defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope); val board = newBoard(flaky, rt); val coord = SwarmCoordinator(rt, exec, board, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root")); val tid = TreeId(root.id.value)
            val m = coord.addMember(tid, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "init"))
            awaitCondition { board.snapshot(tid).members[m.memberId]?.state == BoardMemberState.PARKED }
            val rec = requireNotNull(board.snapshot(tid).members[m.memberId])
            val post = board.postMessage(tid, "coordinator", "@w1 work", fromName = "coordinator") as BoardMutationResult.Applied
            val wakeId = "wake:${rec.memberId}:${rec.generation}"
            board.reserveWake(tid, wakeId, rec.memberId, rec.generation, rec.parkedSinceSeq ?: 0L, post.assignedSeq, listOf(post.assignedSeq), post.headSeq)
            rt.openSession(SessionId(rec.sessionId)).startTurn(TurnInput.text("work"), binding = TurnExecutionBinding(requestId = wakeId)).await()
            failBoardCommit.set(true); assertFailsWith<IllegalStateException> { coord.recoverTree(tid) }
            failBoardCommit.set(false); coord.recoverTree(tid); assertTrue(board.snapshot(tid).pendingWakes().isEmpty())
            val held = exec.launchAssignment(AssignmentSpec(OperationId("op-hold"), root.id, ExecutionMode.ONE_SHOT, "h", brief = "hold-me"))
            withTimeout(5_000L) { started.await() }
            val waiter = scope.async(start = CoroutineStart.UNDISPATCHED) { exec.awaitAssignment(tid, held.assignmentId, 5_000L) }
            assertTrue(exec.cancelAssignment(tid, held.assignmentId, "abort"))
            assertEquals(AssignmentResultStatus.CANCELLED, withTimeout(5_000L) { waiter.await()?.status })
        } finally { failBoardCommit.set(false); failSnapshotAfterCancel.set(false); hold.complete(Unit); coord.shutdown(); exec.shutdown(); rt.shutdown(); raw.close() }
    }

    @Test
    fun ambiguousDualCatalogDeniedAndSerializedProviderListedOnlyOnce() = withDiskScope("p2r7-cat-") { dir, scope ->
        val fsHits = AtomicInteger(0); val listCalls = AtomicInteger(0); val hangForever = CompletableDeferred<Unit>()
        val pFs = object : ToolProvider {
            override val providerId = "fs"
            override val providerConcurrency = ProviderConcurrencyDeclaration.serialized()
            override suspend fun listTools(): List<ToolDescriptor> {
                if (listCalls.incrementAndGet() > 1) hangForever.await()
                return listOf(ToolDescriptor("fs__read_file", "lit", "{}", effectKind = "READ_ONLY"), ToolDescriptor("read_file", "real", "{}", effectKind = "READ_ONLY"))
            }
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult { fsHits.incrementAndGet(); return ToolCallResult(true, """{"ok":true}""") }
        }
        val pOther = singleTool("other", "read_file", "READ_ONLY") { ToolCallResult(true, """{"ok":true}""") }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (request.messages.none { it.role == "tool" }) emit(ModelEvent.ToolCall("c1", "fs__read_file", "{}")) else emit(ModelEvent.TextDelta("done"))
                emit(ModelEvent.Completed)
            }
        }
        val store = openFlog(dir)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, toolProviders = listOf(pFs, pOther), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val policy = AgentProfileLoader.resolveProfile(AgentPreset.WORKER, hostCeiling = AgentHostProfileCeiling(deniedTools = setOf("read_*")))
            val a = exec.launchAssignment(AssignmentSpec(OperationId("op-cat"), root.id, ExecutionMode.ONE_SHOT, "w", preset = AgentPreset.WORKER, brief = "b", policy = policy))
            assertEquals(AssignmentResultStatus.SUCCEEDED, withTimeout(5_000L) { exec.awaitAssignment(TreeId(root.id.value), a.assignmentId, 5_000L)?.status })
            assertEquals(0, fsHits.get(), "Dual catalog fs__read_file must be denied under read_* regardless of registration order")
            assertEquals(1, listCalls.get(), "Serialized provider listTools() must be invoked only once by Ring-1 init")
        } finally { hangForever.complete(Unit); exec.shutdown(); rt.shutdown(); store.close() }
    }

    @Test
    fun appServerTurnEvaluatorDoesNotRelistOrAllowAmbiguousWildcardDeny() = withDiskScope("p2r7-appcat-") { dir, scope ->
        val fsHits = AtomicInteger(0); val listCalls = AtomicInteger(0); val hangForever = CompletableDeferred<Unit>()
        val pFs = object : ToolProvider {
            override val providerId = "fs"
            override val providerConcurrency = ProviderConcurrencyDeclaration.serialized()
            override suspend fun listTools(): List<ToolDescriptor> {
                if (listCalls.incrementAndGet() > 1) hangForever.await()
                return listOf(ToolDescriptor("fs__read_file", "lit", "{}", effectKind = "READ_ONLY"), ToolDescriptor("read_file", "real", "{}", effectKind = "READ_ONLY"))
            }
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult { fsHits.incrementAndGet(); return ToolCallResult(true, """{"ok":true}""") }
        }
        val pOther = singleTool("other", "read_file", "READ_ONLY") { ToolCallResult(true, """{"ok":true}""") }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (request.messages.none { it.role == "tool" }) emit(ModelEvent.ToolCall("c1", "fs__read_file", "{}")) else emit(ModelEvent.TextDelta("done"))
                emit(ModelEvent.Completed)
            }
        }
        val store = openFlog(dir)
        val server = AppServer(AppServerConfig(store = store, clientFactory = WireModelClientFactory { model }, toolProviders = listOf(pFs, pOther), profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL)))
        try {
            server.start()
            val s = server.runtime.createSession(SessionOptions(title = "root"))
            val admitted = server.startTurnWithEnvironment(s, TurnInput.text("go"), ConnectionCeiling(maxApprovalPolicy = ApprovalPolicy.APPROVE_ALL), TurnPermissionPolicy(deniedTools = setOf("read_*")), null, null)
            withTimeout(5_000L) { admitted.handle.await() }
            assertEquals(0, fsHits.get(), "AppServer wildcard deny read_* must block ambiguous fs__read_file")
            assertEquals(1, listCalls.get(), "AppServer must NOT invoke provider.listTools() during policy evaluation")
        } finally { hangForever.complete(Unit); server.shutdown(); store.close() }
    }

    @Test
    fun cancelInFlightBlocksConcurrentLaunchAttemptInstallation() = withDiskScope("p2r7-clrace-") { dir, scope ->
        val closeEntered = CompletableDeferred<Unit>(); val releaseClose = CompletableDeferred<Unit>()
        val pauseSummary = AtomicBoolean(false); val targetChild = java.util.concurrent.atomic.AtomicReference<SessionId?>(null)
        val raw = openFlog(dir)
        val store = object : SessionStore by raw {
            override suspend fun getSummary(sessionId: SessionId, includeDeleted: Boolean) =
                if (pauseSummary.get() && sessionId == targetChild.get()) { closeEntered.complete(Unit); releaseClose.await(); raw.getSummary(sessionId, includeDeleted) }
                else raw.getSummary(sessionId, includeDeleted)
        }
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = simpleModel("never"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root")); val tid = TreeId(root.id.value)
            val rec = exec.launchAssignment(AssignmentSpec(OperationId("op-cl"), root.id, ExecutionMode.PERSISTENT, "w", brief = "b", autoLaunch = false))
            targetChild.set(SessionId(rec.childSessionId))
            pauseSummary.set(true)
            val cancelJob = scope.async(start = CoroutineStart.UNDISPATCHED) { exec.cancelAssignment(tid, rec.assignmentId, "abort") }
            withTimeout(5_000L) { closeEntered.await() }
            pauseSummary.set(false)
            assertFalse(exec.launchAttempt(tid, rec.assignmentId, "g0", "req-race", "run"), "Concurrent launchAttempt must fail closed while cancelAssignment is active")
            releaseClose.complete(Unit)
            assertTrue(withTimeout(5_000L) { cancelJob.await() })
            assertEquals(AssignmentState.CANCELLED, exec.snapshot(tid).assignments[rec.assignmentId]?.state)
            assertEquals(AssignmentResultStatus.CANCELLED, withTimeout(5_000L) { exec.awaitAssignment(tid, rec.assignmentId, 5_000L)?.status })
        } finally { pauseSummary.set(false); releaseClose.complete(Unit); exec.shutdown(); rt.shutdown(); raw.close() }
    }

    @Test
    fun postCommitSettlementSnapshotFailurePreservesLiveSuccess() = withDiskScope("p2r7-settlesnap-") { dir, scope ->
        val failNextLoad = AtomicBoolean(false)
        val raw = openFlog(dir)
        val flaky = object : SessionStore by raw {
            override suspend fun commit(treeId: TreeId, change: SessionChange): CommitResult {
                val res = raw.commit(treeId, change)
                if (res is CommitResult.Committed && "exec:settle:" in change.operationId.value) failNextLoad.set(true)
                return res
            }
            override suspend fun loadEvents(treeId: TreeId, streamId: cc.noharry.agent.store.StreamId, afterSeq: Long, turnId: cc.noharry.agent.session.TurnId?, limit: Int?) =
                if (failNextLoad.compareAndSet(true, false)) throw IllegalStateException("transient post-settle read error")
                else raw.loadEvents(treeId, streamId, afterSeq, turnId, limit)
        }
        val rt = DefaultAgentRuntime(flaky, RuntimeConfig(modelClient = simpleModel("all-good"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        val cbStatus = CompletableDeferred<AssignmentResultStatus>()
        try {
            val root = rt.createSession(SessionOptions(title = "root")); val tid = TreeId(root.id.value)
            val rec = exec.launchAssignment(AssignmentSpec(OperationId("op-ss"), root.id, ExecutionMode.PERSISTENT, "w", brief = "b", autoLaunch = false))
            assertTrue(exec.launchAttempt(tid, rec.assignmentId, "g0", "req-ss", "go") { cbStatus.complete(it.status) })
            val awaited = withTimeout(5_000L) { exec.awaitAssignment(tid, rec.assignmentId, 5_000L) }
            assertEquals(AssignmentResultStatus.SUCCEEDED, awaited?.status, "Post-commit snapshot read error must NOT mark committed settlement as failed")
            assertEquals(AssignmentResultStatus.SUCCEEDED, withTimeout(5_000L) { cbStatus.await() })
            assertEquals(AssignmentResultStatus.SUCCEEDED, exec.snapshot(tid).assignments[rec.assignmentId]?.latestResult?.status)
        } finally { failNextLoad.set(false); exec.shutdown(); rt.shutdown(); raw.close() }
    }

    @Test
    fun reentrantCancelFromListenerAndDeferredCallbackDoesNotDeadlock() = withDiskScope("p2r8-reent-") { dir, scope ->
        val raw = openFlog(dir); val failClose = AtomicBoolean(false); val closeEntered = CompletableDeferred<Unit>(); val releaseClose = CompletableDeferred<Unit>()
        val targetChild = java.util.concurrent.atomic.AtomicReference<SessionId?>(null)
        val store = object : SessionStore by raw {
            override suspend fun getSummary(sessionId: SessionId, includeDeleted: Boolean) =
                if (failClose.get() && sessionId == targetChild.get()) { closeEntered.complete(Unit); releaseClose.await(); throw IllegalStateException("close fail") }
                else raw.getSummary(sessionId, includeDeleted)
        }
        val turnIn = CompletableDeferred<Unit>(); val releaseTurn = CompletableDeferred<Unit>()
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if ("wait-cb" in request.messages.joinToString { it.content }) { turnIn.complete(Unit); releaseTurn.await() }
                emit(ModelEvent.TextDelta("ok")); emit(ModelEvent.Completed)
            }
        }
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val reenteredListener = AtomicBoolean(false); val reenteredCallback = AtomicBoolean(false)
        lateinit var exec: ChildExecutionService
        exec = ChildExecutionService(rt, scope, listener = object : ExecutionEventListener {
            override suspend fun onAssignmentUpdated(treeId: TreeId, record: AssignmentRecord) {
                if (record.state == AssignmentState.CANCELLED && reenteredListener.compareAndSet(false, true)) exec.cancelAssignment(treeId, record.assignmentId, "reenter")
            }
        })
        try {
            val root = rt.createSession(SessionOptions(title = "root")); val tid = TreeId(root.id.value)
            val a1 = exec.launchAssignment(AssignmentSpec(OperationId("op-r1"), root.id, ExecutionMode.PERSISTENT, "w1", brief = "b", autoLaunch = false))
            assertTrue(withTimeout(5_000L) { exec.cancelAssignment(tid, a1.assignmentId, "abort") })
            assertTrue(reenteredListener.get())
            val a2 = exec.launchAssignment(AssignmentSpec(OperationId("op-r2"), root.id, ExecutionMode.PERSISTENT, "w2", brief = "b", autoLaunch = false))
            targetChild.set(SessionId(a2.childSessionId))
            assertTrue(exec.launchAttempt(tid, a2.assignmentId, "g0", "req-r2", "wait-cb") {
                if (reenteredCallback.compareAndSet(false, true)) { failClose.set(false); exec.cancelAssignment(tid, a2.assignmentId, "cb-reenter") }
            })
            withTimeout(5_000L) { turnIn.await() }; failClose.set(true)
            val cj = scope.async(start = CoroutineStart.UNDISPATCHED) { runCatching { exec.cancelAssignment(tid, a2.assignmentId, "abort2") } }
            withTimeout(5_000L) { closeEntered.await() }; failClose.set(false); releaseTurn.complete(Unit); delay(120L); releaseClose.complete(Unit)
            assertTrue(withTimeout(5_000L) { cj.await() }.isFailure)
            assertTrue(reenteredCallback.get())
            assertEquals(AssignmentState.CANCELLED, exec.snapshot(tid).assignments[a2.assignmentId]?.state)
        } finally { failClose.set(false); releaseTurn.complete(Unit); releaseClose.complete(Unit); exec.shutdown(); rt.shutdown(); raw.close() }
    }

    @Test
    fun trailingSpaceProviderIdPrefixDeniedInBothStandaloneAndAppServer() = withDiskScope("p2r8-ws-") { dir, scope ->
        val hits = AtomicInteger(0)
        val pFsSpace = singleTool("fs ", "read_file", "READ_ONLY") { hits.incrementAndGet(); ToolCallResult(true, """{"ok":true}""") }
        val pOther = singleTool("other", "read_file", "READ_ONLY") { ToolCallResult(true, """{"ok":true}""") }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (request.messages.none { it.role == "tool" }) emit(ModelEvent.ToolCall("c1", "fs __read_file", "{}")) else emit(ModelEvent.TextDelta("done"))
                emit(ModelEvent.Completed)
            }
        }
        val store = openFlog(dir)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, toolProviders = listOf(pFsSpace, pOther), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        val server = AppServer(AppServerConfig(store = MemorySessionStore(), clientFactory = WireModelClientFactory { model }, toolProviders = listOf(pFsSpace, pOther), profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL)))
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val policy = AgentProfileLoader.resolveProfile(AgentPreset.WORKER, hostCeiling = AgentHostProfileCeiling(deniedTools = setOf("read_*")))
            val a = exec.launchAssignment(AssignmentSpec(OperationId("op-ws"), root.id, ExecutionMode.ONE_SHOT, "w", preset = AgentPreset.WORKER, brief = "b", policy = policy))
            assertEquals(AssignmentResultStatus.SUCCEEDED, withTimeout(5_000L) { exec.awaitAssignment(TreeId(root.id.value), a.assignmentId, 5_000L)?.status })
            server.start()
            val s = server.runtime.createSession(SessionOptions(title = "root2"))
            withTimeout(5_000L) { server.startTurnWithEnvironment(s, TurnInput.text("go"), ConnectionCeiling(maxApprovalPolicy = ApprovalPolicy.APPROVE_ALL), TurnPermissionPolicy(deniedTools = setOf("read_*")), null, null).handle.await() }
            assertEquals(0, hits.get(), "Raw providerId 'fs ' prefix 'fs __read_file' must be denied under read_* in both paths")
        } finally { server.shutdown(); exec.shutdown(); rt.shutdown(); store.close() }
    }

    @Test
    fun rejectedLaunchDuringFailingCancelCommitsNoPhantomRunningAttempt() = withDiskScope("p2r8-phantom-") { dir, scope ->
        val closeEntered = CompletableDeferred<Unit>(); val releaseClose = CompletableDeferred<Unit>()
        val pauseSummary = AtomicBoolean(false); val targetChild = java.util.concurrent.atomic.AtomicReference<SessionId?>(null)
        val raw = openFlog(dir)
        val store = object : SessionStore by raw {
            override suspend fun getSummary(sessionId: SessionId, includeDeleted: Boolean) =
                if (pauseSummary.get() && sessionId == targetChild.get()) { closeEntered.complete(Unit); releaseClose.await(); throw IllegalStateException("close boom") }
                else raw.getSummary(sessionId, includeDeleted)
        }
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = simpleModel("ok"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root")); val tid = TreeId(root.id.value)
            val rec = exec.launchAssignment(AssignmentSpec(OperationId("op-ph"), root.id, ExecutionMode.PERSISTENT, "w", brief = "b", autoLaunch = false))
            targetChild.set(SessionId(rec.childSessionId))
            pauseSummary.set(true)
            val cj = scope.async(start = CoroutineStart.UNDISPATCHED) { runCatching { exec.cancelAssignment(tid, rec.assignmentId, "abort") } }
            withTimeout(5_000L) { closeEntered.await() }; pauseSummary.set(false)
            assertFalse(exec.launchAttempt(tid, rec.assignmentId, "g0", "req-ph", "run"))
            releaseClose.complete(Unit); assertTrue(withTimeout(5_000L) { cj.await() }.isFailure)
            val after = requireNotNull(exec.snapshot(tid).assignments[rec.assignmentId])
            assertEquals(AssignmentState.CREATED, after.state, "Rejected launch must NOT commit durable exec:start")
            assertTrue("req-ph" !in after.usedRequestIds, "Rejected launch must NOT consume requestId")
            assertTrue(exec.launchAttempt(tid, rec.assignmentId, "g0", "req-ph", "run"), "Subsequent legitimate retry with same attemptId/requestId must succeed")
            assertEquals(AssignmentResultStatus.SUCCEEDED, withTimeout(5_000L) { exec.awaitAssignment(tid, rec.assignmentId, 5_000L)?.status })
        } finally { pauseSummary.set(false); releaseClose.complete(Unit); exec.shutdown(); rt.shutdown(); raw.close() }
    }

    @Test
    fun liveSettlementListenerCanCancelSameAssignment() = withDiskScope("p2-live-listener-") { dir, scope ->
        val store = openFlog(dir)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = simpleModel("done")))
        val cancelled = CompletableDeferred<Boolean>()
        val finished = CompletableDeferred<AssignmentResultStatus>()
        lateinit var exec: ChildExecutionService
        exec = ChildExecutionService(rt, scope, listener = object : ExecutionEventListener {
            override suspend fun onResultSettled(treeId: TreeId, record: AssignmentRecord, result: AssignmentResult) {
                // Bound the inner call too, so a self-join cannot hang test teardown.
                cancelled.complete(withTimeoutOrNull(3_000L) { exec.cancelAssignment(treeId, record.assignmentId) } == true)
            }
        })
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val a = exec.launchAssignment(AssignmentSpec(OperationId("live-listener"), root.id, ExecutionMode.PERSISTENT, "w", brief = "b", autoLaunch = false))
            assertTrue(exec.launchAttempt(tid, a.assignmentId, "g0", "first", "run") { finished.complete(it.status) })
            assertTrue(withTimeout(5_000L) { cancelled.await() }, "Settlement listener waited on its own runner")
            assertEquals(AssignmentResultStatus.SUCCEEDED, withTimeout(5_000L) { finished.await() })
            assertEquals(AssignmentState.CANCELLED, exec.snapshot(tid).assignments[a.assignmentId]?.state)
        } finally { exec.shutdown(); rt.shutdown(); store.close() }
    }

    private class PausedCloseRuntime(private val rt: AgentRuntime) : AgentRuntime by rt {
        val closeEntered = CompletableDeferred<Unit>()
        val failClose = CompletableDeferred<Unit>()
        override val sessionTree = object : SessionTree by rt.sessionTree {
            override suspend fun closeSubtree(rootId: SessionId, reason: String): CloseResult {
                if (reason != "first close") return rt.sessionTree.closeSubtree(rootId, reason)
                closeEntered.complete(Unit)
                failClose.await()
                error("injected close failure")
            }
        }
    }

    @Test
    fun deferredSettlementListenerCanCancelAfterFailedClose() = withDiskScope("p2-deferred-listener-") { dir, scope ->
        val store = openFlog(dir)
        val runtime = PausedCloseRuntime(DefaultAgentRuntime(store, RuntimeConfig(modelClient = simpleModel("done"))))
        val runner = CompletableDeferred<Job>()
        val allowTurn = CompletableDeferred<Unit>()
        val cancelled = CompletableDeferred<Boolean>()
        val callbacks = AtomicInteger()
        lateinit var exec: ChildExecutionService
        exec = ChildExecutionService(runtime, scope, bindingFactory = ChildExecutionBindingFactory {
            runner.complete(currentCoroutineContext().job)
            allowTurn.await()
            null
        }, listener = object : ExecutionEventListener {
            override suspend fun onAssignmentUpdated(treeId: TreeId, record: AssignmentRecord) {
                if (record.state != AssignmentState.SETTLED) return
                cancelled.complete(withTimeoutOrNull(3_000L) { exec.cancelAssignment(treeId, record.assignmentId) } == true)
            }
        })
        try {
            val root = runtime.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val a = exec.launchAssignment(AssignmentSpec(OperationId("deferred-listener"), root.id, ExecutionMode.PERSISTENT, "w", brief = "b", autoLaunch = false))
            assertTrue(exec.launchAttempt(tid, a.assignmentId, "g0", "first", "run") { callbacks.incrementAndGet() })
            val job = withTimeout(5_000L) { runner.await() }
            val waiting = scope.async(start = CoroutineStart.UNDISPATCHED) { exec.awaitAssignment(tid, a.assignmentId) }
            val close = scope.async { runCatching { exec.cancelAssignment(tid, a.assignmentId, "first close") } }
            withTimeout(5_000L) {
                runtime.closeEntered.await()
                allowTurn.complete(Unit)
                job.join()
                exec.recoverTree(tid)
            }
            runtime.failClose.complete(Unit)
            assertEquals("injected close failure", withTimeout(5_000L) { close.await() }.exceptionOrNull()?.message)
            assertTrue(withTimeout(5_000L) { cancelled.await() }, "Deferred settlement listener waited on the cancellation lock")
            assertEquals(AssignmentResultStatus.SUCCEEDED, withTimeout(5_000L) { waiting.await() }?.status)
            assertEquals(1, callbacks.get())
            assertEquals(AssignmentState.CANCELLED, exec.snapshot(tid).assignments[a.assignmentId]?.state)
        } finally {
            allowTurn.complete(Unit)
            runtime.failClose.complete(Unit)
            exec.shutdown()
            runtime.shutdown()
            store.close()
        }
    }

    private fun newBoard(store: SessionStore, rt: DefaultAgentRuntime): BoardService =
        BoardService(store, BoardService.contributionSubmitter { tid, c -> rt.contributeExtension(SessionId(tid.value), c) })

    private fun singleTool(pid: String, name: String, effect: String, fn: suspend () -> ToolCallResult): ToolProvider =
        object : ToolProvider {
            override val providerId: String = pid
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun listTools() = listOf(ToolDescriptor(name, name, """{"type":"object"}""", effectKind = effect))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) = fn()
        }

    private fun simpleModel(text: String): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { emit(ModelEvent.TextDelta(text)); emit(ModelEvent.Completed) }
    }

    private fun openFlog(dir: File): FlogSessionStore = FlogSessionStore(dir.absolutePath, FlogConfig(defaultDurability = DurabilityMode.NO_SYNC))

    private fun withDiskScope(prefix: String, block: suspend (File, CoroutineScope) -> Unit) = runBlocking {
        val dir = Files.createTempDirectory(prefix).toFile()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try { block(dir, scope) } finally { scope.cancel(); dir.deleteRecursively() }
    }

    private suspend fun awaitCondition(timeoutMs: Long = 5_000L, predicate: suspend () -> Boolean) {
        val end = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < end) { if (predicate()) return; delay(20L) }
        error("Condition not satisfied within ${timeoutMs}ms.")
    }
}
