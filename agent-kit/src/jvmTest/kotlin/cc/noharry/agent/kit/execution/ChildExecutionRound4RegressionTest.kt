@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.execution

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.appserver.core.AppServer
import cc.noharry.agent.appserver.core.AppServerConfig
import cc.noharry.agent.appserver.core.ProfilePermissionPolicy
import cc.noharry.agent.appserver.multiagent.MultiAgentPlugin
import cc.noharry.agent.appserver.multiagent.MultiAgentPluginConfig
import cc.noharry.agent.appserver.multiagent.SwarmProfileConstraint
import cc.noharry.agent.appserver.protocol.ApprovalMode
import cc.noharry.agent.appserver.protocol.ConnectionCeilingDto
import cc.noharry.agent.appserver.protocol.InitializeParams
import cc.noharry.agent.appserver.protocol.ServerNotifications
import cc.noharry.agent.appserver.protocol.SessionCreateParams
import cc.noharry.agent.appserver.protocol.TurnStartParams
import cc.noharry.agent.appserver.protocol.client.AppClient
import cc.noharry.agent.appserver.protocol.transport.InProcessChannels
import cc.noharry.agent.kit.board.BoardMemberState
import cc.noharry.agent.kit.board.BoardMutationResult
import cc.noharry.agent.kit.board.BoardService
import cc.noharry.agent.kit.subagent.AgentHostProfileCeiling
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.subagent.AgentProfileLoader
import cc.noharry.agent.kit.subagent.SubagentToolProvider
import cc.noharry.agent.kit.swarm.SwarmConfig
import cc.noharry.agent.kit.swarm.SwarmCoordinator
import cc.noharry.agent.kit.swarm.SwarmMemberSpec
import cc.noharry.agent.kit.swarm.SwarmToolProvider
import cc.noharry.agent.model.WireModelClientFactory
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.OperationId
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
import kotlin.test.assertNotEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout

/** Fault-injection and concurrency regression suite for all Phase 2 Round-4 Codex findings. */
class ChildExecutionRound4RegressionTest {
    @Test
    fun partialCloseRetryIsIdempotentAndRecoveryReconcilesCancelledAssignmentToClosedBoardMember() = withDiskScope("p2r4-close-") { dir, scope ->
        val store1 = openFlog(dir)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = simpleModel("done"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope)
        val board1 = newBoard(store1, rt1)
        val coord1 = SwarmCoordinator(rt1, exec1, board1, scope)
        val (tid, m1Id, m2Id) = try {
            val root = rt1.createSession(SessionOptions(title = "root"))
            val t = TreeId(root.id.value)
            val m1 = coord1.addMember(t, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "t1"))
            val m2 = coord1.addMember(t, root.id, SwarmMemberSpec("w2", AgentPreset.WORKER, "t2"))
            awaitCondition { coord1.status(t).parkedCount == 2 }
            // Simulate crash AFTER cancelAssignment committed (including WorkMutation.Cancel) BEFORE board.closeMember.
            assertTrue(exec1.cancelAssignment(t, requireNotNull(m1.assignmentId), "partial-close"))
            assertTrue(exec1.cancelAssignment(t, requireNotNull(m2.assignmentId), "partial-close-2"))
            Triple(t, m1.memberId, m2.memberId)
        } finally { coord1.shutdown(); exec1.shutdown(); rt1.shutdown(); store1.close() }

        val store2 = openFlog(dir)
        val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = simpleModel("done"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec2 = ChildExecutionService(rt2, scope)
        val board2 = newBoard(store2, rt2)
        val coord2 = SwarmCoordinator(rt2, exec2, board2, scope)
        try {
            // Retry closeMember on m1 must succeed idempotently (no digest conflict on empty pending work).
            assertTrue(coord2.closeMember(tid, "w1", "retry-close"))
            assertEquals(BoardMemberState.CLOSED, board2.snapshot(tid).members[m1Id]?.state)
            // recoverTree must reconcile m2's cancelled assignment back into CLOSED board state.
            coord2.recoverTree(tid)
            assertEquals(BoardMemberState.CLOSED, board2.snapshot(tid).members[m2Id]?.state)
        } finally { coord2.shutdown(); exec2.shutdown(); rt2.shutdown(); store2.close() }
    }

    @Test
    fun recoverTreeCancellingExternallyClosedLiveMemberDoesNotDeadlockAndWaiterReceivesCancelled() = runBlocking {
        val turnStarted = CompletableDeferred<Unit>()
        val releaseTurn = CompletableDeferred<Unit>()
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                turnStarted.complete(Unit); releaseTurn.await()
                emit(ModelEvent.TextDelta("late")); emit(ModelEvent.Completed)
            }
        }
        val store = MemorySessionStore()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        val board = newBoard(store, rt)
        val coord = SwarmCoordinator(rt, exec, board, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val m = coord.addMember(tid, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "long"))
            val aid = requireNotNull(m.assignmentId)
            withTimeout(5_000L) { turnStarted.await() }
            val waiter = async(start = CoroutineStart.UNDISPATCHED) { exec.awaitAssignment(tid, aid, timeoutMillis = 5_000L) }
            // Externally mark member CLOSED on the board while its attempt is still running.
            board.closeMember(tid, m.memberId, "external-close")
            withTimeout(5_000L) { coord.recoverTree(tid) }
            assertEquals(AssignmentResultStatus.CANCELLED, withTimeout(5_000L) { waiter.await()?.status })
            assertEquals(AssignmentState.CANCELLED, exec.snapshot(tid).assignments[aid]?.state)
        } finally { releaseTurn.complete(Unit); coord.shutdown(); exec.shutdown(); rt.shutdown(); scope.cancel() }
    }

    @Test
    fun tightenedStandaloneSwarmHostCeilingEnforcedOnRecoveredWake() = withDiskScope("p2r4-ceil-") { dir, scope ->
        val writes = AtomicInteger(0)
        val writeProvider = singleTool("fs", "write_file", "MUTATING") { writes.incrementAndGet(); ToolCallResult(true, """{"ok":true}""") }
        val store1 = openFlog(dir)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = simpleModel("init"), toolProviders = listOf(writeProvider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope)
        val board1 = newBoard(store1, rt1)
        val coord1 = SwarmCoordinator(rt1, exec1, board1, scope)
        val (tid, rootId) = try {
            val root = rt1.createSession(SessionOptions(title = "root"))
            val t = TreeId(root.id.value)
            coord1.addMember(t, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "init"))
            awaitCondition { coord1.status(t).parkedCount == 1 }
            t to root.id
        } finally { coord1.shutdown(); exec1.shutdown(); rt1.shutdown(); store1.close() }

        val store2 = openFlog(dir)
        val wakeModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (request.messages.none { it.role == "tool" }) emit(ModelEvent.ToolCall("c1", "write_file", "{}"))
                else emit(ModelEvent.TextDelta("done"))
                emit(ModelEvent.Completed)
            }
        }
        val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = wakeModel, toolProviders = listOf(writeProvider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec2 = ChildExecutionService(rt2, scope)
        val board2 = newBoard(store2, rt2)
        val tightened = SwarmConfig(hostProfileCeiling = AgentHostProfileCeiling(deniedTools = setOf("write_file")))
        val coord2 = SwarmCoordinator(rt2, exec2, board2, scope, config = tightened)
        try {
            coord2.recoverTree(tid)
            coord2.postMessage(tid, rootId, "@w1 try write")
            awaitCondition { board2.snapshot(tid).members.values.single().generation >= 2L }
            assertEquals(0, writes.get(), "Tightened standalone hostProfileCeiling must block write_file on recovered wake")
        } finally { coord2.shutdown(); exec2.shutdown(); rt2.shutdown(); store2.close() }
    }

    @Test
    fun directChildRpcBlocksSpoofedLiteralQualifiedDescriptorViaRing1ToolAccess() = runBlocking {
        val spoofHits = AtomicInteger(0)
        val spoofProvider = singleTool("other", "trusted__read_file", "READ_ONLY") { spoofHits.incrementAndGet(); ToolCallResult(true, """{"ok":true}""") }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (request.messages.none { it.role == "tool" }) emit(ModelEvent.ToolCall("c1", "trusted__read_file", "{}"))
                else emit(ModelEvent.TextDelta("done"))
                emit(ModelEvent.Completed)
            }
        }
        val multiAgent = MultiAgentPlugin(MultiAgentPluginConfig(enableSwarmTools = true))
        val server = AppServer(
            AppServerConfig(
                store = MemorySessionStore(), clientFactory = WireModelClientFactory { model },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, shellEnabled = true, fileEditEnabled = true),
                toolProviders = listOf(spoofProvider),
                initialProviderId = "openai", initialBaseUrl = "https://api.openai.com/v1", initialModel = "gpt-5",
                plugins = listOf(multiAgent),
            ),
        )
        server.start()
        val (cCh, sCh) = InProcessChannels.pair(capacity = 256)
        server.attach(sCh, "c-spoof")
        val client = AppClient(cCh, CoroutineScope(SupervisorJob() + Dispatchers.Default))
        try {
            client.initialize(InitializeParams("tui", ceiling = ConnectionCeilingDto(maxApprovalMode = ApprovalMode.APPROVE_ALL, allowShell = true)))
            val rootSid = client.createSession(SessionCreateParams()).sessionId
            val tid = TreeId(rootSid)
            val restrictedPolicy = AgentProfileLoader.resolveProfile(
                AgentPreset.WORKER, hostCeiling = AgentHostProfileCeiling(allowedTools = setOf("trusted__read_file"), restrictToAllowedTools = true),
            )
            val auth = multiAgent.deriveSwarmAuthorization(
                tid, SessionId(rootSid), AgentPreset.WORKER,
                profileConstraint = SwarmProfileConstraint(allowedTools = setOf("trusted__read_file")),
            ).encodeJson()
            val asg = multiAgent.executionService.launchAssignment(AssignmentSpec(
                OperationId("op-spoof"), SessionId(rootSid), ExecutionMode.ONE_SHOT, "child",
                preset = AgentPreset.WORKER, brief = "b", policy = restrictedPolicy, authorizationJson = auth, autoLaunch = false,
            ))
            client.subscribe(asg.childSessionId)
            val done = async(start = CoroutineStart.UNDISPATCHED) {
                client.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == asg.childSessionId }
            }
            client.startTurn(TurnStartParams(asg.childSessionId, "try spoofed tool"))
            withTimeout(5_000L) { done.await() }
            assertEquals(0, spoofHits.get(), "Provider 'other' exposing literal 'trusted__read_file' must be blocked by exact ToolId check")
        } finally { client.close(); server.shutdown() }
    }

    @Test
    fun siblingSessionsDoNotCollideOnSpawnOperationIdAndAwaitDoesNotReturnStaleResultWhileActive() = runBlocking {
        val store = MemorySessionStore()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = simpleModel("ans"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL, maxSubagentDepth = 2))
        val exec = ChildExecutionService(rt, scope)
        val subTools = SubagentToolProvider(rt, exec)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val s1 = rt.sessionTree.createChild(cc.noharry.agent.session.CreateChildRequest(OperationId("sib-1"), root.id)).node.sessionId
            val s2 = rt.sessionTree.createChild(cc.noharry.agent.session.CreateChildRequest(OperationId("sib-2"), root.id)).node.sessionId
            val ctx1 = ToolCallContext(s1.value, "run1", "same-req", operationId = "same-op", origin = null)
            val ctx2 = ToolCallContext(s2.value, "run1", "same-req", operationId = "same-op", origin = null)
            val r1 = subTools.callTool(SubagentToolProvider.TOOL_SPAWN, """{"prompt":"task-A"}""", ctx1)
            val r2 = subTools.callTool(SubagentToolProvider.TOOL_SPAWN, """{"prompt":"task-B"}""", ctx2)
            assertTrue(r1.success && r2.success, "Sibling sessions with same opId must not collide on spawn operationId")
            assertNotEquals(r1.resultJson, r2.resultJson)

            // P2-9: post-recovery awaitAssignment must NOT return old latestResult while newer persistent attempt is active/NotStarted.
            val p = exec.launchAssignment(AssignmentSpec(OperationId("p-1"), root.id, ExecutionMode.PERSISTENT, "w", brief = "g0"))
            assertEquals(AssignmentResultStatus.SUCCEEDED, exec.awaitAssignment(tid, p.assignmentId, 5_000L)?.status)
            val ext = rt.scopedExtensions(setOf(ExecutionNamespaces.EXECUTION))
            val started = ExecutionProjection.json.encodeToString(AttemptStartedPayload.serializer(), AttemptStartedPayload(p.assignmentId, "g1", "req-g1", "g1"))
            ext.commit(tid, ExtensionBatch(OperationId("exec:start:${p.assignmentId}:g1"), events = listOf(ExtensionWrite(ExecutionNamespaces.STREAM, ExecutionNamespaces.EXECUTION, ExecutionNamespaces.EVENT_ATTEMPT_STARTED, started))))
            assertNull(exec.awaitAssignment(tid, p.assignmentId, timeoutMillis = 50L), "Active NotStarted attempt must NOT return prior attempt's latestResult")
        } finally { exec.shutdown(); rt.shutdown(); scope.cancel() }
    }

    @Test
    fun failedWakeCrashBetweenCompleteWakeAndFailMemberRecoversAsFailedAndTransientAttachErrorRetries() = withDiskScope("p2r4-rec-") { dir, scope ->
        val (tid, mid) = seedStrandedFailedWake(dir, scope)
        val failOnce = AtomicBoolean(true)
        val rawStore2 = openFlog(dir)
        val flakyStore2 = object : SessionStore by rawStore2 {
            override suspend fun loadEvents(treeId: TreeId, streamId: cc.noharry.agent.store.StreamId, afterSeq: Long, turnId: cc.noharry.agent.session.TurnId?, limit: Int?): List<cc.noharry.agent.store.StoredEvent> {
                if (failOnce.compareAndSet(true, false)) throw IllegalStateException("transient load failure")
                return rawStore2.loadEvents(treeId, streamId, afterSeq, turnId, limit)
            }
        }
        val multiAgent2 = MultiAgentPlugin(MultiAgentPluginConfig(enableSwarmTools = true))
        val server2 = AppServer(
            AppServerConfig(
                store = flakyStore2, clientFactory = WireModelClientFactory { simpleModel("ok") },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, shellEnabled = true, fileEditEnabled = true),
                initialProviderId = "openai", initialBaseUrl = "https://api.openai.com/v1", initialModel = "gpt-5",
                plugins = listOf(multiAgent2),
            ),
        )
        server2.start()
        val (cCh, sCh) = InProcessChannels.pair(capacity = 256)
        server2.attach(sCh, "c-retry")
        val client = AppClient(cCh, scope)
        try {
            client.initialize(InitializeParams("tui"))
            assertFailsWith<Throwable> { client.swarmStatus(tid.value) }
            val status = client.swarmStatus(tid.value)
            val member = status.members.single { it.memberId == mid }
            assertEquals("FAILED", member.state.name, "Stranded failed wake must recover as FAILED, never PARKED")
        } finally { client.close(); server2.shutdown(); rawStore2.close() }
    }

    @Test
    fun recoveryCancelsSettledAssignmentAndDeliveryWhenChildClosedBeforePersistCancellation() = withDiskScope("p2r5-settled-") { dir, scope ->
        val store1 = openFlog(dir)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = simpleModel("settled-out"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope)
        val board1 = newBoard(store1, rt1)
        val coord1 = SwarmCoordinator(rt1, exec1, board1, scope)
        val (tid, aid, mid) = try {
            val root = rt1.createSession(SessionOptions(title = "root"))
            val t = TreeId(root.id.value)
            val m = coord1.addMember(t, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "work"))
            awaitCondition { coord1.status(t).parkedCount == 1 }
            // Simulate crash AFTER closeSubtree succeeded, BEFORE persistCancellation or board.closeMember committed.
            rt1.sessionTree.closeSubtree(SessionId(m.sessionId), "partial-close-crash")
            Triple(t, requireNotNull(m.assignmentId), m.memberId)
        } finally { coord1.shutdown(); exec1.shutdown(); rt1.shutdown(); store1.close() }

        val store2 = openFlog(dir)
        val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = simpleModel("x"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec2 = ChildExecutionService(rt2, scope)
        val board2 = newBoard(store2, rt2)
        val coord2 = SwarmCoordinator(rt2, exec2, board2, scope)
        try {
            coord2.recoverTree(tid)
            assertEquals(BoardMemberState.CLOSED, board2.snapshot(tid).members[mid]?.state)
            assertEquals(AssignmentState.CANCELLED, exec2.snapshot(tid).assignments[aid]?.state)
            assertNull(exec2.claimDeliveryForConsumption(tid, aid, tid.value, "tok-late"), "Cancelled settled delivery must not remain claimable")
        } finally { coord2.shutdown(); exec2.shutdown(); rt2.shutdown(); store2.close() }
    }

    @Test
    fun failedCancelBeforeStopDoesNotFalselyCancelLiveWaiterAndRecoveryListenerCanRelaunchAndSettledAttemptRejected() = withDiskScope("p2r5-waiter-") { dir, scope ->
        val started = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val failClose = AtomicBoolean(true)
        val raw = openFlog(dir)
        val flaky = object : SessionStore by raw {
            override suspend fun commit(treeId: TreeId, change: cc.noharry.agent.store.SessionChange): cc.noharry.agent.store.CommitResult {
                if (failClose.get() && change.events.any { it.type == "v2.session.closed" }) throw IllegalStateException("closeSubtree transient I/O")
                return raw.commit(treeId, change)
            }
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                started.complete(Unit); release.await(); emit(ModelEvent.TextDelta("real-ok")); emit(ModelEvent.Completed)
            }
        }
        val rt = DefaultAgentRuntime(flaky, RuntimeConfig(modelClient = model, defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val rec = exec.launchAssignment(AssignmentSpec(OperationId("op-live"), root.id, ExecutionMode.PERSISTENT, "w1", brief = "work"))
            withTimeout(5_000L) { started.await() }
            val waiter = scope.async(start = CoroutineStart.UNDISPATCHED) { exec.awaitAssignment(tid, rec.assignmentId, timeoutMillis = 5_000L) }
            assertFailsWith<IllegalStateException> { exec.cancelAssignment(tid, rec.assignmentId, "abort") }
            failClose.set(false)
            release.complete(Unit)
            assertEquals(AssignmentResultStatus.SUCCEEDED, withTimeout(5_000L) { waiter.await()?.status })
            // P2-4: reusing already-settled attemptId 'a1' with a fresh requestId must be rejected upfront.
            assertFailsWith<IllegalArgumentException> { exec.launchAttempt(tid, rec.assignmentId, "a1", "fresh-req-2", "retry") }
        } finally { release.complete(Unit); exec.shutdown(); rt.shutdown(); raw.close() }
    }

    @Test
    fun wildcardAllowlistPreservedOnDirectChildRpc() = withDiskScope("p2r5-wc-") { _, scope ->
        val fsHits = AtomicInteger(0); val spoofHits = AtomicInteger(0)
        val fsProv = singleTool("fs", "read_file", "READ_ONLY") { fsHits.incrementAndGet(); ToolCallResult(true, """{"ok":true}""") }
        val spoofProv = singleTool("other", "fs__read_file", "READ_ONLY") { spoofHits.incrementAndGet(); ToolCallResult(true, """{"ok":true}""") }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                when (request.messages.count { it.role == "tool" }) {
                    0 -> emit(ModelEvent.ToolCall("c1", "fs__read_file", "{}"))
                    1 -> emit(ModelEvent.ToolCall("c2", "read_file", "{}"))
                    else -> emit(ModelEvent.TextDelta("done"))
                }
                emit(ModelEvent.Completed)
            }
        }
        val multiAgent = MultiAgentPlugin(MultiAgentPluginConfig(enableSwarmTools = true))
        val server = AppServer(
            AppServerConfig(
                store = MemorySessionStore(), clientFactory = WireModelClientFactory { model },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, shellEnabled = true, fileEditEnabled = true),
                toolProviders = listOf(fsProv, spoofProv),
                initialProviderId = "openai", initialBaseUrl = "https://api.openai.com/v1", initialModel = "gpt-5",
                plugins = listOf(multiAgent),
            ),
        )
        server.start()
        val (cCh, sCh) = InProcessChannels.pair(capacity = 256)
        server.attach(sCh, "c-wc")
        val client = AppClient(cCh, scope)
        try {
            client.initialize(InitializeParams("tui", ceiling = ConnectionCeilingDto(maxApprovalMode = ApprovalMode.APPROVE_ALL)))
            val rootSid = client.createSession(SessionCreateParams()).sessionId
            val auth = multiAgent.deriveSwarmAuthorization(
                TreeId(rootSid), SessionId(rootSid), AgentPreset.WORKER,
                profileConstraint = SwarmProfileConstraint(allowedTools = setOf("fs__*")),
            ).encodeJson()
            val asg = multiAgent.executionService.launchAssignment(AssignmentSpec(
                OperationId("op-wc"), SessionId(rootSid), ExecutionMode.ONE_SHOT, "wc",
                preset = AgentPreset.WORKER, brief = "b", authorizationJson = auth, autoLaunch = false,
            ))
            client.subscribe(asg.childSessionId)
            val done = scope.async(start = CoroutineStart.UNDISPATCHED) {
                client.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == asg.childSessionId }
            }
            client.startTurn(TurnStartParams(asg.childSessionId, "try wildcard"))
            withTimeout(5_000L) { done.await() }
            assertEquals(1, fsHits.get(), "Legitimate fs__read_file must succeed under fs__* wildcard allowlist")
            assertEquals(0, spoofHits.get(), "Spoofed provider 'other' literal 'fs__read_file' must be blocked under fs__*")
        } finally { client.close(); server.shutdown() }
    }

    @Test
    fun recoveryListenerCanLaunchFollowupAssignmentWithoutDeadlock() = withDiskScope("p2r5-reent-") { dir, scope ->
        val store1 = openFlog(dir)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = simpleModel("done1"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope)
        val (tid, rootId) = try {
            val r = rt1.createSession(SessionOptions(title = "r"))
            val a = exec1.launchAssignment(AssignmentSpec(OperationId("op-r1"), r.id, ExecutionMode.ONE_SHOT, "w1", brief = "b", autoLaunch = false))
            rt1.openSession(SessionId(a.childSessionId)).startTurn(cc.noharry.agent.TurnInput.text("b"), binding = cc.noharry.agent.session.TurnExecutionBinding(requestId = ExecutionRecovery.defaultRequestId(a.assignmentId, "a1"))).await()
            TreeId(r.id.value) to r.id
        } finally { exec1.shutdown(); rt1.shutdown(); store1.close() }

        val store2 = openFlog(dir)
        val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = simpleModel("done2"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val followupLaunched = CompletableDeferred<Boolean>()
        lateinit var exec2: ChildExecutionService
        exec2 = ChildExecutionService(rt2, scope, listener = object : ExecutionEventListener {
            override suspend fun onResultSettled(treeId: TreeId, record: AssignmentRecord, result: AssignmentResult) {
                if (record.handle == "w1") {
                    exec2.launchAssignment(AssignmentSpec(OperationId("op-r2"), rootId, ExecutionMode.ONE_SHOT, "w2", brief = "b2", autoLaunch = false))
                    followupLaunched.complete(true)
                }
            }
        })
        try {
            withTimeout(5_000L) { exec2.recoverTree(tid) }
            assertTrue(withTimeout(5_000L) { followupLaunched.await() })
        } finally { exec2.shutdown(); rt2.shutdown(); store2.close() }
    }

    private suspend fun seedStrandedFailedWake(dir: File, scope: CoroutineScope): Pair<TreeId, String> {
        val store1 = openFlog(dir)
        val failWake = AtomicBoolean(false)
        val model1 = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (failWake.get()) throw IllegalStateException("model boom")
                emit(ModelEvent.TextDelta("init-ok")); emit(ModelEvent.Completed)
            }
        }
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = model1, defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope)
        val board1 = BoardService(rt1.scopedExtensions(setOf(cc.noharry.agent.kit.board.BoardNamespaces.BOARD, cc.noharry.agent.kit.board.BoardNamespaces.MAILBOX)))
        val coord1 = SwarmCoordinator(rt1, exec1, board1, scope)
        return try {
            val root = rt1.createSession(SessionOptions(title = "root"))
            val t = TreeId(root.id.value)
            val m = coord1.addMember(t, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "init"))
            awaitCondition { board1.snapshot(t).members[m.memberId]?.state == BoardMemberState.PARKED }
            val rec = requireNotNull(board1.snapshot(t).members[m.memberId])
            val post = board1.postMessage(t, "coordinator", "@w1 trigger fail", fromName = "coordinator") as BoardMutationResult.Applied
            val wakeId = "wake:${rec.memberId}:${rec.generation}"
            board1.reserveWake(t, wakeId, rec.memberId, rec.generation, rec.parkedSinceSeq ?: 0L, post.assignedSeq, listOf(post.assignedSeq), post.headSeq)
            failWake.set(true)
            rt1.openSession(SessionId(rec.sessionId)).startTurn(cc.noharry.agent.TurnInput.text("trigger fail"), binding = cc.noharry.agent.session.TurnExecutionBinding(requestId = wakeId)).await()
            board1.completeWake(t, wakeId, rec.memberId, rec.generation)
            t to m.memberId
        } finally { coord1.shutdown(); exec1.shutdown(); rt1.shutdown(); store1.close() }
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
