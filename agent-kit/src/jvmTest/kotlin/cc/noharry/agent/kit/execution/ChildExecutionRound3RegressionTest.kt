@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.execution

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.appserver.core.AppServer
import cc.noharry.agent.appserver.core.AppServerConfig
import cc.noharry.agent.appserver.core.PermissionIntersector
import cc.noharry.agent.appserver.core.ProfilePermissionPolicy
import cc.noharry.agent.appserver.multiagent.MultiAgentPlugin
import cc.noharry.agent.appserver.multiagent.MultiAgentPluginConfig
import cc.noharry.agent.appserver.multiagent.SwarmAuthorization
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
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.subagent.SubagentToolProvider
import cc.noharry.agent.kit.swarm.SwarmCoordinator
import cc.noharry.agent.kit.swarm.SwarmMemberSpec
import cc.noharry.agent.kit.swarm.SwarmToolProvider
import cc.noharry.agent.model.WireModelClientFactory
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.InvocationRef
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRef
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
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout

/** Regression tests for all Phase 2 Round-3 Codex findings (P1-2..P1-10 and P2-11..P2-15). */
class ChildExecutionRound3RegressionTest {
    @Test
    fun idempotentRpcRetryFromPermissiveConnectionDoesNotWidenChildConstraints() = runBlocking {
        val turnEntered = CompletableDeferred<Unit>()
        val releaseTurn = CompletableDeferred<Unit>()
        val capturedAuth = CompletableDeferred<SwarmAuthorization>()
        lateinit var multiAgent: MultiAgentPlugin
        val probe = singleToolProvider("probe", "spawn_check", "READ_ONLY") { _, ctx ->
            turnEntered.complete(Unit)
            releaseTurn.await()
            val sid = SessionId(ctx.sessionId)
            val tid = requireNotNull(ctx.turnId)
            capturedAuth.complete(multiAgent.deriveSwarmAuthorization(TreeId(sid.value), sid, AgentPreset.WORKER, turnId = tid))
            ToolCallResult(true, """{"ok":true}""")
        }
        val model = roundScriptedModel { round ->
            if (round == 1) listOf(ModelEvent.ToolCall("c1", "spawn_check", "{}"), ModelEvent.Completed)
            else listOf(ModelEvent.TextDelta("done"), ModelEvent.Completed)
        }
        val (server, ma) = newServer(MemorySessionStore(), model, listOf(probe))
        multiAgent = ma
        server.start()
        val cRestrict = connectClient(server, "c-restrict", allowShell = false, allowFileEdit = false)
        val cBroad = connectClient(server, "c-broad", allowShell = true, allowFileEdit = true)
        try {
            val created = cRestrict.createSession(SessionCreateParams(title = "root"))
            cRestrict.subscribe(created.sessionId)
            cRestrict.startTurn(TurnStartParams(created.sessionId, "go", requestId = "same-req-1"))
            turnEntered.await()
            cBroad.startTurn(TurnStartParams(created.sessionId, "go", requestId = "same-req-1"))
            releaseTurn.complete(Unit)
            val auth = withTimeout(5_000L) { capturedAuth.await() }
            assertFalse(auth.allowShell, "Idempotent retry from broader connection must not widen allowShell")
            assertFalse(auth.allowFileEdit, "Idempotent retry from broader connection must not widen allowFileEdit")
        } finally { releaseTurn.complete(Unit); cRestrict.close(); cBroad.close(); server.shutdown() }
    }

    @Test
    fun directChildRpcEnforcesPersistedExplorerProfilePolicyEvenWithOpenAuthAllowlist() = runBlocking {
        val executed = CopyOnWriteArrayList<String>()
        val tools = singleToolProvider("custom", "custom_secret_tool", "READ_ONLY") { _, _ ->
            executed += "custom_secret_tool"; ToolCallResult(true, """{"ok":true}""")
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                val txt = request.messages.joinToString("\n") { it.content }
                if ("call custom tool" in txt && request.messages.none { it.role == "tool" }) {
                    emit(ModelEvent.ToolCall("c1", "custom_secret_tool", "{}")); emit(ModelEvent.Completed)
                } else { emit(ModelEvent.TextDelta("done")); emit(ModelEvent.Completed) }
            }
        }
        val (server, multiAgent) = newServer(MemorySessionStore(), model, listOf(tools))
        server.start()
        val client = connectClient(server, "c-direct", allowShell = true, allowFileEdit = true)
        try {
            val root = client.createSession(SessionCreateParams(title = "root"))
            val tid = TreeId(root.sessionId)
            val openAuth = SwarmAuthorization.deriveMonotonic(
                profilePolicy = server.config.profilePolicy, presetName = "EXPLORER", nowMillis = 1_000L,
            ).copy(allowedTools = null)
            val added = multiAgent.swarmCoordinator.addMember(
                tid, SessionId(root.sessionId),
                SwarmMemberSpec("exp", AgentPreset.EXPLORER, "explore", authorizationJson = openAuth.encodeJson()),
            )
            multiAgent.executionService.awaitAssignment(tid, requireNotNull(added.assignmentId), timeoutMillis = 5_000L)
            executed.clear()
            client.subscribe(added.sessionId)
            val done = async(start = CoroutineStart.UNDISPATCHED) {
                client.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == added.sessionId }
            }
            client.startTurn(TurnStartParams(added.sessionId, "call custom tool"))
            withTimeout(5_000L) { done.await() }
            assertTrue(executed.isEmpty(), "Explorer policyJson allowlist must block tools outside explorer allowlist on direct RPC")
        } finally { client.close(); server.shutdown() }
    }

    @Test
    fun nestedSubagentDuringSwarmWakeInheritsShorterPerWakeDeadline() = runBlocking {
        val now = AtomicLong(10_000L)
        lateinit var multiAgent: MultiAgentPlugin
        val childAuthCaptured = CompletableDeferred<SwarmAuthorization>()
        val spawnHelper = singleToolProvider("helper", "spawn_nested", "MUTATING") { _, ctx ->
            val parentId = SessionId(ctx.sessionId)
            val spec = AssignmentSpec(
                OperationId("nested-1"), parentId, ExecutionMode.ONE_SHOT, "nested",
                preset = AgentPreset.EXPLORER, brief = "sub", autoLaunch = false, parentTurnId = ctx.turnId,
            )
            val rec = multiAgent.executionService.launchAssignment(spec)
            childAuthCaptured.complete(requireNotNull(SwarmAuthorization.decodeJsonOrNull(rec.authorizationJson)))
            ToolCallResult(true, """{"ok":true}""")
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                val txt = request.messages.joinToString("\n") { it.content }
                if ("TRIGGER_NESTED" in txt && request.messages.none { it.role == "tool" }) {
                    emit(ModelEvent.ToolCall("c1", "spawn_nested", "{}")); emit(ModelEvent.Completed)
                } else { emit(ModelEvent.TextDelta("done")); emit(ModelEvent.Completed) }
            }
        }
        val (server, ma) = newServer(MemorySessionStore(), model, listOf(spawnHelper), nowMillis = { now.get() })
        multiAgent = ma
        server.start()
        try {
            val root = server.agentRuntime.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val auth = SwarmAuthorization.deriveMonotonic(
                profilePolicy = server.config.profilePolicy, presetName = "WORKER", nowMillis = now.get(),
                lifetimeMillis = 600_000L, perWakeDeadlineMillis = 5_000L, maxDepth = 2,
            )
            val added = multiAgent.swarmCoordinator.addMember(
                tid, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "initial", authorizationJson = auth.encodeJson()),
            )
            awaitCondition { multiAgent.swarmCoordinator.status(tid).parkedCount == 1 }
            multiAgent.swarmCoordinator.postMessage(tid, root.id, "@w1 TRIGGER_NESTED")
            val nestedAuth = withTimeout(5_000L) { childAuthCaptured.await() }
            assertEquals(15_000L, nestedAuth.expiresAtEpochMillis, "Nested child must inherit shorter per-wake deadline (15_000), not 610_000")
        } finally { server.shutdown() }
    }

    @Test
    fun partialDeliveryClaimFailureFailsAwaitResultsAndAwaitSubagentWithoutPartialReceipts() = runBlocking {
        val failNextClaim = AtomicBoolean(false)
        val store = InterceptingSessionStore(MemorySessionStore(), onCommit = { change ->
            if ("exec:claim:" in change.operationId.value && failNextClaim.get()) CommitResult.StoreBusy else null
        })
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = simpleTextModel("ok-out"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        val board = newBoard(store, rt)
        val coord = SwarmCoordinator(rt, exec, board, scope)
        val swarmTools = SwarmToolProvider(rt, coord)
        val subTools = SubagentToolProvider(rt, exec)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val m1 = coord.addMember(tid, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "task1"))
            exec.awaitAssignment(tid, requireNotNull(m1.assignmentId), timeoutMillis = 5_000L)
            val oneShot = exec.launchAssignment(AssignmentSpec(OperationId("os-1"), root.id, ExecutionMode.ONE_SHOT, "s1", brief = "do", deliveryNamespace = subTools.providerId))
            exec.awaitAssignment(tid, oneShot.assignmentId, timeoutMillis = 5_000L)
            failNextClaim.set(true)
            val swarmInv = InvocationRef(root.id, TurnId("t1"), "sp1", "c1", swarmTools.providerId, 1, "op-sw")
            val swarmCtx = ToolCallContext(root.id.value, "run1", "t1", origin = null, turnId = TurnId("t1"), invocationRef = swarmInv)
            val swarmRes = swarmTools.callTool(SwarmToolProvider.TOOL_AWAIT_RESULTS, "{}", swarmCtx)
            assertFalse(swarmRes.success, "await_results must fail when delivery claim fails")
            assertTrue(swarmRes.consumptionReceipts.isEmpty())
            val subInv = InvocationRef(root.id, TurnId("t1"), "sp1", "c2", subTools.providerId, 1, "op-sub")
            val subCtx = ToolCallContext(root.id.value, "run1", "t1", origin = null, turnId = TurnId("t1"), invocationRef = subInv)
            val subRes = subTools.callTool(SubagentToolProvider.TOOL_AWAIT, """{"assignment_id":"${oneShot.assignmentId}"}""", subCtx)
            assertFalse(subRes.success, "await_subagent must fail when delivery claim fails")
            assertTrue(subRes.consumptionReceipts.isEmpty())
        } finally { coord.shutdown(); exec.shutdown(); rt.shutdown(); scope.cancel() }
    }

    @Test
    fun closeMemberFailsWhenAssignmentCancellationFailsAndRecoveryCancelsClosedMembers() = runBlocking {
        val failCancel = AtomicBoolean(false)
        val store = InterceptingSessionStore(MemorySessionStore(), onCommit = { change ->
            if ("exec:cancel:" in change.operationId.value && failCancel.get()) CommitResult.StoreBusy else null
        })
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = simpleTextModel("hi"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        val board = newBoard(store, rt)
        val coord = SwarmCoordinator(rt, exec, board, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val added = coord.addMember(tid, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "go"))
            val aid = requireNotNull(added.assignmentId)
            exec.awaitAssignment(tid, aid, timeoutMillis = 5_000L)
            failCancel.set(true)
            assertFalse(coord.closeMember(tid, "w1", "stop"), "closeMember must not report success when assignment cancellation fails")
            assertNotEquals(BoardMemberState.CLOSED, board.snapshot(tid).members[added.memberId]?.state)
            failCancel.set(false)
            // Simulate a crash-pre-closed board member whose assignment was not yet cancelled.
            board.closeMember(tid, added.memberId, "pre-closed")
            coord.recoverTree(tid)
            assertEquals(AssignmentState.CANCELLED, exec.snapshot(tid).assignments[aid]?.state)
        } finally { coord.shutdown(); exec.shutdown(); rt.shutdown(); scope.cancel() }
    }

    @Test
    fun orphanCleanupAllowsSubsequentRegistrationRetryAtSameBoardHead() = withDiskScope("p2r3-orphan-") { dir, scope ->
        val store1 = openFlog(dir)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = simpleTextModel("ok"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope)
        val (tid, rootId) = try {
            val root = rt1.createSession(SessionOptions(title = "root"))
            val t = TreeId(root.id.value)
            exec1.launchAssignment(AssignmentSpec(
                OperationId("swarm:add:${t.value}:arch:0"), root.id, ExecutionMode.PERSISTENT, "arch",
                preferredHandle = "arch", preset = AgentPreset.WORKER, brief = "analyze",
                deliveryNamespace = SwarmToolProvider.DEFAULT_PROVIDER_ID, autoLaunch = false,
            ))
            t to root.id
        } finally { exec1.shutdown(); rt1.shutdown(); store1.close() }

        val store2 = openFlog(dir)
        val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = simpleTextModel("fresh-ok"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec2 = ChildExecutionService(rt2, scope)
        val coord2 = SwarmCoordinator(rt2, exec2, newBoard(store2, rt2), scope)
        try {
            coord2.recoverTree(tid)
            val added = coord2.addMember(tid, rootId, SwarmMemberSpec("arch", AgentPreset.WORKER, "analyze"))
            val result = exec2.awaitAssignment(tid, requireNotNull(added.assignmentId), timeoutMillis = 5_000L)
            assertEquals(AssignmentResultStatus.SUCCEEDED, result?.status)
            assertEquals("fresh-ok", result?.effectiveOutput())
        } finally { coord2.shutdown(); exec2.shutdown(); rt2.shutdown(); store2.close() }
    }

    @Test
    fun notStartedWakeRecoverySucceedsEvenWhenAdditionalMessagesChangePromptPreview() = withDiskScope("p2r3-wake-") { dir, scope ->
        val store1 = openFlog(dir)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = simpleTextModel("init-ok"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope)
        val board1 = newBoard(store1, rt1)
        val coord1 = SwarmCoordinator(rt1, exec1, board1, scope)
        val (tid, memberId) = try {
            val root = rt1.createSession(SessionOptions(title = "root"))
            val t = TreeId(root.id.value)
            val added = coord1.addMember(t, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "init"))
            val aid = requireNotNull(added.assignmentId)
            awaitCondition { board1.snapshot(t).members[added.memberId]?.state == BoardMemberState.PARKED }
            val m = requireNotNull(board1.snapshot(t).members[added.memberId])
            val post1 = board1.postMessage(t, "coordinator", "@w1 first wake task", fromName = "coordinator") as BoardMutationResult.Applied
            val wakeId = "wake:${m.memberId}:${m.generation}"
            board1.reserveWake(t, wakeId, m.memberId, m.generation, m.parkedSinceSeq ?: 0L, post1.assignedSeq, listOf(post1.assignedSeq), post1.headSeq)
            val ext = rt1.scopedExtensions(setOf(ExecutionNamespaces.EXECUTION))
            val payload = ExecutionProjection.json.encodeToString(AttemptStartedPayload.serializer(), AttemptStartedPayload(aid, "g${m.generation}", wakeId, "ORIGINAL_PREVIEW"))
            ext.commit(t, ExtensionBatch(OperationId("exec:start:$aid:g${m.generation}"), events = listOf(ExtensionWrite(ExecutionNamespaces.STREAM, ExecutionNamespaces.EXECUTION, ExecutionNamespaces.EVENT_ATTEMPT_STARTED, payload))))
            board1.postMessage(t, "coordinator", "@w1 extra unread message changing remaining count", fromName = "coordinator")
            t to added.memberId
        } finally { coord1.shutdown(); exec1.shutdown(); rt1.shutdown(); store1.close() }

        val store2 = openFlog(dir)
        val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = simpleTextModel("woke-ok"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec2 = ChildExecutionService(rt2, scope)
        val board2 = newBoard(store2, rt2)
        val coord2 = SwarmCoordinator(rt2, exec2, board2, scope)
        try {
            coord2.recoverTree(tid)
            val aid = "asg:${requireNotNull(board2.snapshot(tid).members[memberId]).sessionId}"
            val res = withTimeout(5_000L) { exec2.awaitAssignment(tid, aid, timeoutMillis = 5_000L) }
            assertEquals(AssignmentResultStatus.SUCCEEDED, res?.status)
            awaitCondition { board2.snapshot(tid).pendingWakes().isEmpty() }
            assertTrue(board2.snapshot(tid).pendingWakes().isEmpty(), "Reserved wake must complete cleanly without digest conflict")
        } finally { coord2.shutdown(); exec2.shutdown(); rt2.shutdown(); store2.close() }
    }

    @Test
    fun reusedRequestIdAcrossAttemptsRejectedUpfrontAndConflictSettledOnRecovery() = runBlocking {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val rt = DefaultAgentRuntime(MemorySessionStore(), RuntimeConfig(modelClient = simpleTextModel("g0-answer"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val rec = exec.launchAssignment(AssignmentSpec(OperationId("op-req-reuse"), root.id, ExecutionMode.PERSISTENT, "w1", brief = "prompt-A", initialRequestId = "shared-req"))
            assertEquals(AssignmentResultStatus.SUCCEEDED, exec.awaitAssignment(tid, rec.assignmentId, timeoutMillis = 5_000L)?.status)
            assertFailsWith<IllegalArgumentException> { exec.launchAttempt(tid, rec.assignmentId, "g1", "shared-req", "DIFFERENT_PROMPT_B") }
            // Simulate a pre-existing conflicting attempt.started record committed before crash: recovery must NOT reuse g0's answer.
            val ext = rt.scopedExtensions(setOf(ExecutionNamespaces.EXECUTION))
            val payload = ExecutionProjection.json.encodeToString(AttemptStartedPayload.serializer(), AttemptStartedPayload(rec.assignmentId, "g1", "shared-req", "DIFFERENT_PROMPT_B"))
            ext.commit(tid, ExtensionBatch(OperationId("exec:start:${rec.assignmentId}:g1"), events = listOf(ExtensionWrite(ExecutionNamespaces.STREAM, ExecutionNamespaces.EXECUTION, ExecutionNamespaces.EVENT_ATTEMPT_STARTED, payload))))
            exec.recoverTree(tid)
            val g1Res = exec.snapshot(tid).assignments[rec.assignmentId]?.latestResult
            assertEquals(AssignmentResultStatus.FAILED, g1Res?.status, "Conflicting recovered requestId must settle as FAILED, never prior SUCCEEDED")
            assertEquals("REQUEST_ID_CONFLICT", g1Res?.errorCode)
            assertNotEquals("g0-answer", g1Res?.summary)
        } finally { exec.shutdown(); rt.shutdown(); scope.cancel() }
    }

    @Test
    fun transientInspectFailurePropagatesInsteadOfCancellingActiveAssignment() = runBlocking {
        val failInspect = AtomicBoolean(false)
        val store = InterceptingSessionStore(MemorySessionStore(), onGetSummary = {
            if (failInspect.get()) throw IllegalStateException("transient storage I/O error")
        })
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = simpleTextModel("ok"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val rec = exec.launchAssignment(AssignmentSpec(OperationId("op-io"), root.id, ExecutionMode.ONE_SHOT, "w1", brief = "work", autoLaunch = false))
            failInspect.set(true)
            assertFailsWith<IllegalStateException> { exec.recoverTree(tid) }
            failInspect.set(false)
            assertEquals(AssignmentState.CREATED, exec.snapshot(tid).assignments[rec.assignmentId]?.state)
        } finally { exec.shutdown(); rt.shutdown(); scope.cancel() }
    }

    @Test
    fun p2HardeningColonClaimModelFingerprintProviderAllowlistCancelledAwaitAndNamespaceIsolation() = runBlocking {
        assertEquals(emptySet<String>(), PermissionIntersector.intersectProviderAllowLists(setOf("trusted"), setOf("other__trusted")))
        assertEquals(setOf("trusted"), PermissionIntersector.intersectProviderAllowLists(setOf("trusted"), setOf("trusted", "other")))

        val store = MemorySessionStore()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = simpleTextModel("ans"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        val coord = SwarmCoordinator(rt, exec, newBoard(store, rt), scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val s1 = AssignmentSpec(OperationId("op-fp"), root.id, ExecutionMode.ONE_SHOT, "w", brief = "b", autoLaunch = false, sessionOptions = SessionOptions(model = ModelRef("p", "a/b", "c")))
            exec.launchAssignment(s1)
            assertFailsWith<IllegalStateException> { exec.launchAssignment(s1.copy(sessionOptions = SessionOptions(model = ModelRef("p", "a", "b/c")))) }

            assertFailsWith<IllegalArgumentException> { exec.claimDeliveryForConsumption(tid, "asg:foo", root.id.value, "tok", expectedAttemptId = "bar:a1") }

            val foreign = exec.launchAssignment(AssignmentSpec(OperationId("op-foreign"), root.id, ExecutionMode.PERSISTENT, "dag", brief = "dag-step", deliveryNamespace = ExecutionNamespaces.EXECUTION))
            exec.awaitAssignment(tid, foreign.assignmentId, timeoutMillis = 5_000L)
            assertTrue(coord.unconsumedSettledResults(tid).isEmpty(), "Non-swarm persistent assignments must not leak into swarm unconsumed results")

            assertTrue(exec.cancelAssignment(tid, foreign.assignmentId, "aborted"))
            assertEquals(AssignmentResultStatus.CANCELLED, exec.awaitAssignment(tid, foreign.assignmentId)?.status)
        } finally { coord.shutdown(); exec.shutdown(); rt.shutdown(); scope.cancel() }
    }

    private fun newBoard(store: SessionStore, rt: DefaultAgentRuntime): BoardService =
        BoardService(store, BoardService.contributionSubmitter { tid, c -> rt.contributeExtension(SessionId(tid.value), c) })

    private fun newServer(store: SessionStore, model: ModelClient, providers: List<ToolProvider>, nowMillis: () -> Long = { System.currentTimeMillis() }): Pair<AppServer, MultiAgentPlugin> {
        val multiAgent = MultiAgentPlugin(MultiAgentPluginConfig(enableSwarmTools = true, maxDepth = 2))
        val server = AppServer(
            AppServerConfig(
                store = store,
                clientFactory = WireModelClientFactory { model },
                profilePolicy = ProfilePermissionPolicy(maxApprovalPolicy = ApprovalPolicy.APPROVE_ALL, shellEnabled = true, fileEditEnabled = true),
                toolProviders = providers,
                initialProviderId = "openai", initialBaseUrl = "https://api.openai.com/v1", initialModel = "gpt-5",
                plugins = listOf(multiAgent), maxSubagentDepth = 2, nowMillis = nowMillis,
            ),
        )
        return server to multiAgent
    }

    private suspend fun connectClient(server: AppServer, id: String, allowShell: Boolean, allowFileEdit: Boolean): AppClient {
        val (clientCh, serverCh) = InProcessChannels.pair(capacity = 256)
        server.attach(serverCh, id)
        val client = AppClient(clientCh, CoroutineScope(SupervisorJob() + Dispatchers.Default))
        client.initialize(InitializeParams("tui", ceiling = ConnectionCeilingDto(interactive = true, maxApprovalMode = ApprovalMode.APPROVE_ALL, allowShell = allowShell, allowFileEdit = allowFileEdit)))
        return client
    }

    private fun singleToolProvider(pid: String, name: String, effect: String, handler: suspend (String, ToolCallContext) -> ToolCallResult): ToolProvider =
        object : ToolProvider {
            override val providerId: String = pid
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override suspend fun listTools() = listOf(ToolDescriptor(name, name, """{"type":"object"}""", effectKind = effect))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) = handler(argumentsJson, context)
        }

    private fun roundScriptedModel(fn: suspend (Int) -> List<ModelEvent>): ModelClient {
        val r = AtomicInteger(0)
        return object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { fn(r.incrementAndGet()).forEach { emit(it) } }
        }
    }

    private fun simpleTextModel(text: String): ModelClient = object : ModelClient {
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
        while (System.currentTimeMillis() < end) {
            if (predicate()) return
            kotlinx.coroutines.delay(20L)
        }
        error("Condition not satisfied within ${timeoutMs}ms.")
    }

    private class InterceptingSessionStore(
        private val delegate: SessionStore,
        private val onCommit: (SessionChange) -> CommitResult? = { null },
        private val onGetSummary: (SessionId) -> Unit = {},
    ) : SessionStore by delegate {
        override suspend fun commit(treeId: TreeId, change: SessionChange): CommitResult =
            onCommit(change) ?: delegate.commit(treeId, change)
        override suspend fun getSummary(sessionId: SessionId, includeDeleted: Boolean) =
            delegate.getSummary(sessionId, includeDeleted).also { onGetSummary(sessionId) }
    }
}
