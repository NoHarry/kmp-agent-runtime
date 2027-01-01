@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.execution

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.appserver.core.AppServer
import cc.noharry.agent.appserver.core.AppServerConfig
import cc.noharry.agent.appserver.core.PermissionIntersector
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
import cc.noharry.agent.kit.board.BoardService
import cc.noharry.agent.kit.subagent.AgentHostProfileCeiling
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.subagent.AgentProfileLoader
import cc.noharry.agent.kit.swarm.SwarmCoordinator
import cc.noharry.agent.kit.swarm.SwarmMemberSpec
import cc.noharry.agent.kit.swarm.SwarmToolProvider
import cc.noharry.agent.model.WireModelClientFactory
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.JournalEntry
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.TurnExecutionBinding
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
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.file.engine.FlogSessionStore
import cc.noharry.agent.store.file.platform.FlogConfig
import java.io.File
import java.nio.file.Files
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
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

/** Deterministic concurrency, crash-recovery, and monotonicity regression suite for Phase 2 hardening. */
class ChildExecutionHardeningTest {
    @Test
    fun idempotentLaunchValidatesFullSpecAndRecoveryReplaysDistinctInitialPrompt() = withDiskScope("p2h-prompt-") { dir, scope ->
        val seenPrompts = CopyOnWriteArrayList<String>()
        val store1 = openFlog(dir)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = captureModel(seenPrompts), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope)
        val (treeId, asgId) = try {
            val root = rt1.createSession(SessionOptions(title = "root"))
            val spec = AssignmentSpec(
                operationId = OperationId("op-full-spec"), parentSessionId = root.id, mode = ExecutionMode.ONE_SHOT,
                displayName = "worker", preset = AgentPreset.WORKER, brief = "short-summary",
                initialPrompt = "FULL_DISTINCT_PROMPT_BODY_" + "X".repeat(260), autoLaunch = false,
            )
            val created = exec1.launchAssignment(spec)
            assertEquals(created.assignmentId, exec1.launchAssignment(spec).assignmentId)
            assertFailsWith<IllegalStateException> { exec1.launchAssignment(spec.copy(initialPrompt = "CHANGED_PROMPT")) }
            assertFailsWith<IllegalStateException> { exec1.launchAssignment(spec.copy(workspaceId = "ws-other")) }
            assertFailsWith<IllegalStateException> { exec1.launchAssignment(spec.copy(autoLaunch = true)) }
            TreeId(root.id.value) to created.assignmentId
        } finally { exec1.shutdown(); rt1.shutdown(); store1.close() }

        val store2 = openFlog(dir)
        val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = captureModel(seenPrompts), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec2 = ChildExecutionService(rt2, scope)
        try {
            exec2.recoverTree(treeId)
            val res = assertNotNull(exec2.awaitAssignment(treeId, asgId, 5_000L))
            assertEquals(AssignmentResultStatus.SUCCEEDED, res.status)
            assertTrue(seenPrompts.any { it.startsWith("FULL_DISTINCT_PROMPT_BODY_") && it.length > 260 })
        } finally { exec2.shutdown(); rt2.shutdown(); store2.close() }
    }

    @Test
    fun concurrentLaunchAttemptRunsOnceAndAttemptScopedClaimNeverConsumesNewerWake() = withDiskScope("p2h-claim-") { dir, scope ->
        val entered = CompletableDeferred<Unit>(); val release = CompletableDeferred<Unit>()
        val runs = AtomicInteger(0)
        val gatedModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                val n = runs.incrementAndGet()
                if (n == 1) { entered.complete(Unit); release.await() }
                emit(ModelEvent.TextDelta("attempt-out-$n")); emit(ModelEvent.Completed)
            }
        }
        val store = openFlog(dir)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = gatedModel, defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL, dispatcher = Dispatchers.Default))
        val exec = ChildExecutionService(rt, scope)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val rec = exec.launchAssignment(AssignmentSpec(OperationId("op-p"), root.id, ExecutionMode.PERSISTENT, "w1", preset = AgentPreset.WORKER, brief = "b", deliveryNamespace = "swarm", autoLaunch = false))
            val d1 = scope.async { exec.launchAttempt(tid, rec.assignmentId, "g0", "req-g0", "wake-0") }
            val d2 = scope.async { exec.launchAttempt(tid, rec.assignmentId, "g0b", "req-g0b", "wake-0b") }
            val outcomes = listOf(d1.await(), d2.await())
            assertEquals(1, outcomes.count { it }, "Only one concurrent launchAttempt may succeed")
            entered.await(); release.complete(Unit)
            val firstRes = assertNotNull(exec.awaitAssignment(tid, rec.assignmentId, 5_000L))
            val firstAttemptId = firstRes.attemptId

            assertTrue(exec.launchAttempt(tid, rec.assignmentId, "g1", "req-g1", "wake-1"))
            awaitCondition { exec.snapshot(tid).assignments[rec.assignmentId]?.latestResult?.attemptId == "g1" }

            val claimOld = assertNotNull(exec.claimDeliveryForConsumption(tid, rec.assignmentId, root.id.value, "tok-old", expectedAttemptId = firstAttemptId))
            assertEquals("del:${rec.assignmentId}:$firstAttemptId", claimOld.deliveryId.value)
            val ext = rt.scopedExtensions(setOf("swarm"))
            val pendingIds = ext.pendingWork(tid, ExtensionStream("swarm.delivery")).map { it.deliveryId.value }.toSet()
            assertTrue("del:${rec.assignmentId}:g1" in pendingIds, "Newer attempt g1 must remain unconsumed")
        } finally { release.complete(Unit); exec.shutdown(); rt.shutdown(); store.close() }
    }

    @Test
    fun durableExplicitReportSurvivesCrashAndPeerDmNeverBecomesCoordinatorReport() = withDiskScope("p2h-dm-") { dir, scope ->
        val (treeId, orphanId, crashAssignId) = seedExplicitReportAndOrphanCrash(dir, scope)
        val store2 = openFlog(dir)
        val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = simpleModel("ok"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec2 = ChildExecutionService(rt2, scope)
        val board2 = BoardService(store2, BoardService.contributionSubmitter { tid, c -> rt2.contributeExtension(SessionId(tid.value), c) })
        val coord2 = SwarmCoordinator(rt2, exec2, board2, scope)
        try {
            coord2.recoverTree(treeId)
            val snap = exec2.snapshot(treeId)
            assertEquals(AssignmentState.CANCELLED, snap.assignments[orphanId]?.state)
            val recovered = assertNotNull(snap.assignments[crashAssignId]?.latestResult)
            assertEquals(AssignmentResultStatus.SUCCEEDED, recovered.status)
            assertEquals("durable-explicit-summary", recovered.effectiveOutput())
            assertEquals(77L, recovered.boardMessageSeq)
        } finally { coord2.shutdown(); exec2.shutdown(); rt2.shutdown(); store2.close() }
    }

    private suspend fun seedExplicitReportAndOrphanCrash(dir: File, scope: CoroutineScope): Triple<TreeId, String, String> {
        val store1 = openFlog(dir)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = simpleModel("ok"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope)
        val board1 = BoardService(store1, BoardService.contributionSubmitter { tid, c -> rt1.contributeExtension(SessionId(tid.value), c) })
        val coord1 = SwarmCoordinator(rt1, exec1, board1, scope)
        val tools1 = SwarmToolProvider(rt1, coord1)
        return try {
            val root = rt1.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            val m1 = coord1.addMember(tid, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "work1"))
            val m2 = coord1.addMember(tid, root.id, SwarmMemberSpec("w2", AgentPreset.WORKER, "work2"))
            awaitCondition { coord1.status(tid).parkedCount == 2 }
            coord1.postMessage(tid, SessionId(m1.sessionId), "private-secret-for-w2", directedTo = m2.memberId)
            val badPark = tools1.callTool("report_and_park", "{}", ToolCallContext(m1.sessionId, "c1", "r1"))
            assertFalse(badPark.success); assertTrue("REPORT_REQUIRED" in badPark.resultJson)
            val oneShot = exec1.launchAssignment(AssignmentSpec(OperationId("op-os"), root.id, ExecutionMode.ONE_SHOT, "os", preset = AgentPreset.EXPLORER, brief = "b", autoLaunch = false))
            val badWait = tools1.callTool("wait_for_updates", "{}", ToolCallContext(oneShot.childSessionId, "c2", "r2"))
            assertFalse(badWait.success); assertTrue("UNAUTHORIZED_WAIT_FOR_UPDATES" in badWait.resultJson)
            val orphan = exec1.launchAssignment(AssignmentSpec(OperationId("op-orph"), root.id, ExecutionMode.PERSISTENT, "ghost", preset = AgentPreset.WORKER, brief = "b", deliveryNamespace = "swarm", autoLaunch = false))
            val aCrash = exec1.launchAssignment(AssignmentSpec(OperationId("op-exp"), root.id, ExecutionMode.ONE_SHOT, "rep", preset = AgentPreset.WORKER, brief = "b", autoLaunch = false))
            val reqId = ExecutionRecovery.defaultRequestId(aCrash.assignmentId, "a1")
            exec1.recordExplicitReport(tid, aCrash.assignmentId, "a1", "durable-explicit-summary", boardMessageSeq = 77L)
            rt1.openSession(SessionId(aCrash.childSessionId)).startTurn(
                TurnInput.text("go"),
                binding = TurnExecutionBinding(
                    modelClient = toolOnceModel("done-park"), toolProviders = listOf(proposeCompleteTool("done-park")),
                    providerTrustLevels = mapOf("ctl" to cc.noharry.agent.spi.ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY), requestId = reqId,
                ),
            ).await()
            Triple(tid, orphan.assignmentId, aCrash.assignmentId)
        } finally { coord1.shutdown(); exec1.shutdown(); rt1.shutdown(); store1.close() }
    }

    @Test
    fun qualifiedAllowlistsNeverWidenStandaloneEnforcesPresetAndDirectChildRpcRespectsAuth() = withDiskScope("p2h-perm-") { dir, scope ->
        // 1. Provider-qualified allowlists never strip qualifier or widen across providers.
        val profile = AgentProfileLoader.resolveProfile(
            AgentPreset.EXPLORER,
            hostCeiling = AgentHostProfileCeiling(allowedTools = setOf("trusted__read_file")),
        )
        assertEquals(setOf("trusted__read_file"), profile.allowedTools)
        assertTrue(profile.isToolAllowed(ToolId("trusted", "read_file")))
        assertFalse(profile.isToolAllowed(ToolId("other", "read_file")))
        assertEquals(setOf("trusted__read_file"), PermissionIntersector.intersectToolAllowLists(setOf("trusted__read_file"), setOf("read_file")))
        assertEquals(emptySet<String>(), PermissionIntersector.intersectToolAllowLists(setOf("trusted__read_file"), setOf("other__read_file")))
        assertEquals(ToolAccess.None, profile.intersectWith(AgentHostProfileCeiling(allowedTools = setOf("other__read_file"))).toToolAccess())

        // 2. Standalone ChildExecutionService enforces EXPLORER preset fail-closed without bindingFactory.
        val standaloneWrites = AtomicInteger(0)
        val writeProvider = probeTool("fs", "write_file", standaloneWrites)
        val storeSt = openFlog(File(dir, "standalone").apply { mkdirs() })
        val rtSt = DefaultAgentRuntime(storeSt, RuntimeConfig(modelClient = tryToolThenFinishModel("write_file"), toolProviders = listOf(writeProvider), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val execSt = ChildExecutionService(rtSt, scope)
        try {
            val root = rtSt.createSession(SessionOptions(title = "r"))
            val asg = execSt.launchAssignment(AssignmentSpec(OperationId("op-st"), root.id, ExecutionMode.ONE_SHOT, "exp", preset = AgentPreset.EXPLORER, brief = "try-write"))
            val res = assertNotNull(execSt.awaitAssignment(TreeId(root.id.value), asg.assignmentId, 5_000L))
            assertEquals(AssignmentResultStatus.SUCCEEDED, res.status)
            assertEquals(0, standaloneWrites.get(), "Standalone EXPLORER must block write_file without bindingFactory")
        } finally { execSt.shutdown(); rtSt.shutdown(); storeSt.close() }

        // 3. Direct RPC turn/start on a restricted child session cannot widen persisted authorization.
        verifyDirectChildRpcRespectsPersistedAuth(File(dir, "rpc").apply { mkdirs() }, scope)
    }

    private suspend fun verifyDirectChildRpcRespectsPersistedAuth(dir: File, scope: CoroutineScope) {
        val shellCalls = AtomicInteger(0)
        val store = openFlog(dir)
        val multiAgent = MultiAgentPlugin(MultiAgentPluginConfig(enableSwarmTools = true))
        val server = AppServer(
            AppServerConfig(
                store = store, clientFactory = WireModelClientFactory { tryToolThenFinishModel("exec_command") },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, shellEnabled = true, fileEditEnabled = true),
                toolProviders = listOf(probeTool("sh", "exec_command", shellCalls)),
                plugins = listOf(multiAgent),
            ),
        )
        try {
            server.start()
            val (cCh, sCh) = InProcessChannels.pair(capacity = 256)
            server.attach(sCh, "c-direct")
            val client = AppClient(cCh, scope)
            client.initialize(InitializeParams("tui", ceiling = ConnectionCeilingDto(maxApprovalMode = ApprovalMode.APPROVE_ALL, allowShell = true)))
            val rootSid = client.createSession(SessionCreateParams()).sessionId
            val restrictedAuth = multiAgent.deriveSwarmAuthorization(
                TreeId(rootSid), SessionId(rootSid), AgentPreset.WORKER,
                profileConstraint = SwarmProfileConstraint(allowShell = false),
            ).encodeJson()
            val childAsg = multiAgent.executionService.launchAssignment(
                AssignmentSpec(
                    OperationId("op-rpc-child"), SessionId(rootSid), ExecutionMode.ONE_SHOT, "restricted-child",
                    preset = AgentPreset.WORKER, brief = "b", authorizationJson = restrictedAuth, autoLaunch = false,
                ),
            )
            client.subscribe(childAsg.childSessionId)
            val done = scope.async(start = CoroutineStart.UNDISPATCHED) {
                client.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == childAsg.childSessionId }
            }
            client.startTurn(TurnStartParams(childAsg.childSessionId, "direct-followup-shell"))
            withTimeout(5_000L) { done.await() }
            assertEquals(0, shellCalls.get(), "Direct RPC turn/start on child must NOT escape persisted allowShell=false")
            client.close()
        } finally { server.shutdown(); store.close() }
    }

    @Test
    fun legacy102StalledDeliveryDoesNotMarkSubsequentSettledResultConsumed() {
        val entries = listOf(
            JournalEntry.LegacySubagent(1L, null, 10L, "spawned", SessionId("leg-1"), label = "old", deliveryId = "d0"),
            JournalEntry.LegacySubagent(2L, null, 20L, "stalled", SessionId("leg-1"), reportKey = "rk-stall", payload = "slow", deliveryId = "d-stall"),
            JournalEntry.LegacySubagent(3L, null, 30L, "settled", SessionId("leg-1"), status = TurnStatus.COMPLETED, reportKey = "rk-final", payload = "final-answer", deliveryId = "d-final"),
            JournalEntry.LegacySubagent(4L, null, 40L, "delivered", SessionId("leg-1"), reportKey = "rk-stall"),
        )
        val beforeFinalAck = ExecutionProjection.projectLegacySubagents(TreeId("root"), SessionId("root"), entries).single()
        assertEquals(AssignmentState.SETTLED, beforeFinalAck.state)
        assertEquals("final-answer", beforeFinalAck.latestResult?.effectiveOutput())

        val afterFinalAck = ExecutionProjection.projectLegacySubagents(
            TreeId("root"), SessionId("root"),
            entries + JournalEntry.LegacySubagent(5L, null, 50L, "delivered", SessionId("leg-1"), reportKey = "rk-final"),
        ).single()
        assertEquals(AssignmentState.CONSUMED, afterFinalAck.state)
    }

    @Test
    fun standalonePreservesDenyAllAndEnforcesDuplicateProviderQualifiedTools() = withDiskScope("p2h-dupprov-") { dir, scope ->
        val p1Writes = AtomicInteger(0); val p2Writes = AtomicInteger(0)
        val p1 = probeTool("p1", "write_file", p1Writes); val p2 = probeTool("p2", "write_file", p2Writes)
        val storeDeny = openFlog(File(dir, "deny").apply { mkdirs() })
        val rtDeny = DefaultAgentRuntime(storeDeny, RuntimeConfig(modelClient = tryToolThenFinishModel("p1__write_file"), toolProviders = listOf(p1, p2), defaultApprovalPolicy = ApprovalPolicy.DENY_ALL))
        val execDeny = ChildExecutionService(rtDeny, scope)
        try {
            val root = rtDeny.createSession(SessionOptions(title = "r"))
            val a = execDeny.launchAssignment(AssignmentSpec(OperationId("op-deny"), root.id, ExecutionMode.ONE_SHOT, "w", preset = AgentPreset.WORKER, brief = "try"))
            assertEquals(AssignmentResultStatus.SUCCEEDED, execDeny.awaitAssignment(TreeId(root.id.value), a.assignmentId, 5_000L)?.status)
            assertEquals(0, p1Writes.get(), "Standalone WORKER must NOT bypass runtime DENY_ALL")
        } finally { execDeny.shutdown(); rtDeny.shutdown(); storeDeny.close() }

        val storeVer = openFlog(File(dir, "ver").apply { mkdirs() })
        val rtVer = DefaultAgentRuntime(storeVer, RuntimeConfig(modelClient = tryTwoToolsModel("p1__write_file", "p2__write_file"), toolProviders = listOf(p1, p2), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val execVer = ChildExecutionService(rtVer, scope)
        try {
            val root = rtVer.createSession(SessionOptions(title = "r2"))
            val aVer = execVer.launchAssignment(AssignmentSpec(OperationId("op-ver"), root.id, ExecutionMode.ONE_SHOT, "v", preset = AgentPreset.VERIFIER, brief = "try"))
            assertEquals(AssignmentResultStatus.SUCCEEDED, execVer.awaitAssignment(TreeId(root.id.value), aVer.assignmentId, 5_000L)?.status)
            assertEquals(0, p1Writes.get() + p2Writes.get(), "VERIFIER short-name write_file deny must block both p1__write_file and p2__write_file")
            val onlyP1 = AgentProfileLoader.resolveProfile(AgentPreset.WORKER, hostCeiling = AgentHostProfileCeiling(allowedTools = setOf("p1__write_file"), restrictToAllowedTools = true))
            val aP1 = execVer.launchAssignment(AssignmentSpec(OperationId("op-p1"), root.id, ExecutionMode.ONE_SHOT, "p1only", preset = AgentPreset.WORKER, brief = "try", policy = onlyP1))
            assertEquals(AssignmentResultStatus.SUCCEEDED, execVer.awaitAssignment(TreeId(root.id.value), aP1.assignmentId, 5_000L)?.status)
            assertEquals(1, p1Writes.get()); assertEquals(0, p2Writes.get())
        } finally { execVer.shutdown(); rtVer.shutdown(); storeVer.close() }
    }

    @Test
    fun multiAttemptSwarmAwaitResultsReturnsAndAcksAllEarlierAttemptsAndCustomColonIdsIsolated() = withDiskScope("p2h-multi-") { dir, scope ->
        val store = openFlog(dir)
        val n = AtomicInteger(0)
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                val txt = request.messages.joinToString("\n") { listOfNotNull(it.content, it.toolName).joinToString(" ") }
                when {
                    "collect-all" in txt && "await_results" !in txt -> { emit(ModelEvent.ToolCall("a1", "await_results", """{"members":["w1"]}""")); emit(ModelEvent.Completed) }
                    "collect-all" in txt -> { emit(ModelEvent.TextDelta(request.messages.last { it.role == "tool" }.content)); emit(ModelEvent.Completed) }
                    else -> { emit(ModelEvent.TextDelta("wake-payload-${n.incrementAndGet()}")); emit(ModelEvent.Completed) }
                }
            }
        }
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = model, defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        val board = BoardService(store, BoardService.contributionSubmitter { tid, c -> rt.contributeExtension(SessionId(tid.value), c) })
        val coord = SwarmCoordinator(rt, exec, board, scope)
        val tools = SwarmToolProvider(rt, coord)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val tid = TreeId(root.id.value)
            coord.addMember(tid, root.id, SwarmMemberSpec("w1", AgentPreset.WORKER, "initial-work"))
            awaitCondition { coord.status(tid).parkedCount == 1 }
            coord.postMessage(tid, root.id, "@w1 second-wake")
            awaitCondition { coord.unconsumedSettledResults(tid).size == 2 && coord.status(tid).parkedCount == 1 }

            val parentRes = root.startTurn(
                TurnInput.text("collect-all"),
                binding = TurnExecutionBinding(toolProviders = listOf(tools), providerTrustLevels = mapOf("swarm" to cc.noharry.agent.spi.ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY)),
            ).await()
            assertTrue("wake-payload-1" in parentRes.finalResponse && "wake-payload-2" in parentRes.finalResponse, parentRes.finalResponse)
            assertTrue(coord.unconsumedSettledResults(tid).isEmpty())
            assertTrue(rt.scopedExtensions(setOf("swarm")).pendingWork(tid, ExtensionStream("swarm.delivery")).isEmpty())

            val aFoo = exec.launchAssignment(AssignmentSpec(OperationId("op-foo"), root.id, ExecutionMode.ONE_SHOT, "foo", preset = AgentPreset.EXPLORER, brief = "b", sessionOptions = SessionOptions(sessionId = SessionId("foo"))))
            val aFooBar = exec.launchAssignment(AssignmentSpec(OperationId("op-foobar"), root.id, ExecutionMode.ONE_SHOT, "foobar", preset = AgentPreset.EXPLORER, brief = "b", sessionOptions = SessionOptions(sessionId = SessionId("foo:bar"))))
            assertNotNull(exec.awaitAssignment(tid, aFoo.assignmentId, 5_000L))
            assertNotNull(exec.awaitAssignment(tid, aFooBar.assignmentId, 5_000L))
            assertTrue(exec.cancelAssignment(tid, aFoo.assignmentId, "cancel-foo"))
            assertNotNull(exec.claimDeliveryForConsumption(tid, aFooBar.assignmentId, root.id.value, "tok-fb"))
        } finally { coord.shutdown(); exec.shutdown(); rt.shutdown(); store.close() }
    }

    @Test
    fun emptyBoardFirstMemberOrphanRecoversOnSwarmStatusAndMissingChildAuthFailsClosed() = withDiskScope("p2h-empty-") { dir, scope ->
        val store1 = openFlog(dir)
        val ma1 = MultiAgentPlugin(MultiAgentPluginConfig(enableSwarmTools = true))
        val s1 = AppServer(AppServerConfig(store1, WireModelClientFactory { simpleModel("ok") }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL), plugins = listOf(ma1)))
        val (rootSid, orphanId) = try {
            s1.start()
            val root = s1.agentRuntime.createSession(SessionOptions(title = "r"))
            val orph = ma1.executionService.launchAssignment(AssignmentSpec(OperationId("op-first-orph"), root.id, ExecutionMode.PERSISTENT, "first", preset = AgentPreset.WORKER, brief = "b", deliveryNamespace = "swarm", autoLaunch = false))
            root.id.value to orph.assignmentId
        } finally { s1.shutdown(); store1.close() }

        val store2 = openFlog(dir)
        val ma2 = MultiAgentPlugin(MultiAgentPluginConfig(enableSwarmTools = true))
        val s2 = AppServer(AppServerConfig(store2, WireModelClientFactory { simpleModel("ok") }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL), plugins = listOf(ma2)))
        try {
            s2.start()
            val (cCh, sCh) = InProcessChannels.pair(capacity = 256)
            s2.attach(sCh, "c-empty")
            val client = AppClient(cCh, scope).also { it.initialize(InitializeParams("tui")) }
            client.swarmStatus(rootSid)
            assertEquals(AssignmentState.CANCELLED, ma2.executionService.snapshot(TreeId(rootSid)).assignments[orphanId]?.state)

            val rawChild = s2.agentRuntime.sessionTree.createChild(cc.noharry.agent.session.CreateChildRequest(OperationId("op-raw"), SessionId(rootSid))).node.sessionId
            assertFailsWith<Throwable> { client.startTurn(TurnStartParams(rawChild.value, "direct-no-auth")) }
            client.close()
        } finally { s2.shutdown(); store2.close() }
    }

    private fun tryTwoToolsModel(t1: String, t2: String): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val tools = request.messages.count { it.role == "tool" }
            when (tools) {
                0 -> emit(ModelEvent.ToolCall("c1", t1, "{}"))
                1 -> emit(ModelEvent.ToolCall("c2", t2, "{}"))
                else -> emit(ModelEvent.TextDelta("done"))
            }
            emit(ModelEvent.Completed)
        }
    }

    private fun captureModel(sink: MutableList<String>): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            sink += request.messages.lastOrNull { it.role == "user" }?.content.orEmpty()
            emit(ModelEvent.TextDelta("captured")); emit(ModelEvent.Completed)
        }
    }

    private fun simpleModel(reply: String): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { emit(ModelEvent.TextDelta(reply)); emit(ModelEvent.Completed) }
    }

    private fun toolOnceModel(toolName: String): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            if (request.messages.none { it.role == "tool" }) emit(ModelEvent.ToolCall("t1", toolName, "{}"))
            else emit(ModelEvent.TextDelta("after-tool"))
            emit(ModelEvent.Completed)
        }
    }

    private fun tryToolThenFinishModel(toolName: String): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            if (request.messages.none { it.role == "tool" }) emit(ModelEvent.ToolCall("c1", toolName, "{}"))
            else emit(ModelEvent.TextDelta("finished"))
            emit(ModelEvent.Completed)
        }
    }

    private fun proposeCompleteTool(name: String): ToolProvider = object : ToolProvider {
        override val providerId = "ctl"
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override suspend fun listTools() = listOf(ToolDescriptor(name, name, """{"type":"object"}""", effectKind = "MUTATING"))
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext) =
            ToolCallResult(true, """{"ok":true}""", proposeTurnCompletion = true, proposedCompletionText = "parked")
    }

    private fun probeTool(id: String, name: String, counter: AtomicInteger): ToolProvider = object : ToolProvider {
        override val providerId = id
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override suspend fun listTools() = listOf(ToolDescriptor(name, name, """{"type":"object"}""", effectKind = "MUTATING"))
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
            counter.incrementAndGet(); return ToolCallResult(true, """{"ok":true}""")
        }
    }

    private fun openFlog(dir: File): FlogSessionStore =
        FlogSessionStore(dir.absolutePath, FlogConfig(defaultDurability = DurabilityMode.BARRIER_SYNC))

    private fun withDiskScope(prefix: String, block: suspend (File, CoroutineScope) -> Unit) = runBlocking {
        val dir = Files.createTempDirectory(prefix).toFile()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try { block(dir, scope) } finally { scope.cancel(); dir.deleteRecursively() }
    }

    private suspend fun awaitCondition(timeoutMs: Long = 8_000L, predicate: suspend () -> Boolean) {
        val end = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < end) { if (predicate()) return; delay(20L) }
        error("Condition not satisfied within ${timeoutMs}ms.")
    }
}
