@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    cc.noharry.agent.appserver.AppServerPluginApi::class,
)

package cc.noharry.agent.appserver

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.TurnInput
import cc.noharry.agent.appserver.core.AppServer
import cc.noharry.agent.appserver.core.AppServerConfig
import cc.noharry.agent.appserver.core.ProfilePermissionPolicy
import cc.noharry.agent.appserver.multiagent.MultiAgentPlugin
import cc.noharry.agent.appserver.multiagent.MultiAgentPluginConfig
import cc.noharry.agent.appserver.multiagent.SwarmAuthorization
import cc.noharry.agent.appserver.plugin.AppServerPlugin
import cc.noharry.agent.appserver.plugin.HostBackgroundLifecycleHook
import cc.noharry.agent.appserver.plugin.PluginCapability
import cc.noharry.agent.appserver.plugin.PluginGrant
import cc.noharry.agent.appserver.plugin.PluginRegistrar
import cc.noharry.agent.appserver.plugin.PluginRuntimeBridge
import cc.noharry.agent.appserver.protocol.jsonrpc.JsonRpcErrorCodes
import cc.noharry.agent.appserver.protocol.jsonrpc.JsonRpcException
import cc.noharry.agent.appserver.rpc.TerminalProbe
import cc.noharry.agent.appserver.protocol.ApprovalMode
import cc.noharry.agent.appserver.protocol.AssignmentAwaitParams
import cc.noharry.agent.appserver.protocol.AssignmentCancelParams
import cc.noharry.agent.appserver.protocol.AssignmentListParams
import cc.noharry.agent.appserver.protocol.AssignmentReadParams
import cc.noharry.agent.appserver.protocol.AssignmentStateDto
import cc.noharry.agent.appserver.protocol.AssignmentUpdatedNotification
import cc.noharry.agent.appserver.protocol.BoardUpdatedNotification
import cc.noharry.agent.appserver.protocol.ConnectionCeilingDto
import cc.noharry.agent.appserver.protocol.InitializeParams
import cc.noharry.agent.appserver.protocol.ServerNotifications
import cc.noharry.agent.appserver.protocol.SessionCreateParams
import cc.noharry.agent.appserver.protocol.SwarmBoardParams
import cc.noharry.agent.appserver.protocol.SwarmLaunchMemberSpecDto
import cc.noharry.agent.appserver.protocol.SwarmLaunchParams
import cc.noharry.agent.appserver.protocol.SwarmMemberStateDto
import cc.noharry.agent.appserver.protocol.SwarmPostParams
import cc.noharry.agent.appserver.protocol.TurnStartParams
import cc.noharry.agent.appserver.protocol.client.AppClient
import cc.noharry.agent.appserver.protocol.transport.InProcessChannels
import cc.noharry.agent.kit.board.BoardService
import cc.noharry.agent.kit.execution.AssignmentSpec
import cc.noharry.agent.kit.execution.ChildExecutionService
import cc.noharry.agent.kit.execution.ExecutionMode
import cc.noharry.agent.kit.execution.ExecutionRecovery
import cc.noharry.agent.kit.subagent.AgentHostProfileCeiling
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.swarm.SwarmMemberSpec
import cc.noharry.agent.kit.trajectory.TrajectoryProjector
import cc.noharry.agent.model.WireModelClientFactory
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.SteerResult
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.SessionSteerOptions
import cc.noharry.agent.session.TurnEvent
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnHandle
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnResult
import cc.noharry.agent.TurnStatus as RootTurnStatus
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
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.file.engine.FlogSessionStore
import cc.noharry.agent.store.file.platform.FlogConfig
import java.io.File
import java.nio.file.Files
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicInteger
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
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

/** Regression suite for Phase 3 Round-1 Codex findings P1-5..P1-10, P2-1, P2-2, P2-5, P2-6. */
class Phase3Round2RecoveryAndRpcTest {
    private fun attach(server: AppServer, scope: CoroutineScope, id: String): AppClient {
        val (cCh, sCh) = InProcessChannels.pair(capacity = 256)
        server.attach(sCh, id)
        return AppClient(cCh, scope)
    }

    private fun openFlog(dir: File): FlogSessionStore =
        FlogSessionStore(dir.absolutePath, FlogConfig(defaultDurability = DurabilityMode.BARRIER_SYNC))

    private fun simpleModel(reply: String = "ok"): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            emit(ModelEvent.TextDelta(reply)); emit(ModelEvent.Completed)
        }
    }

    private fun gatedModel(release: CompletableDeferred<Unit>, slowTag: String = "hold-slow"): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val txt = request.messages.joinToString("\n") { it.content }
            if (slowTag in txt) release.await()
            emit(ModelEvent.TextDelta("done-$txt".take(40))); emit(ModelEvent.Completed)
        }
    }

    @Test
    fun p1_5_p1_10_crossTreeAwaitAndCrossTreeDirectedMessageAreBlocked() = runBlocking {
        val releaseB = CompletableDeferred<Unit>()
        val ma = MultiAgentPlugin(MultiAgentPluginConfig(enableSubagentTools = true, enableSwarmTools = true))
        val server = AppServer(AppServerConfig(MemorySessionStore(), WireModelClientFactory { gatedModel(releaseB) }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL), plugins = listOf(ma)))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val bNotices = CopyOnWriteArrayList<BoardUpdatedNotification>()
        try {
            server.start()
            val cA = attach(server, scope, "c-a").also { it.initialize(InitializeParams("tui")) }
            val cB = attach(server, scope, "c-b").also { it.initialize(InitializeParams("tui")) }
            val sidA = cA.createSession(SessionCreateParams(title = "A")).sessionId
            val sidB = cB.createSession(SessionCreateParams(title = "B")).sessionId
            cB.subscribe(sidB)
            val jobB = scope.launch(start = CoroutineStart.UNDISPATCHED) { cB.notificationsOf(ServerNotifications.BOARD_UPDATED).collect { bNotices += it } }

            val asgB = ma.executionService.launchAssignment(AssignmentSpec(OperationId("op-b"), SessionId(sidB), ExecutionMode.ONE_SHOT, "wb", brief = "hold-slow"))
            assertNull("Tree A must not read Tree B assignment", cA.readAssignment(AssignmentReadParams(sidA, asgB.assignmentId)).assignment)
            // Release Tree B's worker BEFORE Tree A's await timeout so cross-tree await cannot pass merely by timing out.
            scope.launch { delay(30L); releaseB.complete(Unit) }
            assertNull("Tree A must not await settled Tree B assignment", cA.awaitAssignment(AssignmentAwaitParams(sidA, asgB.assignmentId, timeoutMillis = 500L)).result)
            val posB = cB.awaitAssignment(AssignmentAwaitParams(sidB, asgB.assignmentId, timeoutMillis = 1_500L)).result
            assertNotNull("Same-tree positive control must receive settled result", posB)
            assertEquals(cc.noharry.agent.appserver.protocol.AssignmentResultStatusDto.SUCCEEDED, posB!!.status)

            val dmErr = runCatching { cA.swarmPost(SwarmPostParams(sidA, "secret-leak", directedTo = sidB)) }.exceptionOrNull()
            assertNotNull("Directed message targeting foreign tree session must be rejected", dmErr)
            delay(80L)
            assertTrue("Tree B subscriber must receive 0 cross-tree board notifications", bNotices.isEmpty())
            jobB.cancel(); cA.close(); cB.close()
        } finally { releaseB.complete(Unit); scope.cancel(); server.shutdown() }
    }

    @Test
    fun p1_6_p1_9_swarmLaunchIdempotentCapacityCheckedAndAssignmentCancelClosesSwarmMember() = runBlocking {
        val release = CompletableDeferred<Unit>()
        val ma = MultiAgentPlugin(MultiAgentPluginConfig(enableSubagentTools = true, enableSwarmTools = true, maxActiveMembers = 1))
        val server = AppServer(AppServerConfig(MemorySessionStore(), WireModelClientFactory { gatedModel(release) }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL), plugins = listOf(ma)))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val c = attach(server, scope, "c-launch").also { it.initialize(InitializeParams("tui")) }
            val sid = c.createSession(SessionCreateParams(title = "Root")).sessionId

            // Unknown preset rejected before creating anything.
            assertNotNull(runCatching { c.swarmLaunch(SwarmLaunchParams(sid, "bad", listOf(SwarmLaunchMemberSpecDto("w", "BOGUS_PRESET", "b")))) }.exceptionOrNull())
            // Exceeding maxActiveMembers=1 rejected upfront with 0 leaked workers.
            val capErr = runCatching {
                c.swarmLaunch(SwarmLaunchParams(sid, "too many", listOf(SwarmLaunchMemberSpecDto("w1", "WORKER", "hold-slow"), SwarmLaunchMemberSpecDto("w2", "WORKER", "hold-slow"))))
            }.exceptionOrNull()
            assertNotNull(capErr)
            assertTrue(c.swarmStatus(sid).members.isEmpty())

            // Idempotent retry returns identical launch result and spawns zero duplicate workers; conflicting params fail.
            val req = SwarmLaunchParams(sid, "run one", listOf(SwarmLaunchMemberSpecDto("w1", "WORKER", "hold-slow")), requestId = "launch-idem-1")
            val r1 = c.swarmLaunch(req)
            val r2 = c.swarmLaunch(req)
            assertEquals(r1, r2)
            assertEquals(1, c.swarmStatus(sid).members.size)
            assertNotNull(runCatching { c.swarmLaunch(req.copy(task = "different task")) }.exceptionOrNull())

            // P1-9: assignment/cancel reconciles persistent swarm member -> CLOSED & frees capacity for a replacement.
            val asgId = c.listAssignments(AssignmentListParams(sid)).assignments.single().assignmentId
            assertTrue(c.cancelAssignment(AssignmentCancelParams(sid, asgId, "stop")).cancelled)
            assertEquals(SwarmMemberStateDto.CLOSED, c.swarmStatus(sid).members.single().state)
            val r3 = c.swarmLaunch(SwarmLaunchParams(sid, "replacement", listOf(SwarmLaunchMemberSpecDto("w2", "WORKER", "quick")), requestId = "launch-rep-2"))
            assertEquals(1, r3.launchedMemberIds.size)
            c.close()
        } finally { release.complete(Unit); scope.cancel(); server.shutdown() }
    }

    @Test
    fun p1_7_p1_8_oneShotExplorerCannotSwarmLaunchAndTightenedHostCeilingBlocksDirectChildRpc() = runBlocking {
        val dir = Files.createTempDirectory("p3r2-p17-p18").toFile()
        val writeHits = AtomicInteger(0)
        val writeTool = object : ToolProvider {
            override val providerId = "fs"; override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override suspend fun listTools() = listOf(ToolDescriptor("write_file", "w", """{"type":"object"}""", effectKind = "MUTATING"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                writeHits.incrementAndGet(); return ToolCallResult(true, """{"ok":true}""")
            }
        }
        val tryWriteModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if ("try-write" in request.messages.joinToString("\n") { it.content } && request.messages.none { it.role == "tool" }) {
                    emit(ModelEvent.ToolCall("w1", "write_file", "{}")); emit(ModelEvent.Completed)
                } else { emit(ModelEvent.TextDelta("done")); emit(ModelEvent.Completed) }
            }
        }
        val (explorerChildId, workerChildId) = seedChildrenBeforeTightening(dir, tryWriteModel, writeTool)
        val store2 = openFlog(dir)
        val ma2 = MultiAgentPlugin(MultiAgentPluginConfig(enableSubagentTools = true, enableSwarmTools = true, maxDepth = 2, hostProfileCeiling = AgentHostProfileCeiling(deniedTools = setOf("write_file"))))
        val s2 = AppServer(AppServerConfig(store2, WireModelClientFactory { tryWriteModel }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, true, true), toolProviders = listOf(writeTool), plugins = listOf(ma2), maxSubagentDepth = 2))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            s2.start()
            val c = attach(s2, scope, "c-after").also { it.initialize(InitializeParams("tui", ceiling = ConnectionCeilingDto(maxApprovalMode = ApprovalMode.APPROVE_ALL, allowFileEdit = true))) }
            // P1-7: One-shot EXPLORER child (canSpawn=false) after restart must be rejected BEFORE launching any member.
            assertNotNull(runCatching { c.swarmLaunch(SwarmLaunchParams(explorerChildId, "try spawn", listOf(SwarmLaunchMemberSpecDto("w", "WORKER", "b")))) }.exceptionOrNull())
            assertTrue("No member may be spawned by non-spawning EXPLORER child", c.swarmStatus(explorerChildId).members.isEmpty())

            // P1-8: Direct RPC turn/start on worker child must honor tightened hostProfileCeiling(deniedTools=[write_file]).
            c.subscribe(workerChildId)
            val done = scope.async(start = CoroutineStart.UNDISPATCHED) { c.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == workerChildId } }
            c.startTurn(TurnStartParams(workerChildId, "try-write"))
            withTimeout(5_000L) { done.await() }
            assertEquals("Tightened hostProfileCeiling must block write_file on direct child RPC", 0, writeHits.get())
            c.close()
        } finally { scope.cancel(); s2.shutdown(); store2.close(); dir.deleteRecursively() }
    }

    private suspend fun seedChildrenBeforeTightening(dir: File, model: ModelClient, tool: ToolProvider): Pair<String, String> {
        val store1 = openFlog(dir)
        val ma1 = MultiAgentPlugin(MultiAgentPluginConfig(enableSubagentTools = true, enableSwarmTools = true, maxDepth = 2))
        val s1 = AppServer(AppServerConfig(store1, WireModelClientFactory { model }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, true, true), toolProviders = listOf(tool), plugins = listOf(ma1), maxSubagentDepth = 2))
        try {
            s1.start()
            val root = s1.agentRuntime.createSession(SessionOptions(title = "r"))
            val exp = ma1.executionService.launchAssignment(AssignmentSpec(OperationId("op-exp"), root.id, ExecutionMode.ONE_SHOT, "exp", preset = AgentPreset.EXPLORER, brief = "ok", autoLaunch = false))
            val wrk = ma1.executionService.launchAssignment(AssignmentSpec(OperationId("op-wrk"), root.id, ExecutionMode.ONE_SHOT, "wrk", preset = AgentPreset.WORKER, brief = "ok", autoLaunch = false))
            return exp.childSessionId to wrk.childSessionId
        } finally { s1.shutdown(); store1.close() }
    }

    @Test
    fun p2_1_p2_2_p2_5_p2_6_legacyBoardMigrationOneShotAttachRecoveryCoalescedEventsAndTrajectoryValidation() = runBlocking {
        val dir = Files.createTempDirectory("p3r2-p2-suite").toFile()
        val (legacySid, oneShotAssignId) = seedLegacyBoardAndUnsettledOneShot(dir)
        val store2 = openFlog(dir)
        val ma2 = MultiAgentPlugin(MultiAgentPluginConfig(enableSubagentTools = true, enableSwarmTools = true))
        val s2 = AppServer(AppServerConfig(store2, WireModelClientFactory { simpleModel("ok") }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL), plugins = listOf(ma2)))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val updates = CopyOnWriteArrayList<AssignmentUpdatedNotification>()
        try {
            s2.start()
            val c = attach(s2, scope, "c-mig").also { it.initialize(InitializeParams("tui")) }
            // P2-1: Legacy pre-1.1.0 physical 'board' stream transparently migrates into ext:board.
            val board = c.swarmBoard(SwarmBoardParams(legacySid))
            assertTrue("Legacy board message must be visible after upgrade", board.messages.any { it.body == "legacy-board-msg" })
            // P2-2: Unsettled one-shot assignment auto-recovers on attach without manual recoverTree().
            val recovered = c.readAssignment(AssignmentReadParams(legacySid, oneShotAssignId)).assignment
            assertEquals(AssignmentStateDto.SETTLED, recovered?.state)

            // P2-5: Fast one-shot settlement must emit single authoritative SETTLED notification with result (no duplicate result-less SETTLED).
            c.subscribe(legacySid)
            val job = scope.launch(start = CoroutineStart.UNDISPATCHED) { c.notificationsOf(ServerNotifications.ASSIGNMENT_UPDATED).collect { updates += it } }
            val fast = ma2.executionService.launchAssignment(AssignmentSpec(OperationId("op-fast-notif"), SessionId(legacySid), ExecutionMode.ONE_SHOT, "fast", brief = "go"))
            ma2.executionService.awaitAssignment(TreeId(legacySid), fast.assignmentId, 5_000L)
            delay(80L)
            val settledEvents = updates.filter { it.assignment.assignmentId == fast.assignmentId && it.assignment.state == AssignmentStateDto.SETTLED }
            assertEquals("Settlement must emit exactly one SETTLED notification (with result)", 1, settledEvents.size)
            assertNotNull(settledEvents.single().result)
            val seqForFast = updates.filter { it.assignment.assignmentId == fast.assignmentId }.map { it.assignment.state }
            val settledIdx = seqForFast.indexOf(AssignmentStateDto.SETTLED)
            assertTrue("No RUNNING/CREATED regression may follow SETTLED: $seqForFast", seqForFast.drop(settledIdx + 1).none { it == AssignmentStateDto.RUNNING || it == AssignmentStateDto.CREATED })

            // P2-6: TrajectoryProjector validates treeId and canonical streamId.
            val proj = TrajectoryProjector()
            assertNotNull(runCatching { proj.projectSession(store2, TreeId("wrong-tree"), SessionId(legacySid)) }.exceptionOrNull())
            assertNotNull(runCatching { proj.projectSession(store2, TreeId(legacySid), SessionId(legacySid), StreamId("custom")) }.exceptionOrNull())
            job.cancel(); c.close()
        } finally { scope.cancel(); s2.shutdown(); store2.close(); dir.deleteRecursively() }
    }

    private suspend fun seedLegacyBoardAndUnsettledOneShot(dir: File): Pair<String, String> {
        val store1 = openFlog(dir)
        val scope1 = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = simpleModel("finished-before-crash"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope1)
        val legacyBoard = BoardService(store1, BoardService.contributionSubmitter { tid, c -> rt1.contributeExtension(SessionId(tid.value), c) })
        try {
            val root = rt1.createSession(SessionOptions(title = "mig-root"))
            val tid = TreeId(root.id.value)
            legacyBoard.postMessage(tid, "coordinator", "legacy-board-msg", fromName = "coordinator")
            val os = exec1.launchAssignment(AssignmentSpec(OperationId("op-os-mig"), root.id, ExecutionMode.ONE_SHOT, "os", brief = "go", autoLaunch = false))
            rt1.openSession(SessionId(os.childSessionId)).startTurn(TurnInput.text("go"), binding = TurnExecutionBinding(requestId = ExecutionRecovery.defaultRequestId(os.assignmentId, "a1"))).await()
            return root.id.value to os.assignmentId
        } finally { exec1.shutdown(); rt1.shutdown(); scope1.cancel(); store1.close() }
    }

    @Test
    fun p1_7_swarmLaunchRejectsUnknownPresetAndAppliesSwarmProfileLoaderDeniedTools() = runBlocking {
        val loaderCalled = AtomicInteger(0)
        val ma = MultiAgentPlugin(
            MultiAgentPluginConfig(
                enableSwarmTools = true,
                swarmProfileLoader = { name, _ ->
                    loaderCalled.incrementAndGet()
                    "---\ndeniedTools: [\"danger_tool\"]\n---\nprofile for $name" to null
                },
            ),
        )
        val server = AppServer(AppServerConfig(MemorySessionStore(), WireModelClientFactory { simpleModel("ok") }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, true, true), plugins = listOf(ma)))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val c = attach(server, scope, "c-p17").also { it.initialize(InitializeParams("tui")) }
            val sid = c.createSession(SessionCreateParams(title = "p17")).sessionId
            val badErr = runCatching {
                c.swarmLaunch(SwarmLaunchParams(sid, "go", members = listOf(SwarmLaunchMemberSpecDto("w1", "NOT_A_PRESET", "b"))))
            }.exceptionOrNull() as? JsonRpcException
            assertNotNull("Unknown preset must be rejected", badErr)
            assertEquals(JsonRpcErrorCodes.INVALID_PARAMS, badErr!!.code)

            c.swarmLaunch(SwarmLaunchParams(sid, "go", members = listOf(SwarmLaunchMemberSpecDto("w2", "WORKER", "b"))))
            assertTrue("swarmProfileLoader must be invoked during swarm/launch", loaderCalled.get() >= 1)
            val auth = SwarmAuthorization.decodeJsonOrNull(ma.boardService.snapshot(TreeId(sid)).memberByName("w2")?.authorizationJson)
            assertNotNull(auth)
            assertTrue("swarmProfileLoader disallowedTools must persist into SwarmAuthorization", "danger_tool" in auth!!.deniedTools)
            c.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    @Test
    fun p2_4_reorderedPrepareForBackgroundPreemptsInFlightResumeHookAndKeepsServerSuspended() = runBlocking {
        val enteredResume = CompletableDeferred<Unit>()
        val releaseResume = CompletableDeferred<Unit>()
        val hookPlugin = object : AppServerPlugin {
            override val pluginId = "bg-hook-test"
            override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) {
                registrar.addBackgroundLifecycleHook(object : HostBackgroundLifecycleHook {
                    override suspend fun resumeFromBackground() {
                        enteredResume.complete(Unit)
                        releaseResume.await()
                    }
                })
            }
        }
        val server = AppServer(
            AppServerConfig(
                MemorySessionStore(), WireModelClientFactory { simpleModel("ok") },
                plugins = listOf(hookPlugin),
                pluginGrants = mapOf("bg-hook-test" to PluginGrant(true, setOf(PluginCapability.SUPERVISOR))),
            ),
        )
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val c = attach(server, scope, "c-bg").also { it.initialize(InitializeParams("tui")) }
            val sid = c.createSession(SessionCreateParams(title = "bg")).sessionId
            assertTrue(server.prepareForBackground())
            val resumeJob = scope.launch { server.resumeFromBackground() }
            withTimeout(2_000L) { enteredResume.await() }
            val reSuspendJob = scope.launch { assertTrue(server.prepareForBackground()) }
            delay(30L)
            releaseResume.complete(Unit)
            withTimeout(2_000L) { resumeJob.join(); reSuspendJob.join() }
            val err = runCatching { c.startTurn(TurnStartParams(sid, "must-fail-suspended")) }.exceptionOrNull() as? JsonRpcException
            assertNotNull("Server must remain suspended after preempted resume", err)
            val msg = err!!.message.orEmpty()
            assertTrue(msg.contains("SERVER_SUSPENDING") || msg.contains("draining"))
            c.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    @Test
    fun p2_6_uncertainTerminalProbeEmitsResyncRequiredInsteadOfDuplicateTurnCompleted() = runBlocking {
        val server = AppServer(AppServerConfig(MemorySessionStore(), WireModelClientFactory { simpleModel("ok") }))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val resyncs = CopyOnWriteArrayList<cc.noharry.agent.appserver.protocol.SessionResyncRequiredNotification>()
        val completed = CopyOnWriteArrayList<cc.noharry.agent.appserver.protocol.TurnCompletedNotification>()
        try {
            server.start()
            val c = attach(server, scope, "c-uncertain").also { it.initialize(InitializeParams("tui")) }
            val sid = c.createSession(SessionCreateParams(title = "uncertain")).sessionId
            c.subscribe(sid)
            val j1 = scope.launch(start = CoroutineStart.UNDISPATCHED) { c.notificationsOf(ServerNotifications.SESSION_RESYNC_REQUIRED).collect { resyncs += it } }
            val j2 = scope.launch(start = CoroutineStart.UNDISPATCHED) { c.notificationsOf(ServerNotifications.TURN_COMPLETED).collect { completed += it } }
            val tid = TurnId("t-uncertain")
            val turnResult = TurnResult(tid, RootTurnStatus.COMPLETED, "done", emptyList(), cc.noharry.agent.Usage())
            val fakeHandle = object : TurnHandle {
                override val id: TurnId = tid
                override val events: Flow<TurnEvent> = flow { emit(TurnEvent.TurnCompleted(turnResult)) }
                override suspend fun await(): TurnResult = turnResult
                override suspend fun interrupt() {}
                override suspend fun steer(input: TurnInput, options: SessionSteerOptions): SteerResult =
                    error("not-supported")
            }
            server.streamPump.attachTurn(SessionId(sid), fakeHandle, preStartHeadSeq = 0L) { _, _, _ -> TerminalProbe.Uncertain }
            withTimeout(2_000L) { while (resyncs.isEmpty()) delay(15L) }
            delay(60L)
            assertTrue("Uncertain terminal probe must trigger session/resyncRequired", resyncs.any { it.sessionId == sid })
            assertTrue("Uncertain terminal probe must NOT emit synthetic turn/completed", completed.none { it.turnId == tid.value })
            j1.cancel(); j2.cancel(); c.close()
        } finally { scope.cancel(); server.shutdown() }
    }
}
