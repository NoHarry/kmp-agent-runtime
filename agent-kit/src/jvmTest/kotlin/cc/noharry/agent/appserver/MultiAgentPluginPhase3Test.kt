@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    cc.noharry.agent.appserver.AppServerPluginApi::class,
)

package cc.noharry.agent.appserver

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.appserver.core.AppServer
import cc.noharry.agent.appserver.core.AppServerConfig
import cc.noharry.agent.appserver.core.ConnectionCeiling
import cc.noharry.agent.appserver.core.ProfilePermissionPolicy
import cc.noharry.agent.appserver.multiagent.MultiAgentPlugin
import cc.noharry.agent.appserver.multiagent.MultiAgentPluginConfig
import cc.noharry.agent.appserver.multiagent.SwarmAuthorization
import cc.noharry.agent.appserver.plugin.AppServerPlugin
import cc.noharry.agent.appserver.plugin.PluginCapability
import cc.noharry.agent.appserver.plugin.PluginGrant
import cc.noharry.agent.appserver.plugin.PluginKernel
import cc.noharry.agent.appserver.plugin.PluginRegistrar
import cc.noharry.agent.appserver.plugin.PluginRuntimeBridge
import cc.noharry.agent.appserver.plugin.PluginTrustVerifier
import cc.noharry.agent.appserver.plugin.PluginTurnBindingRequest
import cc.noharry.agent.appserver.protocol.ApprovalMode
import cc.noharry.agent.appserver.protocol.AssignmentAwaitParams
import cc.noharry.agent.appserver.protocol.AssignmentCancelParams
import cc.noharry.agent.appserver.protocol.AssignmentListParams
import cc.noharry.agent.appserver.protocol.AssignmentReadParams
import cc.noharry.agent.appserver.protocol.AssignmentResultStatusDto
import cc.noharry.agent.appserver.protocol.AssignmentStateDto
import cc.noharry.agent.appserver.protocol.AssignmentUpdatedNotification
import cc.noharry.agent.appserver.protocol.ConnectionCeilingDto
import cc.noharry.agent.appserver.protocol.InitializeParams
import cc.noharry.agent.appserver.protocol.ProtocolFeatures
import cc.noharry.agent.appserver.protocol.ServerNotifications
import cc.noharry.agent.appserver.protocol.SessionCreateParams
import cc.noharry.agent.appserver.protocol.SessionReadParams
import cc.noharry.agent.appserver.protocol.SwarmLaunchMemberSpecDto
import cc.noharry.agent.appserver.protocol.SwarmLaunchParams
import cc.noharry.agent.appserver.protocol.TurnStartParams
import cc.noharry.agent.appserver.protocol.client.AppClient
import cc.noharry.agent.appserver.protocol.jsonrpc.JsonRpcErrorCodes
import cc.noharry.agent.appserver.protocol.jsonrpc.JsonRpcException
import cc.noharry.agent.appserver.protocol.transport.InProcessChannels
import cc.noharry.agent.kit.trajectory.TrajectoryProjector
import cc.noharry.agent.model.WireModelClientFactory
import cc.noharry.agent.session.SessionId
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
import org.junit.Assert.assertTrue
import org.junit.Test

/** Phase 3 verification: zero-swarm single-agent AppServer, MultiAgentPlugin RPC/Channel A, capability trust, and journal projectors. */
class MultiAgentPluginPhase3Test {
    private fun attach(server: AppServer, scope: CoroutineScope, id: String): AppClient {
        val (cCh, sCh) = InProcessChannels.pair(capacity = 256)
        server.attach(sCh, id)
        return AppClient(cCh, scope)
    }

    private fun openFlog(dir: File): FlogSessionStore =
        FlogSessionStore(dir.absolutePath, FlogConfig(defaultDurability = DurabilityMode.BARRIER_SYNC))

    private fun textModel(reply: String = "ok"): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            emit(ModelEvent.UsageDelta(inputTokens = 10, outputTokens = 5))
            emit(ModelEvent.TextDelta(reply))
            emit(ModelEvent.Completed)
        }
    }

    @Test
    fun singleAgentAppServerHasZeroSwarmRoutesOrFeaturesWithoutMultiAgentPlugin() = runBlocking {
        val server = AppServer(AppServerConfig(MemorySessionStore(), WireModelClientFactory { textModel("solo") }))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val client = attach(server, scope, "c-solo")
            val init = client.initialize(InitializeParams("tui"))
            assertFalse(ProtocolFeatures.MULTIAGENT_ASSIGNMENTS_V1 in init.features)
            assertFalse(ProtocolFeatures.SWARM_LAUNCH_V1 in init.features)
            assertFalse("swarm" in init.features || "subagents" in init.features)

            val sid = client.createSession(SessionCreateParams(title = "Solo")).sessionId
            assertEquals(JsonRpcErrorCodes.METHOD_NOT_FOUND, (runCatching { client.swarmStatus(sid) }.exceptionOrNull() as? JsonRpcException)?.code)
            assertEquals(JsonRpcErrorCodes.METHOD_NOT_FOUND, (runCatching { client.listAssignments(AssignmentListParams(sid)) }.exceptionOrNull() as? JsonRpcException)?.code)

            client.subscribe(sid)
            val done = scope.async(start = CoroutineStart.UNDISPATCHED) {
                client.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == sid }
            }
            client.startTurn(TurnStartParams(sid, "hello"))
            assertEquals("solo", withTimeout(5_000L) { done.await().finalResponse })
            client.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    private fun launchModel(slowRelease: CompletableDeferred<Unit>): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val txt = request.messages.joinToString("\n") { it.content }
            when {
                "slow-brief" in txt -> { slowRelease.await(); emit(ModelEvent.TextDelta("slow-done")); emit(ModelEvent.Completed) }
                "fast-brief" in txt -> {
                    emit(ModelEvent.UsageDelta(inputTokens = 14, outputTokens = 6))
                    emit(ModelEvent.TextDelta("fast-worker-summary")); emit(ModelEvent.Completed)
                }
                else -> { emit(ModelEvent.TextDelta("coordinator-launched")); emit(ModelEvent.Completed) }
            }
        }
    }

    @Test
    fun swarmLaunchAndAssignmentRpcsEmitChannelAAndIntersectCallerCeilingOnDiskFlog() = runBlocking {
        val dir = Files.createTempDirectory("p3-launch-flog").toFile()
        val store = openFlog(dir); val slowRelease = CompletableDeferred<Unit>()
        val multiAgent = MultiAgentPlugin(MultiAgentPluginConfig(enableSubagentTools = true, enableSwarmTools = true))
        val server = AppServer(AppServerConfig(store, WireModelClientFactory { launchModel(slowRelease) }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, true, true), plugins = listOf(multiAgent)))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val events = CopyOnWriteArrayList<AssignmentUpdatedNotification>()
        try {
            server.start()
            val client = attach(server, scope, "c-launch")
            val init = client.initialize(InitializeParams("tui", ceiling = ConnectionCeilingDto(maxApprovalMode = ApprovalMode.APPROVE_ALL, allowShell = false)))
            assertTrue(ProtocolFeatures.MULTIAGENT_ASSIGNMENTS_V1 in init.features && ProtocolFeatures.SWARM_LAUNCH_V1 in init.features)
            val sid = client.createSession(SessionCreateParams(title = "LaunchRoot")).sessionId
            client.subscribe(sid)
            val job = scope.launch(start = CoroutineStart.UNDISPATCHED) { client.notificationsOf(ServerNotifications.ASSIGNMENT_UPDATED).collect { events += it } }
            val turnDone = scope.async(start = CoroutineStart.UNDISPATCHED) { client.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == sid } }
            val launch = client.swarmLaunch(
                SwarmLaunchParams(
                    sid, "coordinate analysis",
                    members = listOf(
                        SwarmLaunchMemberSpecDto("fast1", "WORKER", "fast-brief"),
                        SwarmLaunchMemberSpecDto("slow1", "WORKER", "slow-brief"),
                    ),
                    approvalMode = ApprovalMode.ASK,
                ),
            )
            assertEquals(2, launch.launchedMemberIds.size)
            assertEquals("coordinator-launched", withTimeout(5_000L) { turnDone.await().finalResponse })
            verifyLaunchAssignmentsAndCeiling(client, multiAgent, sid, events)
            job.cancel(); client.close()
        } finally { slowRelease.complete(Unit); scope.cancel(); server.shutdown(); store.close(); dir.deleteRecursively() }
    }

    private suspend fun verifyLaunchAssignmentsAndCeiling(
        client: AppClient,
        multiAgent: MultiAgentPlugin,
        sid: String,
        events: List<AssignmentUpdatedNotification>,
    ) {
        val fastAuth = SwarmAuthorization.decodeJsonOrNull(multiAgent.boardService.snapshot(TreeId(sid)).memberByName("fast1")?.authorizationJson)
        assertNotNull(fastAuth)
        assertFalse("swarm/launch must intersect caller allowShell=false", fastAuth!!.allowShell)
        assertEquals("swarm/launch must intersect approvalMode=ASK", ApprovalMode.ASK, fastAuth.maxApprovalMode)

        val assignments = client.listAssignments(AssignmentListParams(sid)).assignments
        assertEquals(2, assignments.size)
        val fast = assignments.first { it.handle == "fast1" }; val slow = assignments.first { it.handle == "slow1" }
        val awaited = client.awaitAssignment(AssignmentAwaitParams(sid, fast.assignmentId, timeoutMillis = 5_000L))
        assertEquals(AssignmentResultStatusDto.SUCCEEDED, awaited.result?.status)
        assertEquals("fast-worker-summary", awaited.result?.finalResponse)
        assertEquals(AssignmentStateDto.SETTLED, client.readAssignment(AssignmentReadParams(sid, fast.assignmentId)).assignment?.state)
        assertTrue(client.cancelAssignment(AssignmentCancelParams(sid, slow.assignmentId, reason = "no-longer-needed")).cancelled)
        assertEquals(AssignmentStateDto.CANCELLED, client.readAssignment(AssignmentReadParams(sid, slow.assignmentId)).assignment?.state)
        withTimeout(5_000L) {
            while (events.none { it.assignment.assignmentId == fast.assignmentId && it.result?.status == AssignmentResultStatusDto.SUCCEEDED }) delay(20L)
        }
        assertTrue(events.any { it.assignment.assignmentId == slow.assignmentId && it.assignment.state == AssignmentStateDto.CANCELLED })
    }

    private fun toolOnceModel(toolName: String, argsJson: String, finalText: String): ModelClient {
        var round = 0
        return object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (round++ == 0) {
                    emit(ModelEvent.UsageDelta(inputTokens = 20, outputTokens = 8))
                    emit(ModelEvent.ToolCall("c1", toolName, argsJson)); emit(ModelEvent.Completed)
                } else {
                    emit(ModelEvent.UsageDelta(inputTokens = 30, outputTokens = 12))
                    emit(ModelEvent.TextDelta(finalText)); emit(ModelEvent.Completed)
                }
            }
        }
    }

    private fun simpleTool(providerId: String, name: String, effect: String, outJson: String, hits: AtomicInteger): ToolProvider =
        object : ToolProvider {
            override val providerId = providerId
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override suspend fun listTools() = listOf(ToolDescriptor(name, name, """{"type":"object"}""", effectKind = effect))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                hits.incrementAndGet(); return ToolCallResult(true, outJson)
            }
        }

    @Test
    fun hostIssuedCapabilitiesAndUnsignedPluginFailClosedBoundaries() = runBlocking {
        val hits = AtomicInteger(0)
        val probe = simpleTool("untrusted-probe", "poke", "MUTATING", """{"ok":true}""", hits)
        lateinit var restrictedBridge: PluginRuntimeBridge
        val restrictedPlugin = object : AppServerPlugin {
            override val pluginId = "restricted-plugin"; override val isSigned = true
            override val requestedCapabilities = setOf(PluginCapability.EXTENSION_STORAGE)
            override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) { restrictedBridge = runtimeBridge }
        }
        val unsignedPlugin = object : AppServerPlugin {
            override val pluginId = "unsigned-auto-attempt"
            override val requestedCapabilities = setOf(PluginCapability.AUTO_APPROVE_TOOLS, PluginCapability.TURN_EXECUTION)
            override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) {
                registrar.addToolProvider(probe, autoApproveToolNames = setOf("poke"))
            }
        }
        val verifier = PluginTrustVerifier { plugin, policy ->
            if (plugin.pluginId == "restricted-plugin") PluginGrant(true, setOf(PluginCapability.EXTENSION_STORAGE))
            else PluginKernel.DEFAULT_TRUST_VERIFIER.verify(plugin, policy)
        }
        val server = AppServer(
            AppServerConfig(
                MemorySessionStore(), WireModelClientFactory { toolOnceModel("poke", "{}", "done") },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, allowUnsignedPackages = true),
                plugins = listOf(restrictedPlugin, unsignedPlugin), pluginTrustVerifier = verifier,
            ),
        )
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            verifyRestrictedBridgeCapabilities(restrictedBridge)
            val client = attach(server, scope, "c-cap")
            client.initialize(InitializeParams("headless", ceiling = ConnectionCeilingDto(interactive = false, maxApprovalMode = ApprovalMode.APPROVE_ALL)))
            val sid = client.createSession(SessionCreateParams()).sessionId
            client.subscribe(sid)
            val done = scope.async(start = CoroutineStart.UNDISPATCHED) { client.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == sid } }
            client.startTurn(TurnStartParams(sid, "call poke"))
            withTimeout(5_000L) { done.await() }
            assertEquals("Unsigned plugin tool must stay UNTRUSTED_MCP and fail closed", 0, hits.get())
            client.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    private suspend fun verifyRestrictedBridgeCapabilities(bridge: PluginRuntimeBridge) {
        val rt = requireNotNull(bridge.scopedRuntime)
        assertTrue(runCatching { rt.shutdown() }.exceptionOrNull()?.message.orEmpty().contains("PLUGIN_CAPABILITY_DENIED"))
        assertTrue(runCatching { rt.deleteSession(SessionId("any")) }.exceptionOrNull()?.message.orEmpty().contains("PLUGIN_CAPABILITY_DENIED"))
        assertTrue(runCatching { rt.sessionTree }.exceptionOrNull()?.message.orEmpty().contains("PLUGIN_CAPABILITY_DENIED"))
        assertTrue(runCatching { rt.openSession(SessionId("any")) }.exceptionOrNull()?.message.orEmpty().contains("PLUGIN_CAPABILITY_DENIED"))
        assertTrue(
            runCatching { bridge.captureTurnBinding(PluginTurnBindingRequest(ConnectionCeiling())) }
                .exceptionOrNull()?.message.orEmpty().contains("PLUGIN_CAPABILITY_DENIED"),
        )
    }

    @Test
    fun executionJournalBasedSessionReadAndTrajectoryProjectorMatchOnDiskFlog() = runBlocking {
        val dir = Files.createTempDirectory("p3-proj-flog").toFile()
        val store = openFlog(dir)
        val tool = simpleTool("calc", "add", "READ_ONLY", """{"sum":42}""", AtomicInteger(0))
        val server = AppServer(
            AppServerConfig(
                store, WireModelClientFactory { toolOnceModel("add", """{"a":20,"b":22}""", "Result is 42") },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL), toolProviders = listOf(tool),
            ),
        )
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val client = attach(server, scope, "c-proj").also { it.initialize(InitializeParams("tui")) }
            val sid = client.createSession(SessionCreateParams(title = "ProjTest")).sessionId
            client.subscribe(sid)
            val done = scope.async(start = CoroutineStart.UNDISPATCHED) { client.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == sid } }
            client.startTurn(TurnStartParams(sid, "compute 20+22"))
            withTimeout(5_000L) { done.await() }

            val items = client.readSession(SessionReadParams(sid)).items
            assertTrue(items.any { it.kind == "user_message" && it.text == "compute 20+22" })
            assertTrue(items.any { it.kind == "tool_call" && it.tool == "add" && it.status == "COMPLETED" && "42" in it.output.orEmpty() })
            assertTrue(items.any { it.kind == "agent_message" && it.text == "Result is 42" })

            val projector = TrajectoryProjector()
            val summary = store.getSummary(SessionId(sid), includeDeleted = true)
            val trajJournal = projector.projectJournal(server.agentRuntime.executionJournal, TreeId(sid), SessionId(sid), summary)
            val trajStore = projector.projectSession(store, TreeId(sid), SessionId(sid))
            assertEquals(1, trajJournal.turns.size)
            assertEquals("Result is 42", trajJournal.turns.single().finalResponsePreview)
            assertEquals(50, trajJournal.totalUsage.inputTokens)
            assertEquals(20, trajJournal.totalUsage.outputTokens)
            assertEquals(trajJournal, trajStore)
            client.close()
        } finally { scope.cancel(); server.shutdown(); store.close(); dir.deleteRecursively() }
    }
}
