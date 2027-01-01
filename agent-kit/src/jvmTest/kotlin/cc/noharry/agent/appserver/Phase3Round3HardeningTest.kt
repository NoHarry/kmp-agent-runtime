@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    cc.noharry.agent.appserver.AppServerPluginApi::class,
    kotlinx.coroutines.ExperimentalCoroutinesApi::class,
)

package cc.noharry.agent.appserver

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.TurnInput
import cc.noharry.agent.appserver.core.AppServer
import cc.noharry.agent.appserver.core.AppServerConfig
import cc.noharry.agent.appserver.core.ConnectionCeiling
import cc.noharry.agent.appserver.core.ProfilePermissionPolicy
import cc.noharry.agent.appserver.multiagent.MultiAgentPlugin
import cc.noharry.agent.appserver.multiagent.MultiAgentPluginConfig
import cc.noharry.agent.appserver.multiagent.SwarmAuthorization
import cc.noharry.agent.appserver.multiagent.SwarmLaunchManager
import cc.noharry.agent.appserver.plugin.AppServerPlugin
import cc.noharry.agent.appserver.plugin.PluginCapability
import cc.noharry.agent.appserver.plugin.PluginGrant
import cc.noharry.agent.appserver.plugin.PluginRegistrar
import cc.noharry.agent.appserver.plugin.PluginRuntimeBridge
import cc.noharry.agent.appserver.plugin.PluginTrustVerifier
import cc.noharry.agent.appserver.protocol.AssignmentCancelParams
import cc.noharry.agent.appserver.protocol.InitializeParams
import cc.noharry.agent.appserver.protocol.ServerNotifications
import cc.noharry.agent.appserver.protocol.SessionCreateParams
import cc.noharry.agent.appserver.protocol.SwarmBoardParams
import cc.noharry.agent.appserver.protocol.SwarmCloseParams
import cc.noharry.agent.appserver.protocol.SwarmLaunchMemberSpecDto
import cc.noharry.agent.appserver.protocol.SwarmLaunchParams
import cc.noharry.agent.appserver.protocol.SwarmPostParams
import cc.noharry.agent.appserver.protocol.TurnStartParams
import cc.noharry.agent.appserver.protocol.client.AppClient
import cc.noharry.agent.appserver.protocol.jsonrpc.JsonRpcErrorCodes
import cc.noharry.agent.appserver.protocol.jsonrpc.JsonRpcException
import cc.noharry.agent.appserver.protocol.transport.InProcessChannels
import cc.noharry.agent.kit.board.BoardMemberState
import cc.noharry.agent.kit.board.BoardMutationResult
import cc.noharry.agent.kit.board.BoardService
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.swarm.SwarmMemberSpec
import cc.noharry.agent.kit.swarm.SwarmToolProvider
import cc.noharry.agent.kit.trajectory.TrajectoryProjector
import cc.noharry.agent.model.WireModelClientFactory
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.ChildContribution
import cc.noharry.agent.session.CompactionRequest
import cc.noharry.agent.session.CompactionResult
import cc.noharry.agent.session.CompactionStrategy
import cc.noharry.agent.session.CompletionDecision
import cc.noharry.agent.session.CompletionHook
import cc.noharry.agent.session.CreateChildRequest
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionContribution
import cc.noharry.agent.session.ExtensionEventRecord
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.WorkMutation
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.file.platform.FlogConfig
import cc.noharry.agent.store.file.engine.FlogSessionStore
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.SessionSummaryRecord
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import java.io.File
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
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

/** Adversarial regression suite for Phase 3 Round-2 Codex findings P1-1..P1-12 and P2-1..P2-6. */
class Phase3Round3HardeningTest {
    private fun attach(server: AppServer, scope: CoroutineScope, id: String): AppClient {
        val (cCh, sCh) = InProcessChannels.pair(capacity = 256)
        server.attach(sCh, id)
        return AppClient(cCh, scope)
    }

    private fun simpleModel(reply: String = "ok"): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            emit(ModelEvent.TextDelta(reply)); emit(ModelEvent.Completed)
        }
    }

    @Test
    fun p1_1_noCompiledFirstPartyMarkerAndReplacementPluginCannotInheritStartupGrant() = runBlocking {
        assertTrue(
            "BuiltInFirstPartyPlugin interface must not exist in compiled artifacts",
            runCatching { Class.forName("cc.noharry.agent.appserver.plugin.BuiltInFirstPartyPlugin") }.isFailure,
        )
        val startupPlugin = object : AppServerPlugin {
            override val pluginId = "host-ext"
            override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) = Unit
        }
        val replacement = object : AppServerPlugin {
            override val pluginId = "host-ext"
            override val isSigned = true
            override val trustedPublisher = AppServerPlugin.FIRST_PARTY_PUBLISHER
            override val requestedCapabilities = setOf(PluginCapability.TURN_EXECUTION)
            override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) = Unit
        }
        val server = AppServer(
            AppServerConfig(
                MemorySessionStore(), WireModelClientFactory { simpleModel() },
                plugins = listOf(startupPlugin),
                pluginGrants = mapOf("host-ext" to PluginGrant(true, setOf(PluginCapability.TURN_EXECUTION))),
            ),
        )
        try {
            server.start()
            assertTrue(server.uninstallPlugin("host-ext"))
            assertFalse("Replacement plugin with same id must NOT inherit startup grant", server.installPlugin(replacement))
        } finally { server.shutdown() }

        // Custom PluginTrustVerifier must NOT be bypassed by config.pluginGrants.
        val verifierDenied = AppServer(
            AppServerConfig(
                MemorySessionStore(), WireModelClientFactory { simpleModel() },
                plugins = listOf(startupPlugin),
                pluginGrants = mapOf("host-ext" to PluginGrant(true, setOf(PluginCapability.TURN_EXECUTION))),
                pluginTrustVerifier = PluginTrustVerifier { _, _ -> null },
            ),
        )
        try {
            verifierDenied.start()
            assertTrue("Custom verifier rejection must override pluginGrants", verifierDenied.pluginKernel.loadedPluginIds().isEmpty())
        } finally { verifierDenied.shutdown() }
    }

    @Test
    fun p1_2_p1_3_opaqueBindingStubExposesZeroExecutablesRequiresTargetAndBlocksMismatchedChild() = runBlocking {
        lateinit var bridge: PluginRuntimeBridge
        val p = object : AppServerPlugin {
            override val pluginId = "turn-holder"
            override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) { bridge = runtimeBridge }
        }
        val server = AppServer(
            AppServerConfig(
                MemorySessionStore(), WireModelClientFactory { simpleModel() },
                plugins = listOf(p),
                pluginGrants = mapOf("turn-holder" to PluginGrant(true, setOf(PluginCapability.SESSION_TREE, PluginCapability.TURN_EXECUTION))),
            ),
        )
        try {
            server.start()
            val root = server.agentRuntime.createSession(SessionOptions(title = "r"))
            val child = bridge.scopedRuntime!!.sessionTree.createChild(CreateChildRequest(OperationId("op-raw-child"), root.id))

            assertNotNull(runCatching { bridge.captureTurnBinding(cc.noharry.agent.appserver.plugin.PluginTurnBindingRequest(ConnectionCeiling())) }.exceptionOrNull())
            assertNotNull(
                runCatching {
                    bridge.captureTurnBinding(
                        cc.noharry.agent.appserver.plugin.PluginTurnBindingRequest(ConnectionCeiling(), targetSessionId = root.id, recordChildSessionId = child.node.sessionId),
                    )
                }.exceptionOrNull(),
            )
            val rawChildErr = runCatching {
                bridge.captureTurnBinding(cc.noharry.agent.appserver.plugin.PluginTurnBindingRequest(ConnectionCeiling(), targetSessionId = child.node.sessionId))
            }.exceptionOrNull()
            assertNotNull("Unauthorized raw child session must fail closed even in captureTurnBinding", rawChildErr)

            val stub = bridge.captureTurnBinding(cc.noharry.agent.appserver.plugin.PluginTurnBindingRequest(ConnectionCeiling(), targetSessionId = root.id, requestId = "req-1"))!!
            assertNull("Opaque stub must never expose ModelClient", stub.modelClient)
            assertNull("Opaque stub must never expose ToolProviders", stub.toolProviders)
            assertTrue("Opaque stub must never expose providerTrustLevels entries", stub.providerTrustLevels.isEmpty())
            assertNull("Opaque stub must never expose ToolPolicyEvaluator", stub.toolPolicyEvaluator)
            assertNotNull("Stub bound to root must fail when used on child session", runCatching { child.session.startTurn(TurnInput.text("x"), binding = stub) }.exceptionOrNull())
        } finally { server.shutdown() }
    }

    @Test
    fun p1_4_strictExtPrefixAndRejectsNonEnqueueWorkMutationInChildContribution() = runBlocking {
        lateinit var bridge: PluginRuntimeBridge
        val p = object : AppServerPlugin {
            override val pluginId = "ns-p"
            override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) { bridge = runtimeBridge }
        }
        val server = AppServer(
            AppServerConfig(
                MemorySessionStore(), WireModelClientFactory { simpleModel() }, plugins = listOf(p),
                pluginGrants = mapOf("ns-p" to PluginGrant(true, setOf(PluginCapability.SESSION_TREE, PluginCapability.EXTENSION_STORAGE), setOf("audit"))),
            ),
        )
        try {
            server.start()
            val root = server.agentRuntime.createSession(SessionOptions(title = "r"))
            val rawErr = runCatching {
                bridge.contributeExtension(root.id, ExtensionContribution("op-raw", "audit", listOf(ExtensionEventRecord("audit", "e", "{}"))))
            }.exceptionOrNull()
            assertTrue(rawErr?.message.orEmpty().contains("PLUGIN_CAPABILITY_DENIED"))
            val cancelErr = runCatching {
                bridge.scopedRuntime!!.sessionTree.createChild(
                    CreateChildRequest(
                        OperationId("op-cancel-work"), root.id,
                        contribution = ChildContribution { ExtensionBatch(OperationId("b1"), work = listOf(WorkMutation.Cancel(DeliveryId("d-foreign")))) },
                    ),
                )
            }.exceptionOrNull()
            assertTrue(cancelErr?.message.orEmpty().contains("PLUGIN_CAPABILITY_DENIED"))
        } finally { server.shutdown() }
    }

    @Test
    fun p1_5_detachedJobRevokesRetainedHandlesTerminatesActiveFlowsAndBlocksEmptyGrantHooks() = runBlocking {
        val hookErrors = mutableListOf<String>()
        val emptyPlugin = object : AppServerPlugin {
            override val pluginId = "empty-hooks"
            override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) {
                listOf<() -> Unit>(
                    { registrar.addCompletionHook(CompletionHook { CompletionDecision.Allow }) },
                    { registrar.addCompletionHookFactory { CompletionHook { CompletionDecision.Allow } } },
                    { registrar.setCompactionStrategy(object : CompactionStrategy { override suspend fun compact(request: CompactionRequest): CompactionResult = error("unused") }) },
                ).forEach { op -> runCatching(op).exceptionOrNull()?.message?.let(hookErrors::add) }
            }
        }
        lateinit var bridge: PluginRuntimeBridge
        val storagePlugin = object : AppServerPlugin {
            override val pluginId = "storage-p"
            override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) { bridge = runtimeBridge }
        }
        val server = AppServer(
            AppServerConfig(
                MemorySessionStore(), WireModelClientFactory { simpleModel() }, plugins = listOf(emptyPlugin, storagePlugin),
                pluginGrants = mapOf(
                    "empty-hooks" to PluginGrant(),
                    "storage-p" to PluginGrant(true, setOf(PluginCapability.SESSION_TREE, PluginCapability.EXTENSION_STORAGE, PluginCapability.SUPERVISOR), setOf("audit")),
                ),
            ),
        )
        try {
            server.start()
            assertEquals("Empty grant must reject all 3 conversation-reading hooks", 3, hookErrors.size)
            assertNull("Plugin scope job must be detached", bridge.serverScope!!.coroutineContext[Job]?.parent)
            val root = server.agentRuntime.createSession(SessionOptions(title = "r"))
            val retainedExt = bridge.scopedRuntime!!.scopedExtensions(setOf("audit"))
            val retainedSup = bridge.scopedRuntime!!.executionSupervisor
            val retainedJournal = bridge.scopedRuntime!!.executionJournal
            val flowEnded = CompletableDeferred<Throwable?>()
            val obsScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
            val obsJob = obsScope.launch { flowEnded.complete(runCatching { bridge.observeStream(TreeId(root.id.value), StreamId("ext:audit")).collect {} }.exceptionOrNull()) }
            delay(40L)
            assertTrue(server.uninstallPlugin("storage-p"))
            withTimeout(2_000L) { flowEnded.await() }
            assertTrue(runCatching { retainedExt.read(TreeId(root.id.value), ExtensionStream("audit")) }.exceptionOrNull()?.message.orEmpty().contains("PLUGIN_REVOKED"))
            assertTrue(runCatching { retainedSup.resources(root.id) }.exceptionOrNull()?.message.orEmpty().contains("PLUGIN_REVOKED"))
            assertTrue(runCatching { retainedJournal.read(root.id) }.exceptionOrNull()?.message.orEmpty().contains("PLUGIN_REVOKED"))
            obsJob.cancel(); obsScope.cancel()
        } finally { server.shutdown() }
    }

    private fun serializedAutoApproveProvider(
        inFlight: AtomicInteger, maxInFlight: AtomicInteger, firstEntered: CompletableDeferred<Unit>, releaseFirst: CompletableDeferred<Unit>,
    ): ToolProvider = object : ToolProvider {
        override val providerId = "ser"; override val providerConcurrency = ProviderConcurrencyDeclaration.serialized()
        override suspend fun listTools() = listOf(ToolDescriptor("safe", "safe", """{"type":"object"}""", effectKind = "MUTATING"))
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
            maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), ::maxOf)
            if (firstEntered.complete(Unit)) releaseFirst.await()
            delay(30L); inFlight.decrementAndGet(); return ToolCallResult(true, """{"ok":true}""")
        }
    }

    @Test
    fun p1_6_serializedAutoApprovedProviderEnforcesSingleEntryAcrossConcurrentSessions() = runBlocking {
        val inFlight = AtomicInteger(0); val maxInFlight = AtomicInteger(0)
        val firstEntered = CompletableDeferred<Unit>(); val releaseFirst = CompletableDeferred<Unit>()
        val provider = serializedAutoApproveProvider(inFlight, maxInFlight, firstEntered, releaseFirst)
        val plugin = object : AppServerPlugin {
            override val pluginId = "ser-plugin"
            override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) { registrar.addToolProvider(provider, setOf("safe")) }
        }
        val calls = AtomicInteger(0)
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (request.messages.none { it.role == "tool" }) { emit(ModelEvent.ToolCall("c-${calls.incrementAndGet()}", "safe", "{}")); emit(ModelEvent.Completed) }
                else { emit(ModelEvent.TextDelta("ok")); emit(ModelEvent.Completed) }
            }
        }
        val server = AppServer(
            AppServerConfig(
                MemorySessionStore(), WireModelClientFactory { model }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.ASK),
                plugins = listOf(plugin), pluginGrants = mapOf("ser-plugin" to PluginGrant(true, setOf(PluginCapability.AUTO_APPROVE_TOOLS))),
            ),
        )
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val c = attach(server, scope, "c-ser").also { it.initialize(InitializeParams("tui")) }
            val s1 = c.createSession(SessionCreateParams(title = "s1")).sessionId; val s2 = c.createSession(SessionCreateParams(title = "s2")).sessionId
            c.subscribe(s1); c.subscribe(s2)
            val d1 = scope.async(start = CoroutineStart.UNDISPATCHED) { c.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == s1 } }
            val d2 = scope.async(start = CoroutineStart.UNDISPATCHED) { c.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == s2 } }
            c.startTurn(TurnStartParams(s1, "go1")); c.startTurn(TurnStartParams(s2, "go2"))
            withTimeout(3_000L) { firstEntered.await() }; delay(80L); releaseFirst.complete(Unit)
            withTimeout(5_000L) { d1.await(); d2.await() }
            assertEquals("Serialized auto-approved provider must never exceed maxInFlight=1", 1, maxInFlight.get())
            c.close()
        } finally { releaseFirst.complete(Unit); scope.cancel(); server.shutdown() }
    }

    @Test
    fun p1_7_p1_8_swarmLaunchCrashBeforeReceiptReusesParkedMemberWithoutRerunningAndCompensatedRetries() = runBlocking {
        val workerRuns = AtomicInteger(0)
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (request.messages.any { "only-once-brief" in it.content }) workerRuns.incrementAndGet()
                emit(ModelEvent.TextDelta("done")); emit(ModelEvent.Completed)
            }
        }
        val ma = MultiAgentPlugin(MultiAgentPluginConfig(enableSwarmTools = true, maxActiveMembers = 1))
        val server = AppServer(AppServerConfig(MemorySessionStore(), WireModelClientFactory { model }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL), plugins = listOf(ma)))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val c = attach(server, scope, "c-crash").also { it.initialize(InitializeParams("tui")) }
            val sid = c.createSession(SessionCreateParams(title = "CrashRoot")).sessionId
            val tid = TreeId(sid)
            val params = SwarmLaunchParams(sid, "coord-go", listOf(SwarmLaunchMemberSpecDto("w1", "WORKER", "only-once-brief")), requestId = "req-crash")
            val fp = cc.noharry.agent.appserver.protocol.jsonrpc.ProtocolJson.encodeToString(SwarmLaunchParams.serializer(), params)
            // Seed IN_PROGRESS intent + completed parked g0 worker (simulating crash right before launch receipt commit).
            ma.swarmLaunchExt.commit(
                tid,
                ExtensionBatch(
                    OperationId("swarm:launch:intent:$sid:req-crash:g0"),
                    events = listOf(ExtensionWrite(SwarmLaunchManager.LAUNCH_STREAM, SwarmToolProvider.DEFAULT_PROVIDER_ID, "launch.intent", """{"sessionId":"$sid","requestId":"req-crash","attemptGen":0,"fingerprint":${kotlinx.serialization.json.JsonPrimitive(fp)}}""")),
                ),
            )
            val auth = ma.deriveSwarmAuthorization(tid, SessionId(sid), AgentPreset.WORKER)
            val seeded = ma.swarmCoordinator.addMember(tid, SessionId(sid), SwarmMemberSpec("w1", AgentPreset.WORKER, "only-once-brief", authorizationJson = auth.encodeJson(), operationIdOverride = OperationId("swarm:launch:$sid:req-crash:g0:m:0")))
            ma.executionService.awaitAssignment(tid, seeded.assignmentId!!, 5_000L)
            withTimeout(2_000L) { while (ma.boardService.snapshot(tid).members[seeded.memberId]?.state != BoardMemberState.PARKED) delay(15L) }
            assertEquals(1, workerRuns.get())

            // Retrying the identical swarm/launch must NOT re-execute the parked member or fail capacity preflight.
            val resumed = c.swarmLaunch(params)
            assertEquals(listOf(seeded.memberId), resumed.launchedMemberIds)
            delay(80L)
            assertEquals("Crash retry must never execute g1 on already-parked worker", 1, workerRuns.get())
            c.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    @Test
    fun p1_9_p1_10_p1_11_maxDepth1CannotSpawnAfterUpgradeDeadlineAtSignAndSwarmCloseOwnership() = runBlocking {
        val now = AtomicLong(10_000L)
        val slowLoader = AtomicBoolean(false)
        val ma = MultiAgentPlugin(
            MultiAgentPluginConfig(
                enableSwarmTools = true, maxDepth = 1,
                swarmProfileLoader = { _, _ -> if (slowLoader.get()) now.addAndGet(5_000L); null to null },
            ),
        )
        val server = AppServer(
            AppServerConfig(
                MemorySessionStore(), WireModelClientFactory { simpleModel() },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, true, true),
                plugins = listOf(ma), maxSubagentDepth = 1, nowMillis = { now.get() },
            ),
        )
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val c = attach(server, scope, "c-mono").also { it.initialize(InitializeParams("tui")) }
            val sid = c.createSession(SessionCreateParams(title = "MonoRoot")).sessionId
            val tid = TreeId(sid)

            // P1-9a: depth-1 worker under maxDepth=1 must have canSpawn=false.
            val auth1 = ma.deriveSwarmAuthorization(tid, SessionId(sid), AgentPreset.WORKER)
            assertFalse("Depth-1 worker under maxDepth=1 must have canSpawn=false", auth1.canSpawn)

            // P1-9b: slow profile loader advancing clock past deadlineMillis rejects with SWARM_AUTH_EXPIRED.
            slowLoader.set(true)
            val expErr = runCatching {
                c.swarmLaunch(SwarmLaunchParams(sid, "go", listOf(SwarmLaunchMemberSpecDto("wexp", "WORKER", "b")), deadlineMillis = 1_000L))
            }.exceptionOrNull()
            assertNotNull("Expired launch deadline must reject instead of clamping to 1ms", expErr)
            slowLoader.set(false)

            // P1-10: directedTo="@" rejected by protocol AND BoardService (never broadcast).
            assertNotNull(runCatching { SwarmPostParams(sid, "hi", directedTo = "@") }.exceptionOrNull())
            val boardReject = ma.boardService.postMessage(tid, "coordinator", "hi", directedTo = "@")
            assertTrue("BoardService must reject directedTo='@'", boardReject is BoardMutationResult.Rejected)

            // P1-11: sibling cannot swarm/close another worker or bulk-close all.
            val w1 = ma.swarmCoordinator.addMember(tid, SessionId(sid), SwarmMemberSpec("w1", AgentPreset.WORKER, "b1", authorizationJson = auth1.encodeJson()))
            val w2 = ma.swarmCoordinator.addMember(tid, SessionId(sid), SwarmMemberSpec("w2", AgentPreset.WORKER, "b2", authorizationJson = auth1.encodeJson()))
            assertNotNull("Sibling must not close another worker", runCatching { c.swarmClose(SwarmCloseParams(w1.sessionId, w2.memberId)) }.exceptionOrNull())
            assertNotNull("Non-coordinator must not bulk-close swarm", runCatching { c.swarmClose(SwarmCloseParams(w1.sessionId, null)) }.exceptionOrNull())
            c.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    @Test
    fun p1_12_directTurnToolWriteOnUpgradedLegacyBoardMigratesHistoryBeforeFirstWrite() = runBlocking {
        val dir = Files.createTempDirectory("p3r3-legacy-tool").toFile()
        val store1 = FlogSessionStore(dir.absolutePath, FlogConfig(defaultDurability = DurabilityMode.BARRIER_SYNC))
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = simpleModel(), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val legacyBoard = BoardService(store1, BoardService.contributionSubmitter { tid, c -> rt1.contributeExtension(SessionId(tid.value), c) })
        val sid = try {
            val root = rt1.createSession(SessionOptions(title = "LegacyToolRoot"))
            legacyBoard.postMessage(TreeId(root.id.value), "coordinator", "pre-upgrade-msg", fromName = "coordinator")
            root.id.value
        } finally { rt1.shutdown(); store1.close() }

        val postModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(2)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (request.messages.none { it.role == "tool" }) {
                    emit(ModelEvent.ToolCall("c1", "post_message", """{"body":"post-upgrade-msg"}""")); emit(ModelEvent.Completed)
                } else { emit(ModelEvent.TextDelta("posted")); emit(ModelEvent.Completed) }
            }
        }
        val store2 = FlogSessionStore(dir.absolutePath, FlogConfig(defaultDurability = DurabilityMode.BARRIER_SYNC))
        val ma2 = MultiAgentPlugin(MultiAgentPluginConfig(enableSwarmTools = true))
        val server2 = AppServer(AppServerConfig(store2, WireModelClientFactory { postModel }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL), plugins = listOf(ma2)))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server2.start()
            val c = attach(server2, scope, "c-lt").also { it.initialize(InitializeParams("tui")) }
            // Direct turn/start WITHOUT subscribe or swarm/board first!
            c.startTurn(TurnStartParams(sid, "post update"))
            withTimeout(5_000L) {
                while (ma2.boardService.snapshot(TreeId(sid)).messages.none { it.body == "post-upgrade-msg" }) delay(20L)
            }
            val bodies = c.swarmBoard(SwarmBoardParams(sid)).messages.map { it.body }
            assertTrue("Legacy pre-upgrade history must survive direct turn tool write: $bodies", "pre-upgrade-msg" in bodies)
            assertTrue("New tool write must also be present: $bodies", "post-upgrade-msg" in bodies)
            c.close()
        } finally { scope.cancel(); server2.shutdown(); store2.close(); dir.deleteRecursively() }
    }

    @Test
    fun p2_1_p2_5_p2_6_repeatedCancelUninstallDrainsLiveTurnAndTrajectoryAndDeletedMetrics() = runBlocking {
        val now = AtomicLong(20_000L)
        val childStarted = CompletableDeferred<Unit>()
        val childCancelled = CompletableDeferred<Unit>()
        val slowModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (request.messages.any { "live-drain" in it.content }) {
                    childStarted.complete(Unit)
                    try { delay(30_000L) } finally { childCancelled.complete(Unit) }
                }
                emit(ModelEvent.TextDelta("ok")); emit(ModelEvent.Completed)
            }
        }
        val ma = MultiAgentPlugin(MultiAgentPluginConfig(enableSwarmTools = true))
        val server = AppServer(AppServerConfig(MemorySessionStore(), WireModelClientFactory { slowModel }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL), plugins = listOf(ma), nowMillis = { now.get() }))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val c = attach(server, scope, "c-p2").also { it.initialize(InitializeParams("tui")) }
            val sid = c.createSession(SessionCreateParams(title = "P2Root")).sessionId
            val tid = TreeId(sid)
            val auth = ma.deriveSwarmAuthorization(tid, SessionId(sid), AgentPreset.WORKER)
            val m1 = ma.swarmCoordinator.addMember(tid, SessionId(sid), SwarmMemberSpec("m1", AgentPreset.WORKER, "fast", authorizationJson = auth.encodeJson()))
            // P2-1: Repeated assignment/cancel with advancing clock must both succeed idempotently.
            assertTrue(c.cancelAssignment(AssignmentCancelParams(sid, requireNotNull(m1.assignmentId), "r1")).cancelled)
            now.addAndGet(500L)
            assertTrue("Second cancel at later timestamp must remain idempotent true", c.cancelAssignment(AssignmentCancelParams(sid, requireNotNull(m1.assignmentId), "r2")).cancelled)

            // P2-6: TrajectoryProjector.projectEntries rejects mismatched summary/stream & exportMetrics rejects deleted session.
            val proj = TrajectoryProjector()
            val badSummary = SessionSummaryRecord(SessionId("other"), TreeId("other-tree"), createdAtEpochMillis = 1L, updatedAtEpochMillis = 1L)
            assertNotNull(runCatching { proj.projectEntries(tid, StreamId.forSession(SessionId(sid)), SessionId(sid), emptyList(), badSummary) }.exceptionOrNull())
            val delSid = c.createSession(SessionCreateParams(title = "ToDelete")).sessionId
            c.deleteSession(delSid)
            val metricsErr = runCatching { c.exportMetrics(delSid) }.exceptionOrNull() as? JsonRpcException
            assertNotNull("Deleted session exportMetrics must reject consistently", metricsErr)
            assertTrue("Expected not-found error: ${metricsErr!!.message}", metricsErr.message.orEmpty().contains("not found", ignoreCase = true))

            // P2-5: Uninstalling MultiAgentPlugin during a live child turn drains/interrupts the live turn before revoking scope.
            ma.swarmCoordinator.addMember(tid, SessionId(sid), SwarmMemberSpec("m2", AgentPreset.WORKER, "live-drain", authorizationJson = auth.encodeJson()))
            withTimeout(3_000L) { childStarted.await() }
            assertTrue(server.uninstallPlugin(MultiAgentPlugin.PLUGIN_ID))
            withTimeout(2_000L) { childCancelled.await() }
            c.close()
        } finally { scope.cancel(); server.shutdown() }
    }
}
