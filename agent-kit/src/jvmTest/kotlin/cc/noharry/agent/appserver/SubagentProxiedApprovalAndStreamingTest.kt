@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.appserver

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.appserver.core.AppServer
import cc.noharry.agent.appserver.core.AppServerConfig
import cc.noharry.agent.appserver.core.ProfilePermissionPolicy
import cc.noharry.agent.appserver.core.SwarmHostConfig
import cc.noharry.agent.appserver.plugin.AppServerPlugin
import cc.noharry.agent.appserver.plugin.HostTurnLifecycleHook
import cc.noharry.agent.appserver.plugin.PluginRegistrar
import cc.noharry.agent.appserver.plugin.PluginRuntimeBridge
import cc.noharry.agent.appserver.protocol.ApprovalDecision
import cc.noharry.agent.appserver.protocol.ApprovalMode
import cc.noharry.agent.appserver.protocol.ApprovalRequestParams
import cc.noharry.agent.appserver.protocol.ApprovalRespondParams
import cc.noharry.agent.appserver.protocol.ConfigSetOptionParams
import cc.noharry.agent.appserver.protocol.ConnectionCeilingDto
import cc.noharry.agent.appserver.protocol.InitializeParams
import cc.noharry.agent.appserver.protocol.ItemDeltaNotification
import cc.noharry.agent.appserver.protocol.ItemNotification
import cc.noharry.agent.appserver.protocol.jsonrpc.ProtocolJson
import cc.noharry.agent.appserver.protocol.QuestionAnswerParams
import cc.noharry.agent.appserver.protocol.ServerNotifications
import cc.noharry.agent.appserver.protocol.SessionCreateParams
import cc.noharry.agent.appserver.protocol.SessionReadParams
import cc.noharry.agent.appserver.protocol.SwarmBoardParams
import cc.noharry.agent.appserver.protocol.SwarmMemberStateDto
import cc.noharry.agent.appserver.protocol.TurnCompletedNotification
import cc.noharry.agent.appserver.protocol.TurnStartParams
import cc.noharry.agent.appserver.protocol.UsageUpdatedNotification
import cc.noharry.agent.appserver.protocol.client.AppClient
import cc.noharry.agent.appserver.protocol.transport.InProcessChannels
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.subagent.SubagentToolProvider
import cc.noharry.agent.kit.swarm.SwarmMemberSpec
import cc.noharry.agent.model.WireModelClientFactory
import cc.noharry.agent.session.ExtensionContribution
import cc.noharry.agent.session.ExtensionEventRecord
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.TreeId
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
import kotlinx.serialization.json.JsonPrimitive
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class SubagentProxiedApprovalAndStreamingTest {
    private fun attach(
        server: AppServer,
        scope: CoroutineScope,
        id: String,
        onApproval: (suspend (ApprovalRequestParams) -> ApprovalRespondParams)? = null,
    ): AppClient {
        val (cCh, sCh) = InProcessChannels.pair(capacity = 256)
        server.attach(sCh, id)
        return AppClient(cCh, scope, onApprovalRequest = onApproval)
    }

    private fun writeProbe(writes: AtomicInteger): ToolProvider = object : ToolProvider {
        override val providerId = "fs"
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override suspend fun listTools() = listOf(ToolDescriptor("write_file", "write", """{"type":"object"}""", effectKind = "MUTATING"))
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
            writes.incrementAndGet()
            return ToolCallResult(true, """{"written":true}""")
        }
    }

    private fun swarmAskModel(): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val text = request.messages.joinToString("\n") { listOfNotNull(it.content, it.toolName, it.toolArgumentsJson).joinToString(" ") }
            when {
                "\"written\":true" !in text && "APPROVAL_DENIED" !in text && "INTERACTION_UNAVAILABLE" !in text -> {
                    emit(ModelEvent.ToolCall("w1", "write_file", """{"path":"a.txt"}"""))
                    emit(ModelEvent.Completed)
                }
                "posted-ok" !in text -> {
                    emit(ModelEvent.ToolCall("p1", "post_message", """{"text":"posted-ok"}"""))
                    emit(ModelEvent.Completed)
                }
                else -> {
                    emit(ModelEvent.ToolCall("pk", "swarm_wait", """{"mentions_only":true}"""))
                    emit(ModelEvent.Completed)
                }
            }
        }
    }

    @Test
    fun swarmMemberProxiesApprovalToRootSubscriberUnderAskAndAllowsBoardTools() = runBlocking {
        val writes = AtomicInteger(0)
        val seenRequests = CopyOnWriteArrayList<ApprovalRequestParams>()
        val server = AppServer(
            AppServerConfig(
                store = MemorySessionStore(), clientFactory = WireModelClientFactory { swarmAskModel() },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.ASK, shellEnabled = true, fileEditEnabled = true),
                toolProviders = listOf(writeProbe(writes)), swarmConfig = SwarmHostConfig(enableTools = true),
            ),
        )
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val rootClient = attach(server, scope, "c-root") { req ->
                seenRequests += req
                ApprovalRespondParams(req.sessionId, req.approvalId, ApprovalDecision.APPROVE_ONCE)
            }.also { it.initialize(InitializeParams("tui", ceiling = ConnectionCeilingDto(interactive = true, maxApprovalMode = ApprovalMode.ASK))) }
            val rootSid = rootClient.createSession(SessionCreateParams()).sessionId
            rootClient.subscribe(rootSid)
            val treeId = TreeId(rootSid)
            val auth = server.deriveSwarmAuthorization(treeId, SessionId(rootSid), AgentPreset.WORKER)
            val member = server.swarmCoordinator.addMember(treeId, SessionId(rootSid), SwarmMemberSpec("w1", AgentPreset.WORKER, "do-write", authorizationJson = auth.encodeJson()))
            withTimeout(6_000L) {
                while (rootClient.swarmStatus(rootSid).members.firstOrNull { it.name == "w1" }?.state != SwarmMemberStateDto.PARKED) delay(20L)
            }
            assertEquals(1, writes.get())
            assertEquals(1, seenRequests.size)
            assertEquals(member.sessionId, seenRequests[0].sessionId)
            assertTrue("Proxied reason must carry [subagent: <childId>] prefix, got: ${seenRequests[0].reason}", seenRequests[0].reason.startsWith("[subagent: ${member.sessionId}]"))
            assertTrue(rootClient.swarmBoard(SwarmBoardParams(rootSid)).messages.any { it.body == "posted-ok" })
            rootClient.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    @Test
    fun swarmMemberFailsClosedWithInteractionUnavailableWhenNoInteractiveSubscriberExists() = runBlocking {
        val writes = AtomicInteger(0)
        val server = AppServer(
            AppServerConfig(
                store = MemorySessionStore(), clientFactory = WireModelClientFactory { swarmAskModel() },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.ASK, shellEnabled = true, fileEditEnabled = true),
                toolProviders = listOf(writeProbe(writes)), swarmConfig = SwarmHostConfig(enableTools = true),
            ),
        )
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val headless = attach(server, scope, "c-headless").also {
                it.initialize(InitializeParams("headless", ceiling = ConnectionCeilingDto(interactive = false, maxApprovalMode = ApprovalMode.ASK)))
            }
            val rootSid = headless.createSession(SessionCreateParams()).sessionId
            headless.subscribe(rootSid)
            val treeId = TreeId(rootSid)
            val auth = server.deriveSwarmAuthorization(treeId, SessionId(rootSid), AgentPreset.WORKER)
            val member = server.swarmCoordinator.addMember(treeId, SessionId(rootSid), SwarmMemberSpec("w-no-ui", AgentPreset.WORKER, "do-write", authorizationJson = auth.encodeJson()))
            withTimeout(6_000L) {
                while (headless.swarmStatus(rootSid).members.firstOrNull { it.name == "w-no-ui" }?.state != SwarmMemberStateDto.PARKED) delay(20L)
            }
            assertEquals("Without interactive subscriber, mutating tool must NOT execute", 0, writes.get())
            val toolItem = headless.readSession(SessionReadParams(member.sessionId)).items.first { it.tool == "write_file" }
            assertTrue("Expected INTERACTION_UNAVAILABLE denial, got ${toolItem.output}", toolItem.output.orEmpty().contains("INTERACTION_UNAVAILABLE"))
            assertTrue("Trusted internal post_message must still succeed without interactive subscriber", headless.swarmBoard(SwarmBoardParams(rootSid)).messages.any { it.body == "posted-ok" })
            headless.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    @Test
    fun childSwarmTurnStreamsLiveChannelBDeltasAndUsageToSubscribedClient() = runBlocking {
        val release = CompletableDeferred<Unit>()
        val streamingModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                release.await()
                emit(ModelEvent.TextDelta("live-chunk-1 "))
                emit(ModelEvent.UsageDelta(inputTokens = 12, outputTokens = 4))
                emit(ModelEvent.TextDelta("live-chunk-2"))
                emit(ModelEvent.Completed)
            }
        }
        val server = AppServer(
            AppServerConfig(
                store = MemorySessionStore(), clientFactory = WireModelClientFactory { streamingModel },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL),
                swarmConfig = SwarmHostConfig(enableTools = true),
            ),
        )
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val deltas = CopyOnWriteArrayList<ItemDeltaNotification>()
        val usages = CopyOnWriteArrayList<UsageUpdatedNotification>()
        try {
            server.start()
            val client = attach(server, scope, "c-stream").also { it.initialize(InitializeParams("tui")) }
            val rootSid = client.createSession(SessionCreateParams()).sessionId
            val treeId = TreeId(rootSid)
            val auth = server.deriveSwarmAuthorization(treeId, SessionId(rootSid), AgentPreset.EXPLORER)
            val member = server.swarmCoordinator.addMember(treeId, SessionId(rootSid), SwarmMemberSpec("streamer", AgentPreset.EXPLORER, "stream", authorizationJson = auth.encodeJson()))
            client.subscribe(member.sessionId, focus = false)
            val j1 = scope.launch(start = CoroutineStart.UNDISPATCHED) { client.notificationsOf(ServerNotifications.ITEM_DELTA).collect { if (it.sessionId == member.sessionId) deltas += it } }
            val j2 = scope.launch(start = CoroutineStart.UNDISPATCHED) { client.notificationsOf(ServerNotifications.USAGE_UPDATED).collect { if (it.sessionId == member.sessionId) usages += it } }
            release.complete(Unit)
            withTimeout(5_000L) { while (deltas.isEmpty() || usages.isEmpty()) delay(20L) }
            assertTrue(deltas.joinToString("") { it.text }.contains("live-chunk-1"))
            assertTrue(usages.any { it.usage.inputTokens == 12 && it.usage.outputTokens == 4 })
            j1.cancel(); j2.cancel(); client.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    private fun oneShotAskModel(): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val text = request.messages.joinToString("\n") { listOfNotNull(it.content, it.toolName, it.toolArgumentsJson).joinToString(" ") }
            when {
                "spawn-ask" in text && "child_session_id" !in text -> {
                    emit(ModelEvent.ToolCall("s1", "spawn_subagent", """{"prompt":"child-write","label":"c1"}""")); emit(ModelEvent.Completed)
                }
                "spawn-ask" in text && "\"status\"" !in text -> {
                    val cid = Regex(""""child_session_id":"([^"]+)"""").find(text)!!.groupValues[1]
                    emit(ModelEvent.ToolCall("a1", "await_subagent", """{"child_session_id":"$cid"}""")); emit(ModelEvent.Completed)
                }
                "spawn-ask" in text -> { emit(ModelEvent.TextDelta("parent-done")); emit(ModelEvent.Completed) }
                "child-write" in text && "\"written\":true" !in text && "FILE_EDIT_DISABLED" !in text -> {
                    emit(ModelEvent.ToolCall("cw1", "write_file", "{}")); emit(ModelEvent.Completed)
                }
                "FILE_EDIT_DISABLED" in text -> { emit(ModelEvent.TextDelta("child-blocked")); emit(ModelEvent.Completed) }
                else -> { emit(ModelEvent.TextDelta("child-done")); emit(ModelEvent.Completed) }
            }
        }
    }

    private fun createAskServer(writes: AtomicInteger): AppServer {
        val subPlugin = object : AppServerPlugin {
            override val pluginId = "sub-ask"
            override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) {
                registrar.addToolProvider(SubagentToolProvider(runtimeBridge.subagentHost!!, runtimeBridge::subagentChildBinding))
            }
        }
        return AppServer(
            AppServerConfig(
                MemorySessionStore(), WireModelClientFactory { oneShotAskModel() },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.ASK, allowUnsignedPackages = true),
                toolProviders = listOf(writeProbe(writes)), plugins = listOf(subPlugin),
            ),
        )
    }

    @Test
    fun oneShotSubagentProxiesApprovalAndPlanModeBlocksWrites() = runBlocking {
        val writes = AtomicInteger(0)
        val seenRequests = CopyOnWriteArrayList<ApprovalRequestParams>()
        val server = createAskServer(writes)
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val c = attach(server, scope, "c-one") { req ->
                seenRequests += req
                ApprovalRespondParams(req.sessionId, req.approvalId, ApprovalDecision.APPROVE_ONCE)
            }.also { it.initialize(InitializeParams("tui")) }
            val cfg = c.setConfigOption(ConfigSetOptionParams("planMode", JsonPrimitive(true)))
            assertTrue(cfg.planMode && server.currentConfig().planMode)
            assertFalse(server.effectiveProfilePolicy().shellEnabled)
            assertFalse(server.effectiveProfilePolicy().fileEditEnabled)
            val sid = c.createSession(SessionCreateParams()).sessionId
            val planAuth = server.deriveSwarmAuthorization(TreeId(sid), SessionId(sid), AgentPreset.WORKER)
            assertFalse(planAuth.allowShell || planAuth.allowFileEdit)
            c.subscribe(sid)
            val planDone = scope.async(start = CoroutineStart.UNDISPATCHED) { c.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == sid } }
            c.startTurn(TurnStartParams(sid, "spawn-ask"))
            withTimeout(6_000L) { planDone.await() }
            assertEquals(0, writes.get())

            assertFalse(c.setConfigOption(ConfigSetOptionParams("planMode", JsonPrimitive(false))).planMode)
            val sid2 = c.createSession(SessionCreateParams()).sessionId
            c.subscribe(sid2)
            val done = scope.async(start = CoroutineStart.UNDISPATCHED) { c.notificationsOf(ServerNotifications.TURN_COMPLETED).first { it.sessionId == sid2 } }
            c.startTurn(TurnStartParams(sid2, "spawn-ask"))
            withTimeout(6_000L) { done.await() }
            assertEquals(1, writes.get())
            assertTrue(seenRequests.any { it.tool == "write_file" && it.reason.startsWith("[subagent: ") })
            c.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    @Test
    fun questionOwnershipRejectsOutsiderAndDisconnectFailsClosed() = runBlocking {
        val server = createAskServer(AtomicInteger(0))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val c = attach(server, scope, "c-owner").also { it.initialize(InitializeParams("tui")) }
            val outsider = attach(server, scope, "c-outsider").also { it.initialize(InitializeParams("tui")) }
            val sid = c.createSession(SessionCreateParams()).sessionId
            assertNull(server.askQuestion(SessionId(sid), TurnId("t-q0"), "No subscriber?", timeoutMillis = 200L))
            c.subscribe(sid)
            val askedJob = scope.async(start = CoroutineStart.UNDISPATCHED) { c.notificationsOf(ServerNotifications.QUESTION_ASKED).first { it.sessionId == sid } }
            val answerJob = scope.async { server.askQuestion(SessionId(sid), TurnId("t-q1"), "Proceed?", listOf("yes", "no"), timeoutMillis = 3_000L) }
            val notif = withTimeout(3_000L) { askedJob.await() }
            assertFalse(outsider.answerQuestion(QuestionAnswerParams(notif.sessionId, notif.questionId, "hijack")).accepted)
            assertTrue(c.answerQuestion(QuestionAnswerParams(notif.sessionId, notif.questionId, "yes")).accepted)
            assertEquals("yes", withTimeout(3_000L) { answerJob.await() })
            outsider.close()

            val discAsked = scope.async(start = CoroutineStart.UNDISPATCHED) { c.notificationsOf(ServerNotifications.QUESTION_ASKED).first { it.sessionId == sid } }
            val discAnswer = scope.async { server.askQuestion(SessionId(sid), TurnId("t-q2"), "Still there?", timeoutMillis = 30_000L) }
            withTimeout(3_000L) { discAsked.await() }
            c.close()
            assertNull(withTimeout(3_000L) { discAnswer.await() })
        } finally { scope.cancel(); server.shutdown() }
    }

    @Test
    fun compositeHostTurnLifecycleHooksCleanUpEnteredHooksOnPartialFailure() = runBlocking {
        val log = CopyOnWriteArrayList<String>()
        val h1 = object : HostTurnLifecycleHook {
            override suspend fun beforeTurn(sessionId: SessionId, turnId: TurnId, interactive: Boolean) { log += "one:before" }
            override suspend fun afterTurn(sessionId: SessionId, turnId: TurnId, status: TurnStatus) { log += "one:after:${status.name}" }
        }
        val h2 = object : HostTurnLifecycleHook {
            override suspend fun beforeTurn(sessionId: SessionId, turnId: TurnId, interactive: Boolean) { log += "two:before"; error("hook2-boom") }
            override suspend fun afterTurn(sessionId: SessionId, turnId: TurnId, status: TurnStatus) { log += "two:after:${status.name}" }
        }
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { emit(ModelEvent.TextDelta("never")); emit(ModelEvent.Completed) }
        }
        val server = AppServer(AppServerConfig(MemorySessionStore(), WireModelClientFactory { model }, turnLifecycleHooks = listOf(h1, h2)))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val c = attach(server, scope, "c-hooks").also { it.initialize(InitializeParams("tui")) }
            val sid = c.createSession(SessionCreateParams()).sessionId
            c.subscribe(sid)
            val failed = scope.async(start = CoroutineStart.UNDISPATCHED) { c.notificationsOf(ServerNotifications.TURN_FAILED).first { it.sessionId == sid } }
            c.startTurn(TurnStartParams(sid, "trigger"))
            withTimeout(5_000L) { failed.await() }
            assertEquals(listOf("one:before", "two:before", "one:after:FAILED"), log.toList())
            c.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    @Test
    fun planModeBlockedWriteEmitsDurableItemStartedAndCompletedOverAppClient() = runBlocking {
        val writes = AtomicInteger(0)
        val server = AppServer(
            AppServerConfig(
                MemorySessionStore(), WireModelClientFactory { oneShotAskModel() },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, shellEnabled = true, fileEditEnabled = true),
                toolProviders = listOf(writeProbe(writes)), initialPlanMode = true,
            ),
        )
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            val c = attach(server, scope, "c-plan").also { it.initialize(InitializeParams("tui")) }
            val sid = c.createSession(SessionCreateParams()).sessionId
            c.subscribe(sid)
            val started = CopyOnWriteArrayList<ItemNotification>()
            val completed = CopyOnWriteArrayList<ItemNotification>()
            val (collector, done) = startToolItemCollector(scope, c, sid, started, completed)
            c.startTurn(TurnStartParams(sid, "child-write"))
            withTimeout(5_000L) { done.await() }
            collector.cancel()
            assertEquals(0, writes.get())
            val snap = c.readSession(SessionReadParams(sid)).items.filter { it.kind == "tool_call" }
            assertEquals(1, snap.size)
            assertEquals(snap.map { it.itemId }, started.map { it.item.itemId })
            assertEquals(snap.map { it.itemId }, completed.map { it.item.itemId })
            assertTrue(completed[0].cursorSeq > started[0].cursorSeq)
            assertEquals("FAILED", completed[0].item.status)
            assertTrue("FILE_EDIT_DISABLED" in completed[0].item.output.orEmpty())
            c.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    @Test
    fun rejectedUnknownToolRedactsSecretNameAndSurvivesConcurrentExtensionOverAppClient() = runBlocking {
        val marker = "fixtureMark90"
        var round = 0
        val model = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if (round++ == 0) { emit(ModelEvent.ToolCall("u1", "absent_$marker", """{"k":"$marker"}""")); emit(ModelEvent.Completed) }
                else { emit(ModelEvent.TextDelta("done")); emit(ModelEvent.Completed) }
            }
        }
        val server = AppServer(AppServerConfig(MemorySessionStore(), WireModelClientFactory { model }))
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try {
            server.start()
            server.runtime.registerSecrets { listOf(marker) }
            val c = attach(server, scope, "c-sec").also { it.initialize(InitializeParams("tui")) }
            val sid = c.createSession(SessionCreateParams()).sessionId
            c.subscribe(sid)
            val started = CopyOnWriteArrayList<ItemNotification>(); val completed = CopyOnWriteArrayList<ItemNotification>()
            val (collector, done) = startToolItemCollector(scope, c, sid, started, completed)
            val obs = scope.launch(start = CoroutineStart.UNDISPATCHED) {
                server.runtime.observeStream(TreeId(sid), StreamId.forSession(SessionId(sid))).first { it.type == "v2.tool.result" }
                server.runtime.contributeExtension(SessionId(sid), ExtensionContribution("ext-app-1", sid, listOf(ExtensionEventRecord("audit", "noted", "{}"))))
            }
            c.startTurn(TurnStartParams(sid, "go"))
            withTimeout(5_000L) { done.await(); obs.join() }
            collector.cancel()
            assertEquals(1, started.size); assertEquals(1, completed.size)
            val snap = c.readSession(SessionReadParams(sid)).items.filter { it.kind == "tool_call" }
            assertEquals(snap.map { it.itemId }, started.map { it.item.itemId })
            assertEquals(snap.map { it.itemId }, completed.map { it.item.itemId })
            (snap + started.map { it.item } + completed.map { it.item }).forEach { item ->
                assertFalse(marker in item.tool.orEmpty()); assertFalse(marker in item.argumentsJson.orEmpty()); assertFalse(marker in item.output.orEmpty())
            }
            val c2 = attach(server, scope, "c-sec-handoff").also { it.initialize(InitializeParams("tui")) }
            val readHead = c2.readSession(SessionReadParams(sid)).cursorSeq
            val lateItems = CopyOnWriteArrayList<ItemNotification>()
            val j3 = scope.launch(start = CoroutineStart.UNDISPATCHED) { c2.notificationsOf(ServerNotifications.ITEM_COMPLETED).collect { if (it.sessionId == sid && it.item.kind == "tool_call") lateItems += it } }
            c2.subscribe(sid, afterSeq = readHead)
            delay(50L); j3.cancel()
            assertTrue("subscribe(afterSeq=headSeq) must not re-deliver completed tool", lateItems.isEmpty())
            c2.close(); c.close()
        } finally { scope.cancel(); server.shutdown() }
    }

    private fun startToolItemCollector(
        scope: CoroutineScope,
        client: AppClient,
        sid: String,
        started: MutableList<ItemNotification>,
        completed: MutableList<ItemNotification>,
    ): Pair<kotlinx.coroutines.Job, CompletableDeferred<Unit>> {
        val done = CompletableDeferred<Unit>()
        val job = scope.launch(start = CoroutineStart.UNDISPATCHED) {
            client.notifications.collect { note ->
                val params = note.params ?: return@collect
                when (note.method) {
                    ServerNotifications.ITEM_STARTED.name -> ProtocolJson.decodeFromJsonElement(ItemNotification.serializer(), params)
                        .takeIf { it.sessionId == sid && it.item.kind == "tool_call" }?.let(started::add)
                    ServerNotifications.ITEM_COMPLETED.name -> ProtocolJson.decodeFromJsonElement(ItemNotification.serializer(), params)
                        .takeIf { it.sessionId == sid && it.item.kind == "tool_call" }?.let(completed::add)
                    ServerNotifications.TURN_COMPLETED.name -> ProtocolJson.decodeFromJsonElement(TurnCompletedNotification.serializer(), params)
                        .takeIf { it.sessionId == sid }?.let { done.complete(Unit) }
                }
            }
        }
        return job to done
    }
}
