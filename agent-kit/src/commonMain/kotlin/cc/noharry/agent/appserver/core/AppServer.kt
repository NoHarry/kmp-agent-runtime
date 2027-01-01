@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.appserver.core

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnOptions
import cc.noharry.agent.appserver.config.CanonicalEndpoint
import cc.noharry.agent.appserver.config.ConfigFilePort
import cc.noharry.agent.appserver.config.EndpointCredentialUnit
import cc.noharry.agent.appserver.config.InMemoryConfigFilePort
import cc.noharry.agent.appserver.config.ModelProfileResolver
import cc.noharry.agent.appserver.config.OfficialEndpointRegistry
import cc.noharry.agent.appserver.config.OfficialEndpointSpec
import cc.noharry.agent.appserver.config.ProfileConfigStore
import cc.noharry.agent.appserver.config.ProfileSecurityCeiling
import cc.noharry.agent.appserver.config.RemoteModelListFetcher
import cc.noharry.agent.appserver.config.ServerConfigSnapshot
import cc.noharry.agent.appserver.delivery.HostDeliveryEnvelope
import cc.noharry.agent.appserver.delivery.HostDeliveryLoop
import cc.noharry.agent.appserver.delivery.HostIngressRequest
import cc.noharry.agent.appserver.delivery.HostIngressService
import cc.noharry.agent.appserver.delivery.InteractionRouter
import cc.noharry.agent.appserver.delivery.TargetDeliveryEffectBuilder
import cc.noharry.agent.appserver.plugin.AppServerPlugin
import cc.noharry.agent.appserver.plugin.CallerPolicySnapshot
import cc.noharry.agent.appserver.plugin.HostExtensionBridge
import cc.noharry.agent.appserver.plugin.HostTurnLifecycleHook
import cc.noharry.agent.appserver.plugin.PluginGrant
import cc.noharry.agent.appserver.plugin.PluginKernel
import cc.noharry.agent.appserver.plugin.PluginTurnBindingRequest
import cc.noharry.agent.appserver.plugin.ScopedWorkHandler
import cc.noharry.agent.appserver.protocol.ApprovalMode
import cc.noharry.agent.appserver.protocol.ConfigChangedNotification
import cc.noharry.agent.appserver.protocol.ConfigSnapshotDto
import cc.noharry.agent.appserver.protocol.ExperimentalAppServerApi
import cc.noharry.agent.appserver.protocol.QuestionAskedNotification
import cc.noharry.agent.appserver.protocol.SandboxMode as ProtocolSandboxMode
import cc.noharry.agent.appserver.protocol.ServerNotifications
import cc.noharry.agent.appserver.protocol.SessionItemDto
import cc.noharry.agent.appserver.protocol.SessionListChangedNotification
import cc.noharry.agent.appserver.protocol.jsonrpc.JsonRpcPeer
import cc.noharry.agent.appserver.protocol.transport.MessageChannel
import cc.noharry.agent.appserver.rpc.DualChannelStreamPump
import cc.noharry.agent.appserver.rpc.ExtensionRoute
import cc.noharry.agent.appserver.rpc.ExtensionRpcRouter
import cc.noharry.agent.appserver.rpc.RpcErrorMapper
import cc.noharry.agent.appserver.rpc.SessionRpcRouter
import cc.noharry.agent.appserver.rpc.TerminalProbe
import cc.noharry.agent.kit.trajectory.MetricsExportV1
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.AgentSession
import cc.noharry.agent.session.ExtensionContribution
import cc.noharry.agent.session.JournalEntry
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnHandle
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnLifecycleHook
import cc.noharry.agent.session.TurnLifecycleOutcome
import cc.noharry.agent.session.TurnLookup
import cc.noharry.agent.spi.ToolAccess
import cc.noharry.agent.spi.model.ModelRef
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.PendingEvent
import cc.noharry.agent.store.TreeId
import kotlin.concurrent.atomics.AtomicLong
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlin.random.Random
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull

/** Admitted turn handle bundled with its captured environment and pre-start stream head sequence. */
internal data class AdmittedTurn(val handle: TurnHandle, val env: TurnEnvironment, val preStartHeadSeq: Long)

/**
 * Unified pure-KMP production host collapsing Desktop, Android, and iOS onto one `commonMain` server
 * over Ring-1 [DefaultAgentRuntime] and `:agent-store` [SessionStore].
 *
 * Strictly domain-agnostic: carries zero Swarm, Subagent, or multi-agent coupling in core; multi-agent
 * features compose cleanly via first-party [cc.noharry.agent.appserver.multiagent.MultiAgentPlugin].
 */
@OptIn(ExperimentalAtomicApi::class)
@ExperimentalAppServerApi
class AppServer(val config: AppServerConfig) {
    internal data class TurnConstraintRecord(
        val ceiling: ConnectionCeiling,
        val turnPolicy: TurnPermissionPolicy,
        val deadlineEpochMillis: Long?,
    )

    internal data class CapturedPluginAdmission(
        val realHostBinding: TurnExecutionBinding,
        val opaqueStub: TurnExecutionBinding,
        val pendingChildConstraint: TurnConstraintRecord? = null,
    )

    private val lifecycle = ServerLifecycle()

    private val serverScope = CoroutineScope(SupervisorJob() + config.dispatcher)
    private val connMutex = Mutex()
    private val connections = LinkedHashMap<String, ServerConnectionSession>()
    private val peers = LinkedHashMap<String, JsonRpcPeer>()
    private val activeHandles = LinkedHashMap<SessionId, ArrayDeque<TurnHandle>>()
    private val turnConstraints = LinkedHashMap<Pair<SessionId, TurnId>, TurnConstraintRecord>()
    private val inheritedChildConstraints = LinkedHashMap<SessionId, TurnConstraintRecord>()
    private val sessionLifecycleMutexes = LinkedHashMap<SessionId, Mutex>()
    private val extraSecrets = LinkedHashMap<Long, Pair<Boolean, () -> Collection<String>>>()
    private val connSeq = AtomicLong(0L); private val secretSeq = AtomicLong(0L)
    private val startMutex = Mutex(); private var started = false
    private var secretHandle: AutoCloseable? = null
    private val startupInstanceGrants: List<Pair<AppServerPlugin, PluginGrant>> =
        config.plugins.mapNotNull { p -> config.pluginGrants[p.pluginId.trim()]?.let { g -> p to g.immutableCopy() } }

    internal val leaseAwareStore = LeaseAwareSessionStore(config.store)
    internal val extensionRouter = ExtensionRpcRouter()
    internal val configStore = createConfigStore()
    internal val modelResolver = ModelProfileResolver(config.clientFactory, config.envLookup, config.httpTransport, officialRegistry = configStore.officialRegistry)
    internal val deliveryLoop = HostDeliveryLoop(leaseAwareStore, holderHint = "${config.serverName}-delivery", nowMillis = config.nowMillis)
    internal val ingressService = HostIngressService(leaseAwareStore, deliveryLoop, nowMillis = config.nowMillis)
    internal val interactionRouter = InteractionRouter()

    internal val pluginKernel = PluginKernel(
        extensionRouter = extensionRouter,
        staticProviderIds = config.toolProviders.map { it.providerId }.toSet(),
    ) { pluginId, installGen, grant ->
        AppServerPluginBridge(pluginId, installGen, this, grant, serverScope)
    }
    internal val extensionBridge = HostExtensionBridge { connMutex.withLock { connections.values.toList() } }
    internal val streamPump = DualChannelStreamPump(
        scope = serverScope,
        extensionBridge = extensionBridge,
        connectionsProvider = { connMutex.withLock { connections.values.toList() } },
        approvalProxyTargetsProvider = ::resolveApprovalProxyTargets,
        notificationProjectorsProvider = { pluginKernel.snapshot().notificationProjectors },
    )
    internal val envFactory = TurnEnvironmentFactory(
        configStore, modelResolver, pluginKernel, config.profilePolicy,
        config.toolProviders, config.providerTrustLevels, config.requiredProviderIds,
        config.trustedAutoApproveProviderIds,
        config.contextContributors, config.completionHooks, config.compactionStrategy,
        config.defaultMaxRounds, config.defaultMaxToolCallsPerTurn, config.defaultReasoningEffort,
        config.maxHistoryChars,
    )

    private val runtimeLifecycleHook = object : TurnLifecycleHook {
        override suspend fun onTurnAdmitted(sessionId: SessionId, handle: TurnHandle) {
            val preHeadSeq = config.store.getSummary(sessionId)?.headSeq ?: 0L
            streamPump.attachTurn(sessionId, handle, preHeadSeq, ::findFreshTerminalSeq)
        }
        override suspend fun afterTurn(sessionId: SessionId, turnId: TurnId, outcome: TurnLifecycleOutcome) {
            connMutex.withLock { turnConstraints.remove(sessionId to turnId) }
            streamPump.cancelTurnApprovals(sessionId, turnId, "Turn finished")
        }
        override suspend fun beforeDeleteSession(sessionId: SessionId) {
            interactionRouter.cancelSession(sessionId, "Session deleted")
            streamPump.cancelSessionApprovals(sessionId, "Session deleted")
            connMutex.withLock {
                turnConstraints.keys.filter { it.first == sessionId }.forEach(turnConstraints::remove)
                inheritedChildConstraints.remove(sessionId)
            }
            allLifecycleHooks().forEach { it.beforeSessionDelete(sessionId) }
        }
    }

    internal val runtime: DefaultAgentRuntime = DefaultAgentRuntime(
        store = leaseAwareStore,
        config = RuntimeConfig(
            modelClient = envFactory.fallbackModelClient, toolProviders = config.toolProviders,
            systemInstructions = config.systemInstructions,
            defaultApprovalPolicy = config.initialApprovalMode?.let(TurnEnvironmentFactory::toApprovalPolicy) ?: config.profilePolicy.maxApprovalPolicy,
            maxRounds = config.defaultMaxRounds ?: Int.MAX_VALUE,
            maxToolCalls = config.defaultMaxToolCallsPerTurn ?: Int.MAX_VALUE,
            maxHistoryChars = config.maxHistoryChars ?: 120_000,
            completionHooks = emptyList(), contextContributors = emptyList(), compactionStrategy = null,
            turnLifecycleHook = runtimeLifecycleHook, holderHint = config.serverName,
            dispatcher = config.dispatcher, nowMillis = config.nowMillis,
            maxSubagentDepth = config.maxSubagentDepth, maxConcurrentSubagents = config.maxConcurrentSubagents,
        ),
    )

    /** Ring-1 [AgentRuntime] exposed for host shells. */
    val agentRuntime: AgentRuntime get() = runtime

    private val rpcRouter = SessionRpcRouter(this, streamPump, extensionRouter)

    /** Invokes all plugin-registered [cc.noharry.agent.appserver.plugin.HostRecoveryHandler]s for [treeId]. */
    suspend fun recoverTree(treeId: TreeId) {
        for (handler in pluginKernel.snapshot().recoveryHandlers) handler.recoverTree(treeId)
    }

    /**
     * Prompts interactive subscribers for an answer via `question/asked` -> `question/answer`
     * (falling back to parent/root subscribers for child sessions). Returns `null` if no interactive
     * subscriber exists or if [timeoutMillis] expires before an answer arrives.
     */
    suspend fun askQuestion(
        sessionId: SessionId,
        turnId: TurnId,
        text: String,
        choices: List<String> = emptyList(),
        timeoutMillis: Long? = null,
    ): String? {
        val questionId = "q-${randomHex32().take(12)}"
        val expiresAt = timeoutMillis?.let { config.nowMillis() + it }
        val (targets, deliverySessionId, notif, deferred) = connMutex.withLock {
            val (resolvedTargets, deliveryId, proxied) = resolveInteractiveQuestionTargetsLocked(sessionId) ?: return null
            val promptText = if (proxied) "[child: ${sessionId.value}] $text" else text
            val n = QuestionAskedNotification(
                deliveryId.value, turnId.value, questionId, promptText, choices,
                async = false, expiresAtEpochMillis = expiresAt,
            )
            val targetIds = resolvedTargets.mapTo(linkedSetOf()) { it.connectionId }
            val d = interactionRouter.registerQuestion(n, originSessionId = sessionId, targetConnectionIds = targetIds)
            RegisteredQuestionDelivery(resolvedTargets, deliveryId, n, d)
        }
        return try {
            val failed = targets.filterNot { conn -> conn.deliverDurable(ServerNotifications.QUESTION_ASKED, notif) }
                .map { it.connectionId }
            if (interactionRouter.failQuestionTargets(deliverySessionId, questionId, failed)) return null
            if (timeoutMillis != null) withTimeoutOrNull(timeoutMillis) { deferred.await() } else deferred.await()
        } catch (cancelled: CancellationException) {
            if (currentCoroutineContext().isActive) null else throw cancelled
        } finally {
            withContext(NonCancellable) { interactionRouter.cancelQuestion(deliverySessionId, questionId, "Question closed") }
        }
    }

    private data class RegisteredQuestionDelivery(
        val targets: List<ServerConnectionSession>,
        val deliverySessionId: SessionId,
        val notification: QuestionAskedNotification,
        val deferred: kotlinx.coroutines.CompletableDeferred<String>,
    )

    suspend fun start() = startMutex.withLock {
        if (started) return@withLock
        configStore.loadPersisted(); refreshRegisteredSecrets()
        val installedIds = mutableListOf<String>()
        try {
            config.plugins.forEach { p ->
                val boundGrant = startupInstanceGrants.firstOrNull { it.first === p }?.second
                val snapId = p.pluginId.trim()
                if (pluginKernel.install(p, config.profilePolicy, config.pluginTrustVerifier, startupBoundGrant = boundGrant)) {
                    installedIds += snapId
                }
            }
            started = true
        } catch (err: Throwable) {
            installedIds.asReversed().forEach { runCatching { pluginKernel.uninstall(it) } }
            throw err
        }
    }

    internal suspend fun refreshRegisteredSecrets() = connMutex.withLock {
        secretHandle?.close(); secretHandle = runtime.registerSecrets { collectConfigSecrets() }
    }

    /** Attaches one bidirectional JSON-RPC [MessageChannel] as an independent connection session. */
    fun attach(channel: MessageChannel, connectionId: String? = null): String {
        val cid = connectionId?.takeIf { it.isNotBlank() } ?: "conn-${connSeq.fetchAndAdd(1L) + 1L}"
        lateinit var connSession: ServerConnectionSession
        val peer = JsonRpcPeer(
            channel = channel, scope = serverScope,
            onRequest = { req -> rpcRouter.handle(connSession, req) },
            onNotification = {}, onClosed = { serverScope.launch { detach(cid) } },
        )
        connSession = ServerConnectionSession.overPeer(cid, peer, serverScope, config.outboundChannelCapacity, config.durableChannelCapacity)
        serverScope.launch {
            connMutex.withLock { connections[cid] = connSession; peers[cid] = peer }
            peer.start()
        }
        return cid
    }

    suspend fun registerExtensionRoute(route: ExtensionRoute) = extensionRouter.register(route)

    suspend fun registerSecrets(explicitShortLiterals: Boolean = false, supplier: () -> Collection<String>): AutoCloseable {
        val id = secretSeq.fetchAndAdd(1L) + 1L
        connMutex.withLock { extraSecrets[id] = explicitShortLiterals to supplier }
        val inner = runtime.registerSecrets(explicitShortLiterals, supplier)
        return AutoCloseable {
            inner.close()
            serverScope.launch { connMutex.withLock { extraSecrets.remove(id) } }
        }
    }

    suspend fun installPlugin(plugin: AppServerPlugin, grant: PluginGrant? = null): Boolean =
        pluginKernel.install(plugin, config.profilePolicy, config.pluginTrustVerifier, explicitGrant = grant)

    suspend fun uninstallPlugin(pluginId: String): Boolean = pluginKernel.uninstall(pluginId)
    suspend fun contributeExtension(sessionId: SessionId, contribution: ExtensionContribution): CommitResult = runtime.contributeExtension(sessionId, contribution)

    suspend fun scheduleHostDelivery(deliveryId: DeliveryId, targetTreeId: TreeId, targetSessionId: SessionId, kind: String, payloadJson: String): CommitResult =
        deliveryLoop.scheduleDelivery(HostDeliveryEnvelope(deliveryId, targetTreeId, targetSessionId, kind, payloadJson))

    suspend fun runHostDeliveryPass(effectBuilder: (suspend (DeliveryId, TreeId, SessionId, String, String, Long) -> List<PendingEvent>)? = null): Int {
        val handlers = pluginKernel.snapshot().workHandlers
        return deliveryLoop.deliverPendingOnce(
            TargetDeliveryEffectBuilder { e, now ->
                if (effectBuilder != null) {
                    effectBuilder(e.deliveryId, e.targetTreeId, e.targetSessionId, e.kind, e.payloadJson, now)
                } else {
                    dispatchScopedWorkHandlers(handlers, e, now)
                }
            },
        ).deliveredIds.size
    }

    private suspend fun dispatchScopedWorkHandlers(
        handlers: List<ScopedWorkHandler>,
        e: HostDeliveryEnvelope,
        now: Long,
    ): List<PendingEvent> {
        for (scoped in handlers) {
            val produced = scoped.handler.handleDelivery(e.deliveryId, e.targetTreeId, e.targetSessionId, e.kind, e.payloadJson, now)
                ?: continue
            for (ev in produced) {
                require(ev.streamId.value.startsWith("ext:")) {
                    "PLUGIN_CAPABILITY_DENIED: work handler '${scoped.pluginId}' cannot write non-extension stream '${ev.streamId.value}'."
                }
                require(ev.type.startsWith("ext.")) {
                    "PLUGIN_CAPABILITY_DENIED: work handler '${scoped.pluginId}' may only emit 'ext.<ns>.<type>' events, got '${ev.type}'."
                }
                val ns = ev.streamId.value.removePrefix("ext:").substringBefore('.')
                val typeNs = ev.type.removePrefix("ext.").substringBefore('.')
                require(ns in scoped.allowedNamespaces && typeNs in scoped.allowedNamespaces) {
                    "PLUGIN_CAPABILITY_DENIED: work handler '${scoped.pluginId}' lacks namespace '$ns'/'$typeNs'."
                }
            }
            return produced
        }
        return emptyList()
    }

    suspend fun submitIngress(operationId: OperationId, deliveryId: DeliveryId, source: String, targetTreeId: TreeId, targetSessionId: SessionId, kind: String, payloadJson: String): CommitResult =
        ingressService.submitIngress(HostIngressRequest(operationId, deliveryId, source, targetTreeId, targetSessionId, kind, payloadJson))

    fun currentConfig(): ConfigSnapshotDto = configStore.snapshot.value.toProtocolDto()

    suspend fun prepareForBackground(timeoutMillis: Long = 5_000L): Boolean = lifecycle.prepare(
        timeoutMillis,
        prepareHooks = { pluginKernel.snapshot().backgroundLifecycleHooks.forEach { it.prepareForBackground() } },
        drain = {
            interruptAllActiveTurns()
            connMutex.withLock { activeHandles.isEmpty() } && leaseAwareStore.activeLeaseCount() == 0
        },
    )

    fun resumeFromBackground() = lifecycle.resume(serverScope) {
        for (hook in pluginKernel.snapshot().backgroundLifecycleHooks) {
            if (!currentCoroutineContext().isActive) break
            hook.resumeFromBackground()
        }
    }

    suspend fun interruptAllActiveTurns() {
        val handles = connMutex.withLock { activeHandles.values.flatten() }
        handles.forEach { runCatching { it.interrupt() } }; handles.forEach { runCatching { it.await() } }
        streamPump.interruptAllActiveTurns()
    }

    suspend fun shutdown() = lifecycle.shutdown {
        // Release blocked senders before awaiting runners that may be publishing their terminal notices.
        connMutex.withLock { connections.values.toList() }.forEach { it.close() }
        pluginKernel.snapshot().backgroundLifecycleHooks.forEach { runCatching { it.prepareForBackground() } }
        interruptAllActiveTurns()
        interactionRouter.cancelAll("Server shutting down")
        streamPump.shutdown()
        val (conns, activePeers) = connMutex.withLock {
            val c = connections.values.toList(); val p = peers.values.toList()
            connections.clear(); peers.clear(); activeHandles.clear(); turnConstraints.clear(); inheritedChildConstraints.clear(); extraSecrets.clear()
            c to p
        }
        conns.forEach { it.close() }; activePeers.forEach { it.close() }
        secretHandle?.close(); secretHandle = null
        runtime.shutdown()
        pluginKernel.shutdown()
        serverScope.cancel()
    }

    internal suspend fun startTurnWithEnvironment(
        session: AgentSession, input: TurnInput, ceiling: ConnectionCeiling,
        turnPolicy: TurnPermissionPolicy, maxRounds: Int?, deadlineMillis: Long?,
        requestId: String? = null, maxToolCallsPerTurn: Int? = null, reasoningEffort: String? = null,
        deadlineEpochMillis: Long? = null,
    ): AdmittedTurn = withAdmission(session.id) {
        val (sessionPolicy, sessionModel) = resolveDurableSessionPolicy(session)
        val bounds = intersectDirectChildTurnBounds(session.id, ceiling, turnPolicy, deadlineMillis)
        val deadline = minOfNotNull(deadlineEpochMillis, bounds.deadlineEpochMillis)
        val constraints = TurnConstraintRecord(bounds.ceiling, bounds.turnPolicy, deadline)
        val constraintHook = turnConstraintLifecycleHook(bounds.ceiling, bounds.turnPolicy, deadline)
        val env = envFactory.capture(
            bounds.ceiling, sessionPolicy, bounds.turnPolicy, maxRounds, deadlineMillis, deadline,
            requestId, maxToolCallsPerTurn, reasoningEffort, sessionModel, listOf(constraintHook) + config.turnLifecycleHooks,
            extraToolAccess = bounds.toolAccess,
        )
        val preHeadSeq = config.store.getSummary(session.id)?.headSeq ?: 0L
        val handle = startTracked(session, input, env.options, env.binding, constraints)
        AdmittedTurn(handle, env, preHeadSeq)
    }

    private suspend fun <T> withAdmission(sid: SessionId, block: suspend () -> T): T = lifecycle.admit {
        val lock = connMutex.withLock { sessionLifecycleMutexes.getOrPut(sid) { Mutex() } }
        lock.withLock {
            lifecycle.requireActive()
            block()
        }
    }

    internal suspend fun admitPluginTurn(
        session: AgentSession, input: TurnInput, options: TurnOptions, admission: CapturedPluginAdmission,
        checkInstalled: () -> Unit,
    ): TurnHandle = withAdmission(session.id) {
        checkInstalled()
        startTracked(session, input, options, admission.realHostBinding, admission.pendingChildConstraint, inherit = true)
    }

    private suspend fun startTracked(
        session: AgentSession, input: TurnInput, options: TurnOptions, binding: TurnExecutionBinding,
        constraints: TurnConstraintRecord?, inherit: Boolean = false,
    ): TurnHandle {
        lifecycle.requireActive()
        if (binding.deadlineEpochMillis?.let { config.nowMillis() >= it } == true) {
            throw RpcErrorMapper.rejected("TURN_DEADLINE_EXPIRED", "Turn deadline expired before admission.")
        }
        val handle = session.startTurn(input, options, binding)
        withContext(NonCancellable) {
            if (!lifecycle.isAcceptingTurns()) {
                runCatching { handle.interrupt() }
                runCatching { handle.await() }
                lifecycle.requireActive()
            }
            connMutex.withLock {
                val queue = activeHandles.getOrPut(session.id) { ArrayDeque() }
                if (queue.none { it === handle }) queue.addLast(handle)
                if (constraints != null) {
                    turnConstraints.getOrPut(session.id to handle.id) { constraints }
                    if (inherit) inheritedChildConstraints[session.id] = constraints
                }
            }
            watchTurnCompletion(session.id, handle)
        }
        return handle
    }

    internal suspend fun startPluginScopedTurn(
        connectionId: String,
        sessionId: SessionId,
        input: TurnInput,
        ceiling: ConnectionCeiling,
        turnPolicy: TurnPermissionPolicy,
        maxRounds: Int?,
        deadlineMillis: Long?,
        requestId: String?,
        maxToolCallsPerTurn: Int?,
        reasoningEffort: String?,
        deadlineEpochMillis: Long?,
    ): Pair<TurnId, Long> {
        val conn = connMutex.withLock { connections[connectionId] }
            ?: throw RpcErrorMapper.rejected("UNKNOWN_CONNECTION", "Unknown or closed connection '$connectionId'.")
        val authoritativeCeiling = conn.requireInitialized("turn/start")
        conn.requireEndpointUnchanged(currentConfig().canonicalEndpoint, "turn/start")
        val effectiveCeiling = intersectCeilings(authoritativeCeiling, ceiling) ?: authoritativeCeiling
        val session = try {
            runtime.openSession(sessionId)
        } catch (e: NoSuchElementException) {
            throw RpcErrorMapper.rejected(RpcErrorMapper.CODE_SESSION_NOT_FOUND, e.message ?: "Session '${sessionId.value}' not found.")
        }
        val admitted = startTurnWithEnvironment(
            session, input, effectiveCeiling, turnPolicy, maxRounds, deadlineMillis, requestId, maxToolCallsPerTurn, reasoningEffort, deadlineEpochMillis,
        )
        streamPump.attachTurn(sessionId, admitted.handle, admitted.preStartHeadSeq, ::findFreshTerminalSeq)
        return admitted.handle.id to admitted.env.configRevision
    }

    internal suspend fun capturePluginTurnBinding(
        targetSid: SessionId,
        req: PluginTurnBindingRequest,
        grant: PluginGrant,
    ): CapturedPluginAdmission {
        req.deniedFailure?.let { (code, message) ->
            val denied = buildHostDeniedBinding(code, message, req.requestId)
            return CapturedPluginAdmission(denied, TurnExecutionBinding(toolAccess = ToolAccess.None, requestId = req.requestId))
        }
        val (durableSessionPolicy, durableModel) = resolveDurableSessionPolicy(runtime.openSession(targetSid))
        val effectiveSessionPolicy = intersectSessionPolicies(durableSessionPolicy, req.sessionPolicy)
        val bounds = intersectDirectChildTurnBounds(targetSid, req.connectionCeiling, req.turnPolicy, req.deadlineMillis)
        val effCeiling = bounds.ceiling
        val effTurn = bounds.turnPolicy
        val effDeadline = minOfNotNull(req.deadlineEpochMillis, bounds.deadlineEpochMillis)
        val effAccess = (req.extraToolAccess ?: ToolAccess.All).intersect(bounds.toolAccess ?: ToolAccess.All).takeUnless { it == ToolAccess.All }
        val hook = turnConstraintLifecycleHook(effCeiling, effTurn, effDeadline)
        val pendingConstraint = if (req.recordChildSessionId != null) TurnConstraintRecord(effCeiling, effTurn, effDeadline) else null
        val extraTrust = if (grant.trustedFirstParty) cc.noharry.agent.spi.ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY else cc.noharry.agent.spi.ToolExecutionTrustLevel.UNTRUSTED_MCP
        val realBinding = envFactory.capture(
            effCeiling, effectiveSessionPolicy, effTurn, req.maxRounds, req.deadlineMillis, effDeadline, req.requestId,
            req.maxToolCallsPerTurn, req.reasoningEffort, req.sessionModel ?: durableModel,
            listOf(hook) + req.hostLifecycleHooks + config.turnLifecycleHooks,
            req.extraToolProviders, extraTrust, req.extraContextContributors, effAccess,
        ).binding
        val opaqueStub = TurnExecutionBinding(toolAccess = realBinding.toolAccess, requestId = realBinding.requestId)
        return CapturedPluginAdmission(realBinding, opaqueStub, pendingConstraint)
    }

    private fun intersectSessionPolicies(durable: SessionPermissionPolicy, requested: SessionPermissionPolicy): SessionPermissionPolicy =
        SessionPermissionPolicy(
            approvalPolicy = intersectOptionalApproval(durable.approvalPolicy, requested.approvalPolicy),
            workspaceId = durable.workspaceId ?: requested.workspaceId,
            allowedDomains = PermissionIntersector.intersectDomains(durable.allowedDomains, requested.allowedDomains),
            shellEnabled = intersectOptionalBool(durable.shellEnabled, requested.shellEnabled),
            fileEditEnabled = intersectOptionalBool(durable.fileEditEnabled, requested.fileEditEnabled),
        )

    private fun buildHostDeniedBinding(code: String, message: String, requestId: String? = null): TurnExecutionBinding {
        val failModel = object : cc.noharry.agent.spi.model.ModelClient {
            override val providerConcurrency = cc.noharry.agent.spi.ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: cc.noharry.agent.spi.model.ModelRequest) =
                kotlinx.coroutines.flow.flow<cc.noharry.agent.spi.model.ModelEvent> { throw IllegalStateException("$code: $message") }
        }
        val denyAll = cc.noharry.agent.session.ToolPolicyEvaluator { _, _, _, _, _ -> cc.noharry.agent.session.ToolPolicyDecision.Deny(message, code) }
        return TurnExecutionBinding(
            modelClient = failModel, toolProviders = emptyList(), toolPolicyEvaluator = denyAll,
            toolAccess = ToolAccess.None, maxRounds = 1, maxToolCallsPerTurn = 0, requestId = requestId,
        )
    }

    internal suspend fun notifySessionAttached(sessionId: SessionId) {
        val treeId = config.store.getSummary(sessionId)?.treeId ?: return
        for (hook in pluginKernel.snapshot().sessionAttachHooks) hook.onSessionAttached(treeId, sessionId)
    }

    internal suspend fun readAllJournalEntries(sessionId: SessionId): List<JournalEntry> {
        val out = mutableListOf<JournalEntry>()
        var after = 0L
        while (true) {
            val page = try {
                runtime.executionJournal.read(sessionId, afterSeq = after, limit = 500)
            } catch (e: NoSuchElementException) {
                throw RpcErrorMapper.rejected(RpcErrorMapper.CODE_SESSION_NOT_FOUND, e.message ?: "Session '${sessionId.value}' not found.")
            }
            out += page.entries
            if (!page.hasMore || page.nextAfterSeq <= after) break
            after = page.nextAfterSeq
        }
        return out
    }

    internal suspend fun findFreshTerminalSeq(sessionId: SessionId, turnId: TurnId, afterSeq: Long): TerminalProbe {
        val lookup = try {
            runtime.turnOutcomes.inspectTurn(sessionId, turnId)
        } catch (_: NoSuchElementException) {
            val head = runCatching { config.store.getSummary(sessionId, includeDeleted = true)?.headSeq }.getOrNull() ?: afterSeq
            return TerminalProbe.Absent(head)
        } catch (_: Throwable) {
            return TerminalProbe.Uncertain
        }
        val headSeq = try {
            config.store.getSummary(sessionId, includeDeleted = true)?.headSeq ?: afterSeq
        } catch (_: Throwable) {
            return TerminalProbe.Uncertain
        }
        val finished = lookup as? TurnLookup.Finished ?: return TerminalProbe.Absent(headSeq)
        return if (finished.outcome.terminalSeq > afterSeq) {
            TerminalProbe.FreshTerminal(finished.outcome.terminalSeq)
        } else {
            TerminalProbe.Absent(maxOf(headSeq, finished.outcome.terminalSeq))
        }
    }

    private fun watchTurnCompletion(sessionId: SessionId, handle: TurnHandle) {
        serverScope.launch {
            try { handle.await() } finally {
                withContext(NonCancellable) {
                    connMutex.withLock {
                        activeHandles[sessionId]?.let { q ->
                            q.removeAll { it === handle }
                            if (q.isEmpty()) activeHandles.remove(sessionId)
                        }
                        turnConstraints.remove(sessionId to handle.id)
                    }
                }
            }
        }
    }

    internal suspend fun deleteSessionSerialized(sessionId: SessionId): Boolean {
        val lock = connMutex.withLock { sessionLifecycleMutexes.getOrPut(sessionId) { Mutex() } }
        return lock.withLock {
            val active = connMutex.withLock { activeHandles[sessionId]?.toList().orEmpty() }
            active.forEach { runCatching { it.interrupt() } }
            active.forEach { runCatching { it.await() } }
            interactionRouter.cancelSession(sessionId, "Session deleted")
            streamPump.cancelSessionApprovals(sessionId, "Session deleted")
            connMutex.withLock {
                turnConstraints.keys.filter { it.first == sessionId }.forEach(turnConstraints::remove)
                inheritedChildConstraints.remove(sessionId)
            }
            runtime.deleteSession(sessionId)
        }
    }

    internal suspend fun allLifecycleHooks(): List<HostTurnLifecycleHook> =
        config.turnLifecycleHooks + pluginKernel.snapshot().turnLifecycleHooks

    internal fun effectiveProfilePolicy(): ProfilePermissionPolicy {
        val snap = configStore.snapshot.value
        val base = config.profilePolicy
        return ProfilePermissionPolicy(
            maxApprovalPolicy = PermissionIntersector.stricterApproval(base.maxApprovalPolicy, TurnEnvironmentFactory.toApprovalPolicy(snap.approvalMode)),
            shellEnabled = base.shellEnabled && snap.shellEnabled && !snap.planMode,
            fileEditEnabled = base.fileEditEnabled && snap.fileEditEnabled && !snap.planMode,
            sandboxMode = PermissionIntersector.stricterSandbox(base.sandboxMode, TurnEnvironmentFactory.toSandboxMode(snap.sandboxMode)),
            workspaceRoot = base.workspaceRoot, trustedPluginPublishers = base.trustedPluginPublishers, allowUnsignedPackages = base.allowUnsignedPackages,
        )
    }

    internal fun enforcedSandboxMode(): SandboxMode = config.enforcedSandboxMode ?: effectiveProfilePolicy().sandboxMode

    internal fun redactText(raw: String): String =
        if (raw.isEmpty()) raw else runtime.redactText(raw)

    internal suspend fun redactHostText(raw: String): String {
        if (raw.isEmpty()) return raw
        var out = runtime.redactText(raw)
        for (secret in collectConfigSecrets()) if (secret.length >= 4 && secret in out) out = out.replace(secret, "[redacted]")
        val registered = connMutex.withLock { extraSecrets.values.toList() }
        for ((shortAllowed, supplier) in registered) {
            val minLen = if (shortAllowed) 3 else 4
            for (secret in runCatching { supplier() }.getOrDefault(emptyList())) {
                if (secret.length >= minLen && secret in out) out = out.replace(secret, "[redacted]")
            }
        }
        return out
    }

    internal suspend fun redactItemDto(item: SessionItemDto): SessionItemDto = item.copy(
        text = item.text?.let { redactHostText(it) },
        argumentsJson = item.argumentsJson?.let { redactHostText(it) },
        output = item.output?.let { redactHostText(it) },
        metadata = if (item.metadata.isEmpty()) item.metadata else item.metadata.mapValues { (_, v) -> redactHostText(v) },
    )

    internal suspend fun redactMetadataText(raw: String?): String? = raw?.let { redactHostText(it) }
    internal fun collectConfigSecrets(): Set<String> = modelResolver.collectConfiguredSecrets(configStore.snapshot.value)
    internal fun nextMetadataOperationId(sessionId: String): OperationId = OperationId("meta:$sessionId:${randomHex32()}")

    internal suspend fun resolveDurableSessionPolicy(session: AgentSession): Pair<SessionPermissionPolicy, ModelRef?> {
        val summary = session.snapshot().summary
        return SessionPermissionPolicy(approvalPolicy = summary.approvalPolicy, workspaceId = summary.workspaceId) to summary.model
    }

    internal suspend fun callerPolicySnapshot(sessionId: SessionId, turnId: TurnId? = null): CallerPolicySnapshot {
        val (sessionPolicy, sessionModel) = resolveDurableSessionPolicy(runtime.openSession(sessionId))
        val active = connMutex.withLock {
            if (turnId != null) {
                turnConstraints[sessionId to turnId] ?: inheritedChildConstraints[sessionId]
            } else {
                activeHandles[sessionId]?.firstOrNull()?.id?.let { turnConstraints[sessionId to it] }
                    ?: inheritedChildConstraints[sessionId]
            }
        }
        return CallerPolicySnapshot(active?.ceiling, sessionPolicy, active?.turnPolicy, active?.deadlineEpochMillis, sessionModel)
    }

    internal suspend fun requireConnectionEndpointUnchanged(
        connectionId: String,
        method: String,
        requireKnownConnection: Boolean = false,
    ) {
        val conn = connMutex.withLock { connections[connectionId] }
        if (conn == null) {
            if (requireKnownConnection) throw RpcErrorMapper.rejected("UNKNOWN_CONNECTION", "Unknown or closed connection '$connectionId'.")
            return
        }
        if (requireKnownConnection) conn.requireInitialized(method)
        conn.requireEndpointUnchanged(currentConfig().canonicalEndpoint, method)
    }

    internal suspend fun subscribersFor(targets: Set<SessionId>): List<ServerConnectionSession> =
        connMutex.withLock { connections.values.toList() }.filter { conn ->
            conn.isInitialized() && targets.any { conn.isSubscribed(it) }
        }

    private fun turnConstraintLifecycleHook(
        ceiling: ConnectionCeiling,
        turnPolicy: TurnPermissionPolicy,
        deadlineEpochMillis: Long?,
    ): HostTurnLifecycleHook = object : HostTurnLifecycleHook {
        override suspend fun beforeTurn(sessionId: SessionId, turnId: TurnId, interactive: Boolean) {
            val c = TurnConstraintRecord(ceiling, turnPolicy, deadlineEpochMillis)
            connMutex.withLock { turnConstraints.getOrPut(sessionId to turnId) { c } }
        }
    }

    private data class ResolvedChildTurnBounds(
        val ceiling: ConnectionCeiling,
        val turnPolicy: TurnPermissionPolicy,
        val deadlineEpochMillis: Long?,
        val toolAccess: ToolAccess? = null,
    )

    private suspend fun intersectDirectChildTurnBounds(
        sessionId: SessionId,
        ceiling: ConnectionCeiling,
        turnPolicy: TurnPermissionPolicy,
        deadlineMillis: Long?,
    ): ResolvedChildTurnBounds {
        val requestedDeadline = deadlineMillis?.let { config.nowMillis() + it }
        val node = try {
            runtime.sessionTree.inspect(sessionId)
        } catch (_: NoSuchElementException) {
            return ResolvedChildTurnBounds(ceiling, turnPolicy, requestedDeadline)
        } catch (err: Throwable) {
            throw RpcErrorMapper.rejected(CODE_CHILD_AUTH_INVALID, "Failed to inspect session '${sessionId.value}': ${err.message ?: err::class.simpleName}")
        }
        if (node.parentId == null) return ResolvedChildTurnBounds(ceiling, turnPolicy, requestedDeadline)
        val contributed = pluginKernel.snapshot().childTurnBoundsResolvers
            .mapNotNull { it.resolveDirectChildBounds(node.treeId, sessionId) }
            .filter { it.hasConcreteBounds() }
        val inherited = connMutex.withLock { inheritedChildConstraints[sessionId] }
        if (contributed.isEmpty() && inherited == null) {
            throw RpcErrorMapper.rejected(CODE_CHILD_AUTH_INVALID, "Child session '${sessionId.value}' lacks persisted authorization.")
        }
        var effCeiling = intersectCeilings(ceiling, inherited?.ceiling) ?: ceiling
        var effTurn = mergeTurnPolicies(turnPolicy, inherited?.turnPolicy)
        var effDeadline = minOfNotNull(requestedDeadline, inherited?.deadlineEpochMillis)
        var access: ToolAccess = ToolAccess.All
        for (b in contributed) {
            effCeiling = intersectCeilings(effCeiling, b.ceiling) ?: effCeiling
            effTurn = mergeTurnPolicies(effTurn, b.turnPolicy)
            effDeadline = minOfNotNull(effDeadline, b.deadlineEpochMillis)
            b.toolAccess?.let { access = access.intersect(it) }
        }
        return ResolvedChildTurnBounds(effCeiling, effTurn, effDeadline, access.takeUnless { it == ToolAccess.All })
    }

    private fun mergeTurnPolicies(base: TurnPermissionPolicy, extra: TurnPermissionPolicy?): TurnPermissionPolicy {
        if (extra == null) return base
        return base.copy(
            approvalPolicy = intersectOptionalApproval(base.approvalPolicy, extra.approvalPolicy),
            shellEnabled = intersectOptionalBool(base.shellEnabled, extra.shellEnabled),
            fileEditEnabled = intersectOptionalBool(base.fileEditEnabled, extra.fileEditEnabled),
            allowedDomains = PermissionIntersector.intersectDomains(base.allowedDomains, extra.allowedDomains),
            allowedTools = PermissionIntersector.intersectToolAllowLists(base.allowedTools, extra.allowedTools),
            deniedTools = PermissionIntersector.unionToolDenyLists(base.deniedTools, extra.deniedTools),
            allowedProviderIds = PermissionIntersector.intersectProviderAllowLists(base.allowedProviderIds, extra.allowedProviderIds),
            deniedProviderIds = PermissionIntersector.unionToolDenyLists(base.deniedProviderIds, extra.deniedProviderIds),
        )
    }

    private fun intersectCeilings(a: ConnectionCeiling?, b: ConnectionCeiling?): ConnectionCeiling? = when {
        a == null -> b
        b == null -> a
        else -> ConnectionCeiling(
            interactive = a.interactive && b.interactive,
            maxApprovalPolicy = PermissionIntersector.stricterApproval(a.maxApprovalPolicy, b.maxApprovalPolicy),
            shellEnabled = a.shellEnabled && b.shellEnabled,
            fileEditEnabled = a.fileEditEnabled && b.fileEditEnabled,
            sandboxMode = PermissionIntersector.stricterSandbox(a.sandboxMode, b.sandboxMode),
            pinnedCanonicalEndpoint = a.pinnedCanonicalEndpoint ?: b.pinnedCanonicalEndpoint,
            allowedDomains = PermissionIntersector.intersectDomains(a.allowedDomains, b.allowedDomains),
        )
    }

    private fun minOfNotNull(a: Long?, b: Long?): Long? = when {
        a == null -> b; b == null -> a; else -> minOf(a, b)
    }

    private suspend fun resolveInteractiveQuestionTargetsLocked(
        sessionId: SessionId,
    ): Triple<List<ServerConnectionSession>, SessionId, Boolean>? {
        val conns = connections.values.toList()
        val direct = conns.filter { it.isInteractiveSubscriber(sessionId) }
        if (direct.isNotEmpty()) return Triple(direct, sessionId, false)
        for (ancestor in resolveApprovalProxyTargets(sessionId)) {
            val matches = conns.filter { it.isInteractiveSubscriber(ancestor) }
            if (matches.isNotEmpty()) return Triple(matches, ancestor, true)
        }
        return null
    }

    internal suspend fun resolveApprovalProxyTargets(sessionId: SessionId): List<SessionId> {
        val rec = config.store.getSummary(sessionId, includeDeleted = true) ?: return emptyList()
        if (rec.parentSessionId == null && rec.treeId.value == sessionId.value) return emptyList()
        val targets = LinkedHashSet<SessionId>()
        var cursor = rec.parentSessionId
        var hops = 0
        while (cursor != null && hops < 8) {
            if (cursor != sessionId) targets += cursor
            val parentRec = config.store.getSummary(cursor, includeDeleted = true) ?: break
            cursor = parentRec.parentSessionId
            hops++
        }
        val rootId = SessionId(rec.treeId.value)
        if (rootId != sessionId) targets += rootId
        return targets.toList()
    }

    internal suspend fun hasInteractiveSubscriberForSessionOrTree(sessionId: SessionId): Boolean {
        val conns = connMutex.withLock { connections.values.toList() }
        if (conns.any { it.isInteractiveSubscriber(sessionId) }) return true
        return resolveApprovalProxyTargets(sessionId).any { ancestor -> conns.any { it.isInteractiveSubscriber(ancestor) } }
    }

    private fun intersectOptionalBool(a: Boolean?, b: Boolean?): Boolean? = when {
        a == null -> b; b == null -> a; else -> a && b
    }

    private fun intersectOptionalApproval(a: ApprovalPolicy?, b: ApprovalPolicy?): ApprovalPolicy? = when {
        a == null -> b; b == null -> a; else -> PermissionIntersector.stricterApproval(a, b)
    }

    internal suspend fun pluginFeatures(): Set<String> = pluginKernel.snapshot().featureFlags
    internal suspend fun connectionMetrics(connectionId: String): ConnectionStreamMetrics? = connMutex.withLock { connections[connectionId]?.metrics() }
    internal suspend fun connectionFocusedSession(connectionId: String): SessionId? = connMutex.withLock { connections[connectionId]?.focusedSession() }

    internal suspend fun broadcastListChanged(reason: String, sessionId: String?) {
        val notice = SessionListChangedNotification(reason, sessionId)
        for (conn in connMutex.withLock { connections.values.toList() }) if (conn.isInitialized()) conn.deliverDurable(ServerNotifications.SESSION_LIST_CHANGED, notice)
    }

    internal suspend fun broadcastConfigChanged(snapshot: ConfigSnapshotDto) {
        val notice = ConfigChangedNotification(snapshot)
        for (conn in connMutex.withLock { connections.values.toList() }) if (conn.isInitialized()) conn.deliverDurable(ServerNotifications.CONFIG_CHANGED, notice)
    }

    internal suspend fun fetchModels(providerOverride: String?, baseUrlOverride: String?): Pair<CanonicalEndpoint, List<String>> {
        val fetcherFn = config.remoteModelListFetcher ?: throw RpcErrorMapper.rejected(RpcErrorMapper.CODE_CONFLICT, "No model list fetcher configured.")
        return modelResolver.fetchModels(configStore.snapshot.value, RemoteModelListFetcher { ep, k, h -> fetcherFn(ep.canonicalUrl, k, h) }, providerOverride, baseUrlOverride)
    }

    internal suspend fun exportMetricsJson(treeId: TreeId, sessionId: SessionId): String =
        config.metricsExporter?.invoke(config.store, treeId, sessionId)
            ?: MetricsExportV1.exportSessionJson(config.store, treeId, sessionId)

    private suspend fun detach(connectionId: String) {
        val conn = connMutex.withLock { peers.remove(connectionId); connections.remove(connectionId) }
        streamPump.removeConnection(connectionId)
        streamPump.onConnectionDisconnected(connectionId)
        interactionRouter.onConnectionDisconnected(connectionId)
        conn?.close()
    }

    private fun createConfigStore(): ProfileConfigStore {
        val p = config.profilePolicy
        val ceilingApprovalMode = fromApprovalPolicy(p.maxApprovalPolicy)
        val initialApprovalMode = config.initialApprovalMode ?: ceilingApprovalMode
        val sandboxMode = fromSandboxMode(p.sandboxMode)
        val specs = config.officialEndpoints.map { OfficialEndpointSpec(it.providerId, it.baseUrl, it.wire) }
        val initialOfficial = OfficialEndpointRegistry(specs).isOfficial(config.initialProviderId, config.initialBaseUrl, config.initialWire) ||
            config.initialProviderId.lowercase() in config.officialProviderIds
        val unit = EndpointCredentialUnit(
            config.initialProviderId, config.initialBaseUrl, config.initialWire, config.initialModel,
            config.initialApiKey, config.initialHeaders, initialOfficial,
        )
        val initial = ServerConfigSnapshot(
            1L, unit, approvalMode = initialApprovalMode, sandboxMode = sandboxMode,
            shellEnabled = p.shellEnabled, fileEditEnabled = p.fileEditEnabled,
            reasoningEffort = ProfileConfigStore.normalizeReasoningEffort(config.defaultReasoningEffort),
            planMode = config.initialPlanMode,
        )
        val port: ConfigFilePort = if (config.configFileReader != null && config.configFileWriter != null) {
            object : ConfigFilePort {
                override suspend fun readBytes(): ByteArray? = config.configFileReader.invoke()
                override suspend fun writeAtomicBytes(bytes: ByteArray) = config.configFileWriter.invoke(bytes)
            }
        } else InMemoryConfigFilePort()
        return ProfileConfigStore(
            initial, port, ProfileSecurityCeiling(ceilingApprovalMode, sandboxMode, p.shellEnabled, p.fileEditEnabled),
            config.officialProviderIds, specs, { snap -> config.configPublishValidator?.invoke(snap.toProtocolDto()) },
        )
    }

    private fun fromApprovalPolicy(policy: ApprovalPolicy): ApprovalMode = when (policy) {
        ApprovalPolicy.DENY_ALL -> ApprovalMode.DENY_ALL; ApprovalPolicy.APPROVE_ALL -> ApprovalMode.APPROVE_ALL; else -> ApprovalMode.ASK
    }

    private fun fromSandboxMode(mode: SandboxMode): ProtocolSandboxMode = when (mode) {
        SandboxMode.STRICT -> ProtocolSandboxMode.STRICT; SandboxMode.AUTO -> ProtocolSandboxMode.AUTO; SandboxMode.OFF -> ProtocolSandboxMode.OFF
    }

    private fun randomHex32(): String =
        Random.nextLong().toULong().toString(16).padStart(16, '0') +
            Random.nextLong().toULong().toString(16).padStart(16, '0')

    companion object {
        internal const val CODE_CHILD_AUTH_INVALID: String = "SWARM_AUTH_INVALID"
    }
}
