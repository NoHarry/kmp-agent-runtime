@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.appserver.plugin

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.appserver.AppServerPluginApi
import cc.noharry.agent.appserver.core.ConnectionCeiling
import cc.noharry.agent.appserver.core.ProfilePermissionPolicy
import cc.noharry.agent.appserver.core.SessionPermissionPolicy
import cc.noharry.agent.appserver.core.TurnPermissionPolicy
import cc.noharry.agent.appserver.protocol.ExperimentalAppServerApi
import cc.noharry.agent.appserver.protocol.jsonrpc.NotificationMethod
import cc.noharry.agent.appserver.rpc.ExtensionRoute
import cc.noharry.agent.session.CompactionStrategy
import cc.noharry.agent.session.CompletionHook
import cc.noharry.agent.session.ContextContributor
import cc.noharry.agent.session.ExtensionContribution
import cc.noharry.agent.session.SessionEvent
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ToolAccess
import cc.noharry.agent.spi.ToolExecutionTrustLevel
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelRef
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.PendingEvent
import cc.noharry.agent.store.StoredEvent
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emptyFlow

/** Host-issued capability tokens governing what privileged surfaces an [AppServerPlugin] may access. */
@ExperimentalAppServerApi
enum class PluginCapability {
    EXTENSION_STORAGE,
    SESSION_TREE,
    TURN_EXECUTION,
    SUPERVISOR,
    NOTIFICATIONS,
    AUTO_APPROVE_TOOLS,
    HOST_WORK,
    CONVERSATION_HOOKS,
    /** Claim, consume, complete, or cancel existing work within granted extension namespaces. */
    WORK_TRANSITIONS,
}

/** Authoritative trust & capability grant issued by the host's [PluginTrustVerifier] (never self-asserted). */
@ExperimentalAppServerApi
data class PluginGrant(
    val trustedFirstParty: Boolean = false,
    val grantedCapabilities: Set<PluginCapability> = emptySet(),
    val allowedExtensionNamespaces: Set<String> = emptySet(),
) {
    /** Returns a defensively copied immutable grant snapshot safe from caller-side set mutation. */
    fun immutableCopy(): PluginGrant = PluginGrant(
        trustedFirstParty = trustedFirstParty,
        grantedCapabilities = grantedCapabilities.toSet(),
        allowedExtensionNamespaces = allowedExtensionNamespaces.map { it.trim() }.filter { it.isNotEmpty() }.toSet(),
    )

    companion object {
        /** Convenience grant for host-compiled tool/context plugins needing first-party tool trust. */
        fun hostToolPlugin(capabilities: Set<PluginCapability> = emptySet()): PluginGrant =
            PluginGrant(trustedFirstParty = true, grantedCapabilities = capabilities.toSet())
    }
}

/** Host-owned verifier deciding whether an [AppServerPlugin] may install and which capabilities it receives. */
@ExperimentalAppServerApi
fun interface PluginTrustVerifier {
    fun verify(plugin: AppServerPlugin, policy: ProfilePermissionPolicy): PluginGrant?
}

/**
 * Host-level turn & session deletion lifecycle hook (used by workspace checkpoint managers such as Bothy's
 * Wave 1 `WorkspaceCheckpointManager` to preserve turn boundaries and session-first delete guarantees).
 */
@ExperimentalAppServerApi
@AppServerPluginApi
interface HostTurnLifecycleHook {
    suspend fun beforeTurn(sessionId: SessionId, turnId: TurnId, interactive: Boolean) {}
    suspend fun afterTurn(sessionId: SessionId, turnId: TurnId, status: TurnStatus) {}
    suspend fun beforeSessionDelete(sessionId: SessionId) {}
}

/** Generic hook invoked when a client subscribes/attaches to a session tree. */
@ExperimentalAppServerApi
@AppServerPluginApi
fun interface HostSessionAttachHook {
    suspend fun onSessionAttached(treeId: TreeId, sessionId: SessionId)
}

/** Generic hook invoked on host background suspension (`prepareForBackground`) and resume (`resumeFromBackground`). */
@ExperimentalAppServerApi
@AppServerPluginApi
interface HostBackgroundLifecycleHook {
    suspend fun prepareForBackground() {}
    suspend fun resumeFromBackground() {}
}

/** Generic crash/restart recovery handler invoked per tree by `AppServer.recoverTree`. */
@ExperimentalAppServerApi
@AppServerPluginApi
fun interface HostRecoveryHandler {
    suspend fun recoverTree(treeId: TreeId)
}

/** Monotonic permission & deadline bounds contributed by a plugin for direct RPC turns on a child session. */
@ExperimentalAppServerApi
@AppServerPluginApi
data class DirectChildTurnBounds(
    val ceiling: ConnectionCeiling? = null,
    val turnPolicy: TurnPermissionPolicy? = null,
    val deadlineEpochMillis: Long? = null,
    val toolAccess: ToolAccess? = null,
) {
    fun hasConcreteBounds(): Boolean =
        ceiling != null || turnPolicy != null || deadlineEpochMillis != null || toolAccess != null
}

/** Generic resolver contributing persisted monotonic bounds for direct RPC turns on non-root sessions. */
@ExperimentalAppServerApi
@AppServerPluginApi
fun interface HostChildTurnBoundsResolver {
    suspend fun resolveDirectChildBounds(treeId: TreeId, sessionId: SessionId): DirectChildTurnBounds?
}

/** Generic durable host-delivery work handler registered by plugins for background delivery passes. */
@ExperimentalAppServerApi
@AppServerPluginApi
fun interface HostWorkHandler {
    suspend fun handleDelivery(
        deliveryId: DeliveryId,
        targetTreeId: TreeId,
        targetSessionId: SessionId,
        kind: String,
        payloadJson: String,
        nowMillis: Long,
    ): List<PendingEvent>?
}

/** Generic Channel A durable session-event observer/projector registered by plugins. */
@ExperimentalAppServerApi
@AppServerPluginApi
fun interface HostNotificationProjector {
    suspend fun onSessionEvent(event: SessionEvent)
}

/** Read-only snapshot of an active caller session's effective policy bounds. */
@ExperimentalAppServerApi
@AppServerPluginApi
data class CallerPolicySnapshot(
    val ceiling: ConnectionCeiling? = null,
    val sessionPolicy: SessionPermissionPolicy = SessionPermissionPolicy(),
    val turnPolicy: TurnPermissionPolicy? = null,
    val deadlineEpochMillis: Long? = null,
    val sessionModel: ModelRef? = null,
)

/** Structured request to build a permission-intersected [TurnExecutionBinding] through `TurnEnvironmentFactory`. */
@ExperimentalAppServerApi
@AppServerPluginApi
data class PluginTurnBindingRequest(
    val connectionCeiling: ConnectionCeiling,
    val sessionPolicy: SessionPermissionPolicy = SessionPermissionPolicy(),
    val turnPolicy: TurnPermissionPolicy = TurnPermissionPolicy(),
    val maxRounds: Int? = null,
    val deadlineMillis: Long? = null,
    val deadlineEpochMillis: Long? = null,
    val requestId: String? = null,
    val maxToolCallsPerTurn: Int? = null,
    val reasoningEffort: String? = null,
    val sessionModel: ModelRef? = null,
    val hostLifecycleHooks: List<HostTurnLifecycleHook> = emptyList(),
    val extraToolProviders: List<ToolProvider> = emptyList(),
    val extraContextContributors: List<ContextContributor> = emptyList(),
    val extraToolAccess: ToolAccess? = null,
    val targetSessionId: SessionId? = null,
    val recordChildSessionId: SessionId? = null,
    val recordChildTurnId: TurnId? = null,
    val deniedFailure: Pair<String, String>? = null,
)

/**
 * Capability host provided to an [AppServerPlugin] during registration so it can compose cleanly onto
 * Ring-1 SPIs, host lifecycle hooks, and [cc.noharry.agent.appserver.rpc.ExtensionRpcRouter].
 */
@ExperimentalAppServerApi
@AppServerPluginApi
interface PluginRegistrar {
    fun addToolProvider(provider: ToolProvider)
    fun addToolProvider(provider: ToolProvider, autoApproveToolNames: Set<String>) { addToolProvider(provider) }
    fun addCompletionHook(hook: CompletionHook)
    fun addCompletionHookFactory(factory: () -> CompletionHook)
    fun addContextContributor(contributor: ContextContributor)
    fun setCompactionStrategy(strategy: CompactionStrategy)
    fun addExtensionRoute(route: ExtensionRoute)
    fun addTurnLifecycleHook(hook: HostTurnLifecycleHook)
    fun addSessionAttachHook(hook: HostSessionAttachHook) {}
    fun addBackgroundLifecycleHook(hook: HostBackgroundLifecycleHook) {}
    fun addRecoveryHandler(handler: HostRecoveryHandler) {}
    fun addChildTurnBoundsResolver(resolver: HostChildTurnBoundsResolver) {}
    fun addWorkHandler(handler: HostWorkHandler) {}
    fun addNotificationProjector(projector: HostNotificationProjector) {}
    fun addFeatureFlag(feature: String)
}

/**
 * Scoped, capability-checked runtime bridge passed to an [AppServerPlugin].
 * Never exposes `DefaultAgentRuntime` or raw `SessionStore` directly; every turn execution and binding
 * routes through the host's unified permission, budget, and approval pipeline.
 */
@ExperimentalAppServerApi
@AppServerPluginApi
interface PluginRuntimeBridge {
    val grantedCapabilities: Set<PluginCapability> get() = emptySet()

    suspend fun contributeExtension(sessionId: SessionId, contribution: ExtensionContribution): CommitResult
    suspend fun contributeExtension(
        sessionId: SessionId,
        contribution: ExtensionContribution,
        expectedHeadSeq: Long?,
    ): CommitResult = contributeExtension(sessionId, contribution)

    /** Capability-gated Ring-1 [AgentRuntime] facade (blocks host shutdown/delete/secret mutation). */
    val scopedRuntime: AgentRuntime? get() = null
    val serverScope: CoroutineScope? get() = null
    val clock: () -> Long get() = { 0L }
    val maxChildDepth: Int get() = 1
    val maxConcurrentChildren: Int get() = 6
    val defaultMaxToolCallsPerTurn: Int? get() = null

    fun effectiveProfilePolicy(): ProfilePermissionPolicy = ProfilePermissionPolicy()
    fun baseProfilePolicy(): ProfilePermissionPolicy = ProfilePermissionPolicy()
    suspend fun redactHostText(raw: String): String = raw
    suspend fun callerPolicyContext(sessionId: SessionId, turnId: TurnId? = null): CallerPolicySnapshot = CallerPolicySnapshot()
    suspend fun hasInteractiveSubscriber(sessionId: SessionId): Boolean = false

    suspend fun captureTurnBinding(request: PluginTurnBindingRequest): TurnExecutionBinding? = null

    suspend fun startScopedTurn(
        connectionId: String,
        sessionId: SessionId,
        input: TurnInput,
        ceiling: ConnectionCeiling,
        turnPolicy: TurnPermissionPolicy,
        maxRounds: Int? = null,
        deadlineMillis: Long? = null,
        requestId: String? = null,
        maxToolCallsPerTurn: Int? = null,
        reasoningEffort: String? = null,
        deadlineEpochMillis: Long? = null,
    ): Pair<TurnId, Long>? = null

    suspend fun requireEndpointUnchanged(connectionId: String, method: String) {}
    /**
     * True once all matching connections have sent the notice. For a serialized stream, reuse
     * [retryKey] across updates to skip already confirmed subscribers on a partial-send retry.
     * A new payload supersedes the preceding receipt for that key.
     */
    suspend fun <P> deliverNotification(
        targetSessions: Set<SessionId>, method: NotificationMethod<P>, params: P, retryKey: String? = null,
    ): Boolean = true
    fun observeStream(treeId: TreeId, streamId: StreamId, afterSeq: Long = 0L): Flow<StoredEvent> = emptyFlow()

    /** Host-mediated read-only access to a legacy pre-1.1.0 unprefixed stream matching an allowed namespace for one-time migration. */
    suspend fun readLegacyExtensionStream(treeId: TreeId, namespace: String, afterSeq: Long = 0L): List<StoredEvent> = emptyList()

    suspend fun askQuestion(
        sessionId: SessionId,
        turnId: TurnId,
        text: String,
        choices: List<String> = emptyList(),
        timeoutMillis: Long? = null,
    ): String? = null
}

/** Pure-KMP plugin contract composable across Desktop, Android, and iOS shells. */
@ExperimentalAppServerApi
interface AppServerPlugin {
    val pluginId: String
    val trustedPublisher: String? get() = null
    /** Defaults to `false` (fail-closed); trust and capabilities are issued by the host's [PluginTrustVerifier]. */
    val isSigned: Boolean get() = false
    val requestedCapabilities: Set<PluginCapability> get() = emptySet()

    suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge)
    suspend fun onShutdown() {}

    companion object {
        const val FIRST_PARTY_PUBLISHER: String = "cc.noharry.agent"
    }
}

internal data class ScopedWorkHandler(
    val pluginId: String,
    val allowedNamespaces: Set<String>,
    val handler: HostWorkHandler,
)

/** Immutable snapshot of all composed plugin capabilities captured per `TurnEnvironment`. */
internal data class ComposedPluginCapabilities(
    val toolProviders: List<ToolProvider> = emptyList(),
    val providerTrustLevels: Map<String, ToolExecutionTrustLevel> = emptyMap(),
    val trustedAutoApproveTools: Map<String, Set<String>> = emptyMap(),
    val observedDescriptors: Map<String, () -> Set<String>> = emptyMap(),
    val completionHooks: List<CompletionHook> = emptyList(),
    val completionHookFactories: List<() -> CompletionHook> = emptyList(),
    val contextContributors: List<ContextContributor> = emptyList(),
    val compactionStrategy: CompactionStrategy? = null,
    val turnLifecycleHooks: List<HostTurnLifecycleHook> = emptyList(),
    val sessionAttachHooks: List<HostSessionAttachHook> = emptyList(),
    val backgroundLifecycleHooks: List<HostBackgroundLifecycleHook> = emptyList(),
    val recoveryHandlers: List<HostRecoveryHandler> = emptyList(),
    val childTurnBoundsResolvers: List<HostChildTurnBoundsResolver> = emptyList(),
    val workHandlers: List<ScopedWorkHandler> = emptyList(),
    val notificationProjectors: List<HostNotificationProjector> = emptyList(),
    val featureFlags: Set<String> = emptySet(),
    val extensionRoutes: List<ExtensionRoute> = emptyList(),
)
