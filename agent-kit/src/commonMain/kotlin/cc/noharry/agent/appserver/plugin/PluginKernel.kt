@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    cc.noharry.agent.appserver.AppServerPluginApi::class,
    kotlin.concurrent.atomics.ExperimentalAtomicApi::class,
)

package cc.noharry.agent.appserver.plugin

import cc.noharry.agent.appserver.core.ProfilePermissionPolicy
import cc.noharry.agent.appserver.resolveBuiltInPluginGrant
import cc.noharry.agent.appserver.rpc.ExtensionRoute
import cc.noharry.agent.appserver.rpc.ExtensionRpcRouter
import cc.noharry.agent.session.CompactionStrategy
import cc.noharry.agent.session.CompletionHook
import cc.noharry.agent.session.ContextContributor
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolCatalogCacheIdentity
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolExecutionTrustLevel
import cc.noharry.agent.spi.ToolInitializeContext
import cc.noharry.agent.spi.ToolInitializeResult
import cc.noharry.agent.spi.ToolPromptDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.ToolResourceDescriptor
import kotlin.concurrent.atomics.AtomicLong
import kotlin.concurrent.atomics.AtomicReference
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/** Lifecycle handle for one installed plugin's bridge and dedicated coroutine scope. */
internal interface PluginBridgeHandle {
    val bridge: PluginRuntimeBridge
    fun revoke()
}

/**
 * Pure-KMP plugin kernel enforcing host-issued [PluginGrant]s, exact built-in class identity,
 * stable auto-approve descriptor observation, atomic route/provider registration, and orderly
 * drain-before-revoke teardown.
 */
internal class PluginKernel(
    private val extensionRouter: ExtensionRpcRouter,
    private val staticProviderIds: Set<String> = emptySet(),
    private val bridgeFactory: (pluginId: String, installGeneration: Long, grant: PluginGrant) -> PluginBridgeHandle,
) {
    constructor(extensionRouter: ExtensionRpcRouter, runtimeBridge: PluginRuntimeBridge) :
        this(
            extensionRouter = extensionRouter,
            staticProviderIds = emptySet(),
            bridgeFactory = { _, _, _ ->
                object : PluginBridgeHandle {
                    override val bridge: PluginRuntimeBridge = runtimeBridge
                    override fun revoke() = Unit
                }
            },
        )

    private data class InstalledPlugin(
        val pluginId: String,
        val plugin: AppServerPlugin,
        val ownerToken: String,
        val handle: PluginBridgeHandle,
        val capabilities: ComposedPluginCapabilities,
    )

    private val lifecycleMutex = Mutex()
    private val stateMutex = Mutex()
    private val installSeq = AtomicLong(0L)
    private val installed = LinkedHashMap<String, InstalledPlugin>()
    private var composed = ComposedPluginCapabilities()

    suspend fun install(
        plugin: AppServerPlugin,
        policy: ProfilePermissionPolicy,
        trustVerifier: PluginTrustVerifier? = null,
        explicitGrant: PluginGrant? = null,
        startupBoundGrant: PluginGrant? = null,
    ): Boolean = lifecycleMutex.withLock {
        val pluginId = plugin.pluginId.trim()
        require(pluginId.isNotEmpty()) { "pluginId must not be blank." }
        if (stateMutex.withLock { pluginId in installed }) {
            throw IllegalArgumentException("Plugin '$pluginId' is already installed; uninstall before reinstalling.")
        }
        val rawGrant = resolveGrant(plugin, policy, trustVerifier, explicitGrant, startupBoundGrant) ?: return@withLock false
        val grant = rawGrant.immutableCopy()
        val gen = installSeq.fetchAndAdd(1L) + 1L
        val ownerToken = "$pluginId#$gen"
        val handle = bridgeFactory(pluginId, gen, grant)
        val registrar = MutableRegistrar(pluginId, grant)
        try {
            plugin.register(registrar, handle.bridge)
            val caps = registrar.build()
            validateProviderOwnership(pluginId, caps.toolProviders)
            extensionRouter.registerBatch(caps.extensionRoutes, ownerToken)
            stateMutex.withLock {
                installed[pluginId] = InstalledPlugin(pluginId, plugin, ownerToken, handle, caps)
                composed = recomputeLocked()
            }
            true
        } catch (err: Throwable) {
            runCatching { extensionRouter.unregisterOwnerToken(ownerToken) }
            runCatching { plugin.onShutdown() }
            handle.revoke()
            throw err
        }
    }

    suspend fun uninstall(pluginId: String): Boolean = lifecycleMutex.withLock {
        val entry = stateMutex.withLock {
            val removed = installed.remove(pluginId) ?: return@withLock null
            composed = recomputeLocked()
            removed
        } ?: return@withLock false
        // Fence new RPCs first, drain live child handles in onShutdown(), then revoke scope & handles.
        extensionRouter.unregisterOwnerToken(entry.ownerToken)
        try {
            runCatching { entry.plugin.onShutdown() }
        } finally {
            entry.handle.revoke()
        }
        true
    }

    suspend fun snapshot(): ComposedPluginCapabilities = stateMutex.withLock { composed }
    suspend fun loadedPluginIds(): Set<String> = stateMutex.withLock { installed.keys.toSet() }

    suspend fun shutdown() = lifecycleMutex.withLock {
        val entries = stateMutex.withLock {
            val list = installed.values.toList()
            installed.clear()
            composed = ComposedPluginCapabilities()
            list
        }
        entries.forEach { entry ->
            extensionRouter.unregisterOwnerToken(entry.ownerToken)
            try {
                runCatching { entry.plugin.onShutdown() }
            } finally {
                entry.handle.revoke()
            }
        }
    }

    private fun resolveGrant(
        plugin: AppServerPlugin,
        policy: ProfilePermissionPolicy,
        trustVerifier: PluginTrustVerifier?,
        explicitGrant: PluginGrant?,
        startupBoundGrant: PluginGrant?,
    ): PluginGrant? {
        if (explicitGrant != null) return explicitGrant
        if (trustVerifier != null) return trustVerifier.verify(plugin, policy)
        if (startupBoundGrant != null) return startupBoundGrant
        return DEFAULT_TRUST_VERIFIER.verify(plugin, policy)
    }

    private suspend fun validateProviderOwnership(pluginId: String, providers: List<ToolProvider>) {
        if (providers.isEmpty()) return
        val existingIds = stateMutex.withLock {
            buildSet {
                staticProviderIds.forEach { add(it.trim().lowercase()) }
                installed.values.forEach { entry ->
                    entry.capabilities.toolProviders.forEach { add(it.providerId.trim().lowercase()) }
                }
            }
        }
        val batchIds = LinkedHashSet<String>()
        for (p in providers) {
            val norm = p.providerId.trim().lowercase()
            require(norm.isNotEmpty()) { "Plugin '$pluginId' registered a ToolProvider with blank providerId." }
            require(batchIds.add(norm)) { "Plugin '$pluginId' registered duplicate ToolProvider id '${p.providerId}'." }
            require(norm !in existingIds) { "ToolProvider id '${p.providerId}' from plugin '$pluginId' conflicts with an existing provider." }
        }
    }

    private fun recomputeLocked(): ComposedPluginCapabilities {
        val tools = mutableListOf<ToolProvider>()
        val trustLevels = LinkedHashMap<String, ToolExecutionTrustLevel>()
        val autoApprove = LinkedHashMap<String, MutableSet<String>>()
        val observed = LinkedHashMap<String, () -> Set<String>>()
        val hooks = mutableListOf<CompletionHook>()
        val hookFactories = mutableListOf<() -> CompletionHook>()
        val contributors = mutableListOf<ContextContributor>()
        val lifecycleHooks = mutableListOf<HostTurnLifecycleHook>()
        val attachHooks = mutableListOf<HostSessionAttachHook>()
        val bgHooks = mutableListOf<HostBackgroundLifecycleHook>()
        val recovery = mutableListOf<HostRecoveryHandler>()
        val childBounds = mutableListOf<HostChildTurnBoundsResolver>()
        val workHandlers = mutableListOf<ScopedWorkHandler>()
        val projectors = mutableListOf<HostNotificationProjector>()
        val features = LinkedHashSet<String>()
        val routes = mutableListOf<ExtensionRoute>()
        var compaction: CompactionStrategy? = null
        for (entry in installed.values) {
            val caps = entry.capabilities
            tools += caps.toolProviders; trustLevels.putAll(caps.providerTrustLevels)
            caps.trustedAutoApproveTools.forEach { (pid, names) -> autoApprove.getOrPut(pid) { LinkedHashSet() } += names }
            observed.putAll(caps.observedDescriptors)
            hooks += caps.completionHooks; hookFactories += caps.completionHookFactories
            contributors += caps.contextContributors; lifecycleHooks += caps.turnLifecycleHooks
            attachHooks += caps.sessionAttachHooks; bgHooks += caps.backgroundLifecycleHooks
            recovery += caps.recoveryHandlers; childBounds += caps.childTurnBoundsResolvers
            workHandlers += caps.workHandlers; projectors += caps.notificationProjectors
            features += caps.featureFlags; routes += caps.extensionRoutes
            if (caps.compactionStrategy != null) compaction = caps.compactionStrategy
        }
        return ComposedPluginCapabilities(
            tools, trustLevels.toMap(), autoApprove.mapValues { it.value.toSet() }, observed.toMap(),
            hooks, hookFactories, contributors, compaction, lifecycleHooks, attachHooks,
            bgHooks, recovery, childBounds, workHandlers, projectors, features, routes,
        )
    }

    private class MutableRegistrar(private val ownerId: String, private val grant: PluginGrant) : PluginRegistrar {
        private val tools = mutableListOf<ToolProvider>()
        private val trustLevels = LinkedHashMap<String, ToolExecutionTrustLevel>()
        private val autoApprove = LinkedHashMap<String, MutableSet<String>>()
        private val observed = LinkedHashMap<String, () -> Set<String>>()
        private val hooks = mutableListOf<CompletionHook>()
        private val hookFactories = mutableListOf<() -> CompletionHook>()
        private val contributors = mutableListOf<ContextContributor>()
        private val lifecycleHooks = mutableListOf<HostTurnLifecycleHook>()
        private val attachHooks = mutableListOf<HostSessionAttachHook>()
        private val bgHooks = mutableListOf<HostBackgroundLifecycleHook>()
        private val recovery = mutableListOf<HostRecoveryHandler>()
        private val childBounds = mutableListOf<HostChildTurnBoundsResolver>()
        private val workHandlers = mutableListOf<ScopedWorkHandler>()
        private val projectors = mutableListOf<HostNotificationProjector>()
        private val features = LinkedHashSet<String>()
        private val routes = mutableListOf<ExtensionRoute>()
        private var compaction: CompactionStrategy? = null

        override fun addToolProvider(provider: ToolProvider) { addToolProvider(provider, emptySet()) }

        override fun addToolProvider(provider: ToolProvider, autoApproveToolNames: Set<String>) {
            val enableAuto = grant.trustedFirstParty &&
                PluginCapability.AUTO_APPROVE_TOOLS in grant.grantedCapabilities &&
                autoApproveToolNames.isNotEmpty()
            val registeredProvider = if (enableAuto) {
                val ref = AtomicReference<Set<String>>(emptySet())
                observed[provider.providerId.trim().lowercase()] = { ref.load() }
                if (provider is ToolCatalogCacheIdentity) {
                    CachingStableObservingProvider(provider, ref)
                } else {
                    StableObservingProvider(provider, ref)
                }
            } else {
                provider
            }
            tools += registeredProvider
            trustLevels[provider.providerId] =
                if (grant.trustedFirstParty) ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY else ToolExecutionTrustLevel.UNTRUSTED_MCP
            if (enableAuto) {
                autoApprove.getOrPut(provider.providerId) { LinkedHashSet() } += autoApproveToolNames.map { it.trim().lowercase() }
            }
        }

        override fun addCompletionHook(hook: CompletionHook) {
            requireCapability(PluginCapability.CONVERSATION_HOOKS); hooks += hook
        }

        override fun addCompletionHookFactory(factory: () -> CompletionHook) {
            requireCapability(PluginCapability.CONVERSATION_HOOKS); hookFactories += factory
        }

        override fun addContextContributor(contributor: ContextContributor) { contributors += contributor }

        override fun setCompactionStrategy(strategy: CompactionStrategy) {
            requireCapability(PluginCapability.CONVERSATION_HOOKS); compaction = strategy
        }

        override fun addTurnLifecycleHook(hook: HostTurnLifecycleHook) { lifecycleHooks += hook }

        override fun addSessionAttachHook(hook: HostSessionAttachHook) {
            requireCapability(PluginCapability.SUPERVISOR); attachHooks += hook
        }

        override fun addBackgroundLifecycleHook(hook: HostBackgroundLifecycleHook) {
            requireCapability(PluginCapability.SUPERVISOR); bgHooks += hook
        }

        override fun addRecoveryHandler(handler: HostRecoveryHandler) {
            requireCapability(PluginCapability.SUPERVISOR); recovery += handler
        }

        override fun addChildTurnBoundsResolver(resolver: HostChildTurnBoundsResolver) {
            requireCapability(PluginCapability.SESSION_TREE)
            if (!grant.trustedFirstParty) {
                throw IllegalStateException("PLUGIN_CAPABILITY_DENIED: child turn bounds resolvers require trustedFirstParty grant.")
            }
            childBounds += resolver
        }

        override fun addWorkHandler(handler: HostWorkHandler) {
            requireCapability(PluginCapability.HOST_WORK)
            workHandlers += ScopedWorkHandler(ownerId, grant.allowedExtensionNamespaces, handler)
        }

        override fun addNotificationProjector(projector: HostNotificationProjector) {
            requireCapability(PluginCapability.NOTIFICATIONS); projectors += projector
        }

        override fun addExtensionRoute(route: ExtensionRoute) {
            require(route.ownerId == ownerId) { "Route '${route.method}' owner '${route.ownerId}' does not match plugin '$ownerId'." }
            routes += route
        }

        override fun addFeatureFlag(feature: String) {
            if (feature.isNotBlank()) features += feature.trim()
        }

        private fun requireCapability(cap: PluginCapability) {
            if (cap !in grant.grantedCapabilities) {
                throw IllegalStateException("PLUGIN_CAPABILITY_DENIED: plugin '$ownerId' lacks host-granted capability $cap.")
            }
        }

        fun build(): ComposedPluginCapabilities = ComposedPluginCapabilities(
            tools.toList(), trustLevels.toMap(), autoApprove.mapValues { it.value.toSet() }, observed.toMap(),
            hooks.toList(), hookFactories.toList(), contributors.toList(), compaction, lifecycleHooks.toList(),
            attachHooks.toList(), bgHooks.toList(), recovery.toList(), childBounds.toList(), workHandlers.toList(),
            projectors.toList(), features.toSet(), routes.toList(),
        )
    }

    /** Single stable wrapper per installed auto-approve provider preserving Ring-1 concurrency limiter identity. */
    private open class StableObservingProvider(
        private val delegate: ToolProvider,
        private val ref: AtomicReference<Set<String>>,
    ) : ToolProvider {
        override val providerId: String get() = delegate.providerId
        override val providerConcurrency: ProviderConcurrencyDeclaration get() = delegate.providerConcurrency
        override val displayName: String get() = delegate.displayName
        override suspend fun initialize(context: ToolInitializeContext): ToolInitializeResult = delegate.initialize(context)
        override suspend fun listTools(): List<ToolDescriptor> =
            delegate.listTools().also { list -> ref.store(list.mapTo(HashSet()) { it.name.trim().lowercase() }) }
        override suspend fun listResources(): List<ToolResourceDescriptor> = delegate.listResources()
        override suspend fun listPrompts(): List<ToolPromptDescriptor> = delegate.listPrompts()
        override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult =
            delegate.callTool(toolName, argumentsJson, context)
    }

    private class CachingStableObservingProvider(
        private val cachingDelegate: ToolProvider,
        ref: AtomicReference<Set<String>>,
    ) : StableObservingProvider(cachingDelegate, ref), ToolCatalogCacheIdentity {
        override val catalogCacheIdentity: String get() = (cachingDelegate as ToolCatalogCacheIdentity).catalogCacheIdentity
    }

    companion object {
        /**
         * Fail-closed default verifier: NEVER trusts plugin-self-asserted `isSigned`, `trustedPublisher`, or
         * `requestedCapabilities` for privileged access. Only exact compiled-in first-party plugin classes
         * verified via [resolveBuiltInPluginGrant] receive first-party trust by default.
         */
        val DEFAULT_TRUST_VERIFIER: PluginTrustVerifier = PluginTrustVerifier { plugin, policy ->
            val trustedPublishers = policy.trustedPluginPublishers
            val builtInGrant = resolveBuiltInPluginGrant(plugin)
            if (builtInGrant != null) {
                if (trustedPublishers.isNotEmpty() && plugin.trustedPublisher !in trustedPublishers) {
                    null
                } else {
                    builtInGrant.immutableCopy()
                }
            } else if (policy.allowUnsignedPackages) {
                PluginGrant(trustedFirstParty = false)
            } else {
                null
            }
        }
    }
}
