@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    kotlin.concurrent.atomics.ExperimentalAtomicApi::class,
)

package cc.noharry.agent.appserver.core

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.TurnOptions
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.appserver.protocol.ApprovalMode
import cc.noharry.agent.appserver.protocol.SandboxMode as ProtocolSandboxMode
import cc.noharry.agent.appserver.config.CanonicalEndpoint
import cc.noharry.agent.appserver.config.ModelProfileResolver
import cc.noharry.agent.appserver.config.ProfileConfigStore
import cc.noharry.agent.appserver.config.ServerConfigSnapshot
import cc.noharry.agent.appserver.plugin.HostTurnLifecycleHook
import cc.noharry.agent.appserver.plugin.PluginKernel
import cc.noharry.agent.kit.coding.CodingVerificationHook
import cc.noharry.agent.kit.compaction.TieredCompactionStrategy
import cc.noharry.agent.models.ModelContextWindowCatalog
import cc.noharry.agent.session.CompactionStrategy
import cc.noharry.agent.session.CompletionHook
import cc.noharry.agent.session.ContextContributor
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.ToolPolicyDecision
import cc.noharry.agent.session.ToolPolicyEvaluator
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnLifecycleHook
import cc.noharry.agent.session.TurnLifecycleOutcome
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.RuntimeEffectKind
import cc.noharry.agent.spi.ToolAccess
import cc.noharry.agent.spi.ToolExecutionTrustLevel
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRef
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.AcquireResult
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.SessionChange
import cc.noharry.agent.store.SessionStore
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.TreeLease
import kotlin.concurrent.atomics.AtomicInt
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emitAll
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext

/** Immutable per-turn snapshot captured at `turn/start` so mid-turn config reloads never disrupt in-flight turns. */
internal data class TurnEnvironment(
    val configRevision: Long, val canonicalEndpoint: CanonicalEndpoint, val modelRef: ModelRef,
    val effectivePolicy: EffectivePermissionPolicy, val options: TurnOptions, val binding: TurnExecutionBinding,
)

/**
 * Builds immutable per-turn [TurnExecutionBinding] instances over live config, plugin capabilities,
 * and [PermissionIntersector] without `ModelRef.variant` hacks or identity-compaction fallbacks.
 */
internal class TurnEnvironmentFactory(
    private val configStore: ProfileConfigStore,
    private val modelResolver: ModelProfileResolver,
    private val pluginKernel: PluginKernel,
    private val baseProfilePolicy: ProfilePermissionPolicy,
    private val staticToolProviders: List<ToolProvider> = emptyList(),
    private val staticProviderTrustLevels: Map<String, ToolExecutionTrustLevel> = emptyMap(),
    private val staticRequiredProviderIds: Set<String> = emptySet(),
    private val staticTrustedAutoApproveProviderIds: Set<String> = emptySet(),
    private val staticContributors: List<ContextContributor> = emptyList(),
    private val staticCompletionHooks: List<CompletionHook> = emptyList(),
    private val staticCompaction: CompactionStrategy? = null,
    private val defaultMaxRounds: Int? = null,
    private val defaultMaxToolCallsPerTurn: Int? = null,
    private val defaultReasoningEffort: String? = null,
    private val staticMaxHistoryChars: Int? = null,
) {
    /** Default [ModelClient] passed to `RuntimeConfig`; all admitted turns override via [TurnExecutionBinding.modelClient]. */
    val fallbackModelClient: ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val effort = request.reasoningEffort ?: configStore.snapshot.value.reasoningEffort ?: defaultReasoningEffort
            val resolved = modelResolver.resolve(configStore.snapshot.value, reasoningEffort = effort)
            emitAll(resolved.client.complete(request.copy(modelRef = request.modelRef ?: resolved.modelRef, reasoningEffort = effort)))
        }
    }

    suspend fun capture(
        connectionCeiling: ConnectionCeiling,
        sessionPolicy: SessionPermissionPolicy = SessionPermissionPolicy(),
        turnPolicy: TurnPermissionPolicy = TurnPermissionPolicy(),
        maxRounds: Int? = null,
        deadlineMillis: Long? = null,
        deadlineEpochMillis: Long? = null,
        requestId: String? = null,
        maxToolCallsPerTurn: Int? = null,
        reasoningEffort: String? = null,
        sessionModel: ModelRef? = null,
        hostLifecycleHooks: List<HostTurnLifecycleHook> = emptyList(),
        extraToolProviders: List<ToolProvider> = emptyList(),
        extraProviderTrustLevel: ToolExecutionTrustLevel = ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY,
        extraContextContributors: List<ContextContributor> = emptyList(),
        extraToolAccess: ToolAccess? = null,
    ): TurnEnvironment {
        val snap = configStore.snapshot.value
        val effectivePolicy = PermissionIntersector.intersect(effectiveL1Policy(snap), connectionCeiling, sessionPolicy, turnPolicy)
        val effectiveEffort = reasoningEffort?.takeIf { it.isNotBlank() } ?: snap.reasoningEffort?.takeIf { it.isNotBlank() }
        val resolved = resolveModelForTurn(snap, sessionModel, effectiveEffort)
        val pluginCaps = pluginKernel.snapshot()
        val (permittedProviders, trustLevels, effectiveRequired) =
            assembleToolSurface(pluginCaps, extraToolProviders, extraProviderTrustLevel, effectivePolicy)
        val (perTurnHookFactory, turnCompaction) = bindTurnHooksAndCompaction(pluginCaps, resolved.client, resolved.modelRef)
        val effectiveMaxHistoryChars = staticMaxHistoryChars ?: resolveModelHistoryChars(resolved.modelRef.providerId, resolved.modelRef.modelId)
        val effectiveAccess = PermissionIntersector.toToolAccess(effectivePolicy)
            .intersect(extraToolAccess ?: ToolAccess.All)
            .takeUnless { it == ToolAccess.All }
        val binding = TurnExecutionBinding(
            modelClient = resolved.client, modelRef = resolved.modelRef, providerConcurrency = resolved.providerConcurrency.takeIf { it > 0 },
            toolProviders = permittedProviders, providerTrustLevels = trustLevels,
            toolPolicyEvaluator = buildPolicyEvaluator(effectivePolicy, pluginCaps.trustedAutoApproveTools, pluginCaps.observedDescriptors),
            maxRounds = maxRounds ?: defaultMaxRounds, deadlineMillis = deadlineMillis, deadlineEpochMillis = deadlineEpochMillis,
            contextContributors = staticContributors + pluginCaps.contextContributors + extraContextContributors,
            completionHookFactory = perTurnHookFactory, compactionStrategy = turnCompaction, maxHistoryChars = effectiveMaxHistoryChars,
            turnLifecycleHook = bridgeTurnLifecycleHooks(hostLifecycleHooks + pluginCaps.turnLifecycleHooks),
            requestId = requestId, maxToolCallsPerTurn = maxToolCallsPerTurn ?: defaultMaxToolCallsPerTurn,
            reasoningEffort = effectiveEffort, requiredProviderIds = effectiveRequired,
            approvalPolicy = effectivePolicy.approvalPolicy, toolAccess = effectiveAccess,
        )
        val options = TurnOptions(turnId = null, model = resolved.modelRef, approvalPolicy = effectivePolicy.approvalPolicy, userReachable = effectivePolicy.interactive)
        return TurnEnvironment(snap.revision, resolved.canonicalEndpoint, resolved.modelRef, effectivePolicy, options, binding)
    }

    private fun assembleToolSurface(
        pluginCaps: cc.noharry.agent.appserver.plugin.ComposedPluginCapabilities,
        extraToolProviders: List<ToolProvider>,
        extraProviderTrustLevel: ToolExecutionTrustLevel,
        effectivePolicy: EffectivePermissionPolicy,
    ): Triple<List<ToolProvider>, Map<String, ToolExecutionTrustLevel>, Set<String>> {
        val byNormId = LinkedHashMap<String, ToolProvider>()
        for (p in staticToolProviders) {
            val k = p.providerId.trim().lowercase()
            if (k !in byNormId) byNormId[k] = p
        }
        for (p in pluginCaps.toolProviders) {
            val k = p.providerId.trim().lowercase()
            if (k !in byNormId) byNormId[k] = p
        }
        val uniqueExtra = mutableListOf<ToolProvider>()
        for (extra in extraToolProviders) {
            val norm = extra.providerId.trim().lowercase()
            if (norm !in byNormId) {
                byNormId[norm] = extra
                uniqueExtra += extra
            }
        }
        val trustLevels = resolveTrustLevels(pluginCaps, uniqueExtra, extraProviderTrustLevel)
        val permitted = byNormId.values.filter { PermissionIntersector.isProviderPermitted(effectivePolicy, it.providerId) }
        val required = staticRequiredProviderIds.filterTo(LinkedHashSet()) { PermissionIntersector.isProviderPermitted(effectivePolicy, it) }
        return Triple(permitted, trustLevels, required)
    }

    private fun bindTurnHooksAndCompaction(
        pluginCaps: cc.noharry.agent.appserver.plugin.ComposedPluginCapabilities,
        modelClient: ModelClient,
        modelRef: ModelRef,
    ): Pair<() -> List<CompletionHook>, CompactionStrategy?> {
        var turnHooks: List<CompletionHook> = emptyList()
        val factory: () -> List<CompletionHook> = {
            (staticCompletionHooks + pluginCaps.completionHooks + pluginCaps.completionHookFactories.map { it() })
                .also { turnHooks = it }
        }
        val base = pluginCaps.compactionStrategy ?: staticCompaction
        val compaction = if (base is TieredCompactionStrategy) {
            base
                .withTurnEvidenceProvider {
                    turnHooks.filterIsInstance<CodingVerificationHook>().firstOrNull()?.evidenceSnapshot()
                }
                .withModelClient(modelClient, modelRef)
        } else {
            base
        }
        return factory to compaction
    }

    private fun resolveModelHistoryChars(providerId: String, modelId: String): Int? =
        ModelContextWindowCatalog.resolve(providerId, modelId)?.let { ctx ->
            ModelContextWindowCatalog.recommendedHistoryChars(ctx)
        }

    private fun resolveTrustLevels(
        pluginCaps: cc.noharry.agent.appserver.plugin.ComposedPluginCapabilities,
        extraToolProviders: List<ToolProvider> = emptyList(),
        extraProviderTrustLevel: ToolExecutionTrustLevel = ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY,
    ): Map<String, ToolExecutionTrustLevel> =
        buildMap {
            staticToolProviders.forEach { put(it.providerId, ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY) }
            extraToolProviders.forEach { put(it.providerId, extraProviderTrustLevel) }
            putAll(pluginCaps.providerTrustLevels)
            putAll(staticProviderTrustLevels)
        }

    private fun resolveModelForTurn(snap: ServerConfigSnapshot, sessionModel: ModelRef?, reasoningEffort: String?) =
        if (sessionModel != null) {
            runCatching {
                modelResolver.resolve(snap, providerOverride = sessionModel.providerId, modelOverride = sessionModel.modelId, reasoningEffort = reasoningEffort)
            }.getOrElse { modelResolver.resolve(snap, reasoningEffort = reasoningEffort) }
        } else {
            modelResolver.resolve(snap, reasoningEffort = reasoningEffort)
        }

    private fun buildPolicyEvaluator(
        effective: EffectivePermissionPolicy,
        trustedPluginAutoApproveTools: Map<String, Set<String>>,
        observedDescriptors: Map<String, () -> Set<String>>,
    ): ToolPolicyEvaluator {
        val evaluatorPolicy = effectiveForWildcardEvaluator(effective)
        return ToolPolicyEvaluator { toolName, toolRisk, sourceTrust, _, providerId ->
            val full = toolName.trim().lowercase()
            val candidates = PermissionIntersector.candidateDescriptors(toolName, providerId).ifEmpty { listOf(full) }
            val domain = if ("__" in full) full.substringBefore("__") else full
            val grantedAutoApprove = trustedPluginAutoApproveTools[providerId].orEmpty()
            val isPluginAutoApproved = isExactPluginAutoApproved(full, providerId, sourceTrust, grantedAutoApprove, observedDescriptors)
            val trustedAuto = isPluginAutoApproved ||
                (sourceTrust == ToolExecutionTrustLevel.UNTRUSTED_MCP && providerId in staticTrustedAutoApproveProviderIds)
            val ctx = ToolPermissionContext(
                toolName, toolRisk, domain, candidates.any(::isShellTool), candidates.any { isFileEditTool(it, toolRisk) },
                untrustedPackage = sourceTrust == ToolExecutionTrustLevel.UNTRUSTED_MCP,
                providerId = providerId, trustedAutoApprove = trustedAuto,
            )
            when (val decision = PermissionIntersector.evaluateTool(evaluatorPolicy, ctx)) {
                ToolPermissionDecision.Allow -> ToolPolicyDecision.Allow
                is ToolPermissionDecision.RequireApproval -> ToolPolicyDecision.Ask(decision.reason, decision.alwaysAsk, domain)
                is ToolPermissionDecision.Deny -> ToolPolicyDecision.Deny(decision.reason, decision.code)
            }
        }
    }

    /** Fail-closed exact auto-approval matching against stable provider descriptor observations. */
    private fun isExactPluginAutoApproved(
        fullLower: String,
        providerId: String,
        sourceTrust: ToolExecutionTrustLevel,
        grantedAutoApprove: Set<String>,
        observedDescriptors: Map<String, () -> Set<String>>,
    ): Boolean {
        if (sourceTrust != ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY || grantedAutoApprove.isEmpty()) return false
        val normPid = providerId.trim().lowercase()
        val descriptors = observedDescriptors[normPid]?.invoke() ?: return false
        if (descriptors.isEmpty()) return false
        val prefix = "${normPid}__"
        if (fullLower in descriptors) {
            return fullLower in grantedAutoApprove || "${prefix}$fullLower" in grantedAutoApprove
        }
        if (!fullLower.startsWith(prefix)) return false
        val shortName = fullLower.removePrefix(prefix)
        return shortName in descriptors && (shortName in grantedAutoApprove || fullLower in grantedAutoApprove)
    }

    /** Exact allow/deny rules are enforced by Ring-1 `ToolAccess` on exact `ToolId`; retain empty & wildcard rules here. */
    private fun effectiveForWildcardEvaluator(effective: EffectivePermissionPolicy): EffectivePermissionPolicy {
        val allow = effective.allowedTools?.let { rules ->
            when {
                rules.isEmpty() -> rules
                rules.any { '*' in it } -> rules
                else -> null
            }
        }
        val deny = effective.deniedTools.filterTo(LinkedHashSet()) { '*' in it }
        return effective.copy(allowedTools = allow, deniedTools = deny)
    }

    private fun bridgeTurnLifecycleHooks(hooks: List<HostTurnLifecycleHook>): TurnLifecycleHook? {
        if (hooks.isEmpty()) return null
        return object : TurnLifecycleHook {
            private val entered = mutableListOf<HostTurnLifecycleHook>()
            override suspend fun beforeTurn(sessionId: SessionId, turnId: TurnId, interactive: Boolean) {
                entered.clear()
                try {
                    for (hook in hooks) {
                        hook.beforeTurn(sessionId, turnId, interactive)
                        entered += hook
                    }
                } catch (t: Throwable) {
                    val status = if (t is CancellationException) TurnStatus.INTERRUPTED else TurnStatus.FAILED
                    val toClose = entered.asReversed().toList()
                    entered.clear()
                    withContext(NonCancellable) { toClose.forEach { runCatching { it.afterTurn(sessionId, turnId, status) } } }
                    throw t
                }
            }
            override suspend fun afterTurn(sessionId: SessionId, turnId: TurnId, outcome: TurnLifecycleOutcome) {
                val toClose = entered.asReversed().toList()
                entered.clear()
                toClose.forEach { runCatching { it.afterTurn(sessionId, turnId, outcome.status) } }
            }
        }
    }

    private fun effectiveL1Policy(snap: ServerConfigSnapshot): ProfilePermissionPolicy = ProfilePermissionPolicy(
        maxApprovalPolicy = PermissionIntersector.stricterApproval(baseProfilePolicy.maxApprovalPolicy, toApprovalPolicy(snap.approvalMode)),
        shellEnabled = baseProfilePolicy.shellEnabled && snap.shellEnabled && !snap.planMode,
        fileEditEnabled = baseProfilePolicy.fileEditEnabled && snap.fileEditEnabled && !snap.planMode,
        sandboxMode = PermissionIntersector.stricterSandbox(baseProfilePolicy.sandboxMode, toSandboxMode(snap.sandboxMode)),
        workspaceRoot = baseProfilePolicy.workspaceRoot,
        trustedPluginPublishers = baseProfilePolicy.trustedPluginPublishers,
        allowUnsignedPackages = baseProfilePolicy.allowUnsignedPackages,
    )

    companion object {
        private val SHELL_NAMES = setOf("bash", "shell", "sh", "zsh", "cmd", "powershell", "exec", "exec_command", "run_command", "terminal")
        private val FILE_EDIT_NAMES = setOf(
            "write_file", "edit_file", "patch_file", "apply_patch", "delete_file",
            "create_file", "move_file", "rename_file", "str_replace", "file_edit", "file_write",
        )

        private fun isShellTool(shortLower: String): Boolean =
            shortLower in SHELL_NAMES || "shell" in shortLower || "bash" in shortLower || "exec_command" in shortLower || "run_command" in shortLower

        private fun isFileEditTool(shortLower: String, risk: RuntimeEffectKind): Boolean =
            shortLower in FILE_EDIT_NAMES || (risk == RuntimeEffectKind.MUTATING && ("file" in shortLower || "patch" in shortLower || "edit" in shortLower))

        fun toApprovalPolicy(mode: ApprovalMode): ApprovalPolicy = when (mode) {
            ApprovalMode.DENY_ALL -> ApprovalPolicy.DENY_ALL
            ApprovalMode.ASK -> ApprovalPolicy.ASK
            ApprovalMode.APPROVE_ALL -> ApprovalPolicy.APPROVE_ALL
        }

        fun toSandboxMode(mode: ProtocolSandboxMode): SandboxMode = when (mode) {
            ProtocolSandboxMode.STRICT -> SandboxMode.STRICT
            ProtocolSandboxMode.AUTO -> SandboxMode.AUTO
            ProtocolSandboxMode.OFF -> SandboxMode.OFF
        }
    }
}

/**
 * Wraps [SessionStore] to track active [TreeLease] epochs held by `DefaultAgentRuntime`, allowing mid-turn
 * metadata commits (`SummaryPatch`) to share the active owner epoch without colliding on `AcquireResult.Busy`.
 */
@OptIn(ExperimentalAtomicApi::class)
internal class LeaseAwareSessionStore(private val delegate: SessionStore) : SessionStore by delegate {
    private class TreeSlot { val mutex = Mutex(); var epoch: Long? = null }
    private val mapMutex = Mutex()
    private val slots = LinkedHashMap<TreeId, TreeSlot>()
    private val heldCount = AtomicInt(0)

    private suspend fun slot(treeId: TreeId): TreeSlot = mapMutex.withLock { slots.getOrPut(treeId) { TreeSlot() } }

    override suspend fun acquire(treeId: TreeId, holderHint: String?): AcquireResult {
        val treeSlot = slot(treeId)
        return treeSlot.mutex.withLock {
            val result = delegate.acquire(treeId, holderHint)
            if (result !is AcquireResult.Acquired) return@withLock result
            val raw = result.lease
            if (treeSlot.epoch == null) heldCount.fetchAndAdd(1)
            treeSlot.epoch = raw.epoch
            AcquireResult.Acquired(
                object : TreeLease {
                    override val treeId: TreeId = raw.treeId
                    override val epoch: Long = raw.epoch
                    override suspend fun release() = treeSlot.mutex.withLock {
                        if (treeSlot.epoch == raw.epoch) { treeSlot.epoch = null; heldCount.fetchAndAdd(-1) }
                        raw.release()
                    }
                },
            )
        }
    }

    suspend fun commitSummaryPatch(treeId: TreeId, holderHint: String, buildChange: (Long) -> SessionChange): CommitResult =
        slot(treeId).mutex.withLock {
            val activeEpoch = slot(treeId).epoch
            if (activeEpoch != null) return@withLock delegate.commit(treeId, buildChange(activeEpoch))
            when (val acq = delegate.acquire(treeId, holderHint)) {
                is AcquireResult.Acquired -> try { delegate.commit(treeId, buildChange(acq.lease.epoch)) } finally { acq.lease.release() }
                is AcquireResult.Busy -> CommitResult.StoreBusy
                AcquireResult.Deleted -> CommitResult.Conflict("Session tree '${treeId.value}' deleted.")
                is AcquireResult.Corrupt -> CommitResult.Corrupt(acq.reason)
            }
        }

    fun activeLeaseCount(): Int = heldCount.load()
}
