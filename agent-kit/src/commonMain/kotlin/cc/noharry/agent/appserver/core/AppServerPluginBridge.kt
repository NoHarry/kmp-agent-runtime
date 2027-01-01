@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    cc.noharry.agent.appserver.AppServerPluginApi::class,
)

package cc.noharry.agent.appserver.core

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnOptions
import cc.noharry.agent.appserver.plugin.CallerPolicySnapshot
import cc.noharry.agent.appserver.plugin.PluginBridgeHandle
import cc.noharry.agent.appserver.plugin.PluginCapability
import cc.noharry.agent.appserver.plugin.PluginGrant
import cc.noharry.agent.appserver.plugin.PluginRuntimeBridge
import cc.noharry.agent.appserver.plugin.PluginTurnBindingRequest
import cc.noharry.agent.appserver.protocol.jsonrpc.JsonRpcNotification
import cc.noharry.agent.appserver.protocol.jsonrpc.NotificationMethod
import cc.noharry.agent.appserver.protocol.jsonrpc.ProtocolJson
import cc.noharry.agent.session.AgentSession
import cc.noharry.agent.session.ExtensionContribution
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnHandle
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.StoredEvent
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlin.concurrent.atomics.AtomicBoolean
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.DisposableHandle
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * Capability-gated, revocable [PluginRuntimeBridge] issued per plugin installation by [AppServer].
 * Uses a detached [SupervisorJob] (never exposing `serverScope`'s [Job] as parent), keeps all real
 * executable [TurnExecutionBinding] instances private to the host behind single-use opaque tokens,
 * and revokes all retained handles and active observation flows upon uninstall.
 */
@OptIn(ExperimentalAtomicApi::class)
internal class AppServerPluginBridge(
    private val pluginId: String,
    private val installGeneration: Long,
    private val server: AppServer,
    grant: PluginGrant,
    parentScope: CoroutineScope,
) : PluginRuntimeBridge, PluginBridgeHandle {
    private data class MintedAdmission(
        val installGeneration: Long,
        val stub: TurnExecutionBinding,
        val targetSessionId: SessionId,
        val captured: AppServer.CapturedPluginAdmission,
    )

    private val immutableGrant: PluginGrant = grant.immutableCopy()
    private val revoked = AtomicBoolean(false)
    // Detached SupervisorJob: pluginJob.parent == null so plugin code cannot reach or cancel serverScope.
    private val pluginJob = SupervisorJob()
    private val serverCancelLink: DisposableHandle? =
        parentScope.coroutineContext[Job]?.invokeOnCompletion { pluginJob.cancel("AppServer shutting down.") }
    private val pluginScope: CoroutineScope = CoroutineScope(pluginJob + server.config.dispatcher)
    private val deliveryMutex = Mutex()
    private class PendingDelivery(val notice: JsonRpcNotification) {
        val confirmed = mutableSetOf<Any>()
    }
    private val pendingDeliveries = mutableMapOf<String, PendingDelivery>()
    private val admissionMutex = Mutex()
    private val mintedAdmissions = ArrayDeque<MintedAdmission>()

    override val bridge: PluginRuntimeBridge get() = this
    override val grantedCapabilities: Set<PluginCapability> get() = immutableGrant.grantedCapabilities.toSet()
    override val serverScope: CoroutineScope get() { checkActive(); return pluginScope }
    override val clock: () -> Long get() = server.config.nowMillis
    override val maxChildDepth: Int get() = server.config.maxSubagentDepth
    override val maxConcurrentChildren: Int get() = server.config.maxConcurrentSubagents
    override val defaultMaxToolCallsPerTurn: Int? get() = server.config.defaultMaxToolCallsPerTurn

    private val runtimeFacade: AgentRuntime = ScopedPluginRuntime(this, server)

    override fun revoke() {
        if (revoked.compareAndSet(false, true)) {
            serverCancelLink?.dispose()
            pluginScope.cancel("Plugin '$pluginId' uninstalled.")
            if (admissionMutex.tryLock()) {
                try { mintedAdmissions.clear() } finally { admissionMutex.unlock() }
            }
        }
    }

    internal fun checkActive() {
        if (revoked.load() || !pluginJob.isActive) {
            throw IllegalStateException("PLUGIN_REVOKED: plugin '$pluginId' has been uninstalled.")
        }
    }

    internal fun <T> bindFlowToLifecycle(upstream: Flow<T>): Flow<T> = channelFlow {
        checkActive()
        val cancelLink = pluginJob.invokeOnCompletion {
            close(CancellationException("PLUGIN_REVOKED: plugin '$pluginId' has been uninstalled."))
        }
        val collector = launch {
            try {
                upstream.collect { value ->
                    checkActive()
                    send(value)
                }
                close()
            } catch (t: Throwable) {
                close(t)
            }
        }
        try {
            collector.join()
        } finally {
            cancelLink.dispose()
        }
    }

    override val scopedRuntime: AgentRuntime
        get() {
            checkActive()
            requireAny(PluginCapability.SESSION_TREE, PluginCapability.TURN_EXECUTION, PluginCapability.EXTENSION_STORAGE, PluginCapability.SUPERVISOR)
            return runtimeFacade
        }

    override suspend fun contributeExtension(sessionId: SessionId, contribution: ExtensionContribution): CommitResult {
        checkActive(); requireCapability(PluginCapability.EXTENSION_STORAGE)
        validateContributionAuthority(contribution)
        return server.runtime.contributeExtension(sessionId, contribution)
    }

    override suspend fun contributeExtension(
        sessionId: SessionId,
        contribution: ExtensionContribution,
        expectedHeadSeq: Long?,
    ): CommitResult {
        checkActive(); requireCapability(PluginCapability.EXTENSION_STORAGE)
        validateContributionAuthority(contribution)
        return server.runtime.contributeExtension(sessionId, contribution, expectedHeadSeq)
    }

    override fun effectiveProfilePolicy(): ProfilePermissionPolicy { checkActive(); return server.effectiveProfilePolicy() }
    override fun baseProfilePolicy(): ProfilePermissionPolicy { checkActive(); return server.config.profilePolicy }
    override suspend fun redactHostText(raw: String): String { checkActive(); return server.redactHostText(raw) }

    override suspend fun callerPolicyContext(sessionId: SessionId, turnId: TurnId?): CallerPolicySnapshot {
        checkActive(); return server.callerPolicySnapshot(sessionId, turnId)
    }

    override suspend fun hasInteractiveSubscriber(sessionId: SessionId): Boolean {
        checkActive(); return server.hasInteractiveSubscriberForSessionOrTree(sessionId)
    }

    override suspend fun captureTurnBinding(request: PluginTurnBindingRequest): TurnExecutionBinding {
        checkActive(); requireCapability(PluginCapability.TURN_EXECUTION)
        val target = request.targetSessionId
            ?: throw IllegalArgumentException("PLUGIN_CAPABILITY_DENIED: captureTurnBinding requires an explicit targetSessionId.")
        if (request.recordChildSessionId != null && request.recordChildSessionId != target) {
            throw IllegalArgumentException(
                "PLUGIN_CAPABILITY_DENIED: recordChildSessionId '${request.recordChildSessionId.value}' must match targetSessionId '${target.value}'.",
            )
        }
        val captured = server.capturePluginTurnBinding(target, request, immutableGrant)
        admissionMutex.withLock {
            checkActive()
            if (mintedAdmissions.size >= MAX_MINTED_ADMISSIONS) mintedAdmissions.removeFirst()
            mintedAdmissions.addLast(MintedAdmission(installGeneration, captured.opaqueStub, target, captured))
        }
        return captured.opaqueStub
    }

    internal suspend fun admitBoundTurn(
        delegate: AgentSession,
        input: TurnInput,
        options: TurnOptions,
        bindingStub: TurnExecutionBinding?,
    ): TurnHandle {
        checkActive(); requireCapability(PluginCapability.TURN_EXECUTION)
        if (bindingStub == null) {
            throw IllegalStateException("PLUGIN_CAPABILITY_DENIED: plugin turns require a host-captured admission token.")
        }
        val admission = admissionMutex.withLock {
            checkActive()
            val idx = mintedAdmissions.indexOfFirst {
                it.installGeneration == installGeneration && it.stub === bindingStub && it.targetSessionId == delegate.id
            }
            if (idx >= 0) mintedAdmissions.removeAt(idx) else null
        } ?: throw IllegalStateException(
            "PLUGIN_CAPABILITY_DENIED: TurnExecutionBinding token was not minted by host for session '${delegate.id.value}'.",
        )
        return server.admitPluginTurn(delegate, input, options, admission.captured, ::checkActive)
    }

    override suspend fun startScopedTurn(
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
        checkActive(); requireCapability(PluginCapability.TURN_EXECUTION)
        return server.startPluginScopedTurn(
            connectionId, sessionId, input, ceiling, turnPolicy,
            maxRounds, deadlineMillis, requestId, maxToolCallsPerTurn, reasoningEffort, deadlineEpochMillis,
        )
    }

    override suspend fun requireEndpointUnchanged(connectionId: String, method: String) {
        checkActive()
        server.requireConnectionEndpointUnchanged(connectionId, method, requireKnownConnection = true)
    }

    override suspend fun <P> deliverNotification(
        targetSessions: Set<SessionId>,
        method: NotificationMethod<P>,
        params: P,
        retryKey: String?,
    ): Boolean {
        checkActive(); requireCapability(PluginCapability.NOTIFICATIONS)
        val notice = JsonRpcNotification(method.name, ProtocolJson.encodeToJsonElement(method.params, params))
        val pending = deliveryMutex.withLock {
            if (retryKey == null) PendingDelivery(notice)
            else pendingDeliveries[retryKey]?.takeIf { it.notice == notice }
                ?: PendingDelivery(notice).also { pendingDeliveries[retryKey] = it }
        }
        val subscribers = server.subscribersFor(targetSessions)
        val delivered = coroutineScope {
            subscribers.map { conn -> async { deliverOnce(conn, pending) } }.awaitAll().all { it }
        }
        if (delivered && retryKey != null) deliveryMutex.withLock {
            if (pendingDeliveries[retryKey] === pending) pendingDeliveries.remove(retryKey)
        }
        return delivered
    }

    private suspend fun deliverOnce(conn: ServerConnectionSession, pending: PendingDelivery): Boolean {
        val id = conn.deliveryIdentity
        if (deliveryMutex.withLock { id in pending.confirmed }) return true
        if (!conn.deliverConfirmed(pending.notice)) return false
        deliveryMutex.withLock { pending.confirmed += id }
        return true
    }

    override suspend fun askQuestion(
        sessionId: SessionId,
        turnId: TurnId,
        text: String,
        choices: List<String>,
        timeoutMillis: Long?,
    ): String? {
        checkActive(); return server.askQuestion(sessionId, turnId, text, choices, timeoutMillis)
    }

    override fun observeStream(treeId: TreeId, streamId: StreamId, afterSeq: Long): Flow<StoredEvent> {
        checkActive(); requireCapability(PluginCapability.EXTENSION_STORAGE)
        requireExtensionStreamAllowed(streamId)
        return bindFlowToLifecycle(server.runtime.observeStream(treeId, streamId, afterSeq))
    }

    override suspend fun readLegacyExtensionStream(treeId: TreeId, namespace: String, afterSeq: Long): List<StoredEvent> {
        checkActive(); requireCapability(PluginCapability.EXTENSION_STORAGE)
        val norm = namespace.trim()
        if (!immutableGrant.trustedFirstParty || norm.isEmpty() || ':' in norm || '.' in norm || norm !in immutableGrant.allowedExtensionNamespaces) {
            throw IllegalStateException(
                "PLUGIN_CAPABILITY_DENIED: legacy extension stream read requires trustedFirstParty and allowed namespace '$norm'.",
            )
        }
        return server.config.store.loadEvents(treeId, StreamId(norm), afterSeq = afterSeq)
    }

    internal fun requireNamespaceAllowed(namespace: String) {
        val norm = namespace.trim()
        if (norm.isEmpty() || norm !in immutableGrant.allowedExtensionNamespaces) {
            throw IllegalStateException("PLUGIN_CAPABILITY_DENIED: plugin '$pluginId' lacks namespace '$namespace'.")
        }
    }

    private fun validateContributionAuthority(contribution: ExtensionContribution) {
        requireExtensionStreamAllowed(StreamId(contribution.streamId))
        contribution.events.forEach { requireNamespaceAllowed(it.namespace) }
        contribution.work.forEach { w -> requireExtensionStreamAllowed(StreamId(w.targetStream)) }
    }

    private fun requireExtensionStreamAllowed(streamId: StreamId) {
        if (!streamId.value.startsWith("ext:")) {
            throw IllegalStateException("PLUGIN_CAPABILITY_DENIED: plugin '$pluginId' cannot access non-extension stream '${streamId.value}'.")
        }
        val ns = streamId.value.removePrefix("ext:").substringBefore('.')
        requireNamespaceAllowed(ns)
    }

    internal fun requireCapability(cap: PluginCapability) {
        checkActive()
        if (cap !in immutableGrant.grantedCapabilities) {
            throw IllegalStateException("PLUGIN_CAPABILITY_DENIED: plugin '$pluginId' lacks host-granted capability $cap.")
        }
    }

    internal fun requireAny(vararg caps: PluginCapability) {
        checkActive()
        if (caps.none { it in immutableGrant.grantedCapabilities }) {
            throw IllegalStateException("PLUGIN_CAPABILITY_DENIED: plugin '$pluginId' lacks required runtime capability.")
        }
    }

    private companion object {
        const val MAX_MINTED_ADMISSIONS = 256
    }
}
