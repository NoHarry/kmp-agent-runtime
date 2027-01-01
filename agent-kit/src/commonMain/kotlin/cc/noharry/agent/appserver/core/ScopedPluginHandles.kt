@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    cc.noharry.agent.appserver.AppServerPluginApi::class,
)

package cc.noharry.agent.appserver.core

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnOptions
import cc.noharry.agent.appserver.plugin.PluginCapability
import cc.noharry.agent.session.AgentSession
import cc.noharry.agent.session.CancelResult
import cc.noharry.agent.session.ChildContribution
import cc.noharry.agent.session.ChildCreation
import cc.noharry.agent.session.ChildPage
import cc.noharry.agent.session.CloseResult
import cc.noharry.agent.session.CreateChildRequest
import cc.noharry.agent.session.DurableWork
import cc.noharry.agent.session.ExecutionJournal
import cc.noharry.agent.session.ExecutionSupervisor
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionPage
import cc.noharry.agent.session.ExtensionRecord
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.InterruptResult
import cc.noharry.agent.session.JournalEntry
import cc.noharry.agent.session.JournalPage
import cc.noharry.agent.session.ResourceSnapshot
import cc.noharry.agent.session.ScopedExtensions
import cc.noharry.agent.session.SessionCursor
import cc.noharry.agent.session.SessionEvent
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionNode
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.SessionPage
import cc.noharry.agent.session.SessionQuery
import cc.noharry.agent.session.SessionSnapshot
import cc.noharry.agent.session.SessionTree
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnHandle
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnLookup
import cc.noharry.agent.session.TurnOutcomeReader
import cc.noharry.agent.session.WorkMutation
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.WorkStatus
import kotlinx.coroutines.flow.Flow

/** Restricted Ring-1 [AgentRuntime] facade issuing only revocable, capability-checked handles. */
internal class ScopedPluginRuntime(
    private val bridge: AppServerPluginBridge,
    private val server: AppServer,
) : AgentRuntime {
    override suspend fun createSession(options: SessionOptions): AgentSession = denied("createSession")
    override suspend fun openByAlias(alias: String): AgentSession = denied("openByAlias")
    override suspend fun listSessions(query: SessionQuery): SessionPage = denied("listSessions")
    override suspend fun forkSession(sourceId: SessionId, atTurnId: TurnId?, options: SessionOptions): AgentSession = denied("forkSession")
    override suspend fun deleteSession(id: SessionId, callerSessionId: SessionId?): Boolean = denied("deleteSession")
    override suspend fun shutdown() = denied("shutdown")
    override fun redactText(text: String): String { bridge.checkActive(); return server.runtime.redactText(text) }

    override suspend fun openSession(id: SessionId): AgentSession {
        bridge.requireCapability(PluginCapability.TURN_EXECUTION)
        return ScopedPluginAgentSession(server.runtime.openSession(id), bridge)
    }

    override val sessionTree: SessionTree
        get() {
            bridge.requireCapability(PluginCapability.SESSION_TREE)
            return ScopedPluginSessionTree(server.runtime.sessionTree, bridge)
        }

    override val executionSupervisor: ExecutionSupervisor
        get() {
            bridge.requireCapability(PluginCapability.SUPERVISOR)
            return ScopedPluginSupervisor(server.runtime.executionSupervisor, bridge)
        }

    override val turnOutcomes: TurnOutcomeReader
        get() {
            bridge.requireAny(PluginCapability.SESSION_TREE, PluginCapability.TURN_EXECUTION)
            return ScopedPluginTurnOutcomeReader(server.runtime.turnOutcomes, bridge)
        }

    override val executionJournal: ExecutionJournal
        get() {
            bridge.requireAny(PluginCapability.SESSION_TREE, PluginCapability.TURN_EXECUTION)
            return ScopedPluginExecutionJournal(server.runtime.executionJournal, bridge)
        }

    override fun scopedExtensions(allowedNamespaces: Set<String>): ScopedExtensions {
        bridge.requireCapability(PluginCapability.EXTENSION_STORAGE)
        require(allowedNamespaces.isNotEmpty()) { "allowedNamespaces must not be empty." }
        allowedNamespaces.forEach(bridge::requireNamespaceAllowed)
        return ScopedPluginExtensions(server.runtime.scopedExtensions(allowedNamespaces), bridge)
    }

    private fun denied(op: String): Nothing =
        throw IllegalStateException("PLUGIN_CAPABILITY_DENIED: plugins cannot invoke host '$op'.")
}

/** Capability-enforcing, revocable [SessionTree] wrapper validating child contributions and wrapping returned sessions. */
internal class ScopedPluginSessionTree(
    private val delegate: SessionTree,
    private val bridge: AppServerPluginBridge,
) : SessionTree {
    override suspend fun createChild(request: CreateChildRequest): ChildCreation {
        bridge.requireCapability(PluginCapability.SESSION_TREE)
        val wrappedContrib = request.contribution?.let { raw ->
            bridge.requireCapability(PluginCapability.EXTENSION_STORAGE)
            ChildContribution { child ->
                bridge.checkActive()
                val batch = raw.build(child)
                validateChildContributionBatch(batch)
                batch
            }
        }
        val created = delegate.createChild(request.copy(contribution = wrappedContrib))
        return created.copy(session = ScopedPluginAgentSession(created.session, bridge))
    }

    private fun validateChildContributionBatch(batch: ExtensionBatch) {
        batch.expectedHeads.keys.forEach { bridge.requireNamespaceAllowed(it.name.substringBefore('.')) }
        batch.events.forEach { ev ->
            bridge.requireNamespaceAllowed(ev.namespace)
            bridge.requireNamespaceAllowed(ev.stream.name.substringBefore('.'))
        }
        for (mutation in batch.work) {
            if (mutation !is WorkMutation.Enqueue) {
                throw IllegalStateException(
                    "PLUGIN_CAPABILITY_DENIED: child contributions only allow WorkMutation.Enqueue, got ${mutation::class.simpleName}.",
                )
            }
            bridge.requireNamespaceAllowed(mutation.targetStream.name.substringBefore('.'))
        }
    }

    override suspend fun inspect(sessionId: SessionId): SessionNode {
        bridge.requireCapability(PluginCapability.SESSION_TREE)
        return delegate.inspect(sessionId)
    }

    override suspend fun listChildren(parentId: SessionId, includeClosed: Boolean, cursor: String?, limit: Int): ChildPage {
        bridge.requireCapability(PluginCapability.SESSION_TREE)
        return delegate.listChildren(parentId, includeClosed, cursor, limit)
    }

    override suspend fun closeSubtree(rootId: SessionId, reason: String): CloseResult {
        bridge.requireCapability(PluginCapability.SESSION_TREE)
        return delegate.closeSubtree(rootId, reason)
    }
}

/** Capability-enforcing, revocable [AgentSession] wrapper resolving opaque host-private admission tokens on turn start. */
internal class ScopedPluginAgentSession(
    private val delegate: AgentSession,
    private val bridge: AppServerPluginBridge,
) : AgentSession {
    override val id: SessionId get() = delegate.id

    override fun events(after: SessionCursor?): Flow<SessionEvent> {
        bridge.checkActive()
        return bridge.bindFlowToLifecycle(delegate.events(after))
    }

    override suspend fun snapshot(): SessionSnapshot {
        bridge.checkActive()
        return delegate.snapshot()
    }

    override suspend fun startTurn(input: TurnInput, options: TurnOptions, binding: TurnExecutionBinding?): TurnHandle =
        bridge.admitBoundTurn(delegate, input, options, binding)
}

/** Revocable [ScopedExtensions] wrapper blocking commits, reads, work queries, and active flows after uninstall. */
internal class ScopedPluginExtensions(
    private val delegate: ScopedExtensions,
    private val bridge: AppServerPluginBridge,
) : ScopedExtensions {
    override suspend fun commit(treeId: TreeId, batch: ExtensionBatch): CommitResult {
        bridge.requireCapability(PluginCapability.EXTENSION_STORAGE)
        // Ring-1 verifies ownership of each transition. Child creation can only enqueue.
        if (batch.work.any { it !is WorkMutation.Enqueue }) bridge.requireCapability(PluginCapability.WORK_TRANSITIONS)
        return delegate.commit(treeId, batch)
    }

    override suspend fun read(treeId: TreeId, stream: ExtensionStream, afterSeq: Long, limit: Int): ExtensionPage {
        bridge.requireCapability(PluginCapability.EXTENSION_STORAGE)
        return delegate.read(treeId, stream, afterSeq, limit)
    }

    override fun observe(treeId: TreeId, stream: ExtensionStream, afterSeq: Long): Flow<ExtensionRecord> {
        bridge.requireCapability(PluginCapability.EXTENSION_STORAGE)
        return bridge.bindFlowToLifecycle(delegate.observe(treeId, stream, afterSeq))
    }

    override suspend fun pendingWork(treeId: TreeId, targetStream: ExtensionStream?): List<DurableWork> {
        bridge.requireCapability(PluginCapability.EXTENSION_STORAGE)
        return delegate.pendingWork(treeId, targetStream)
    }

    override suspend fun listWork(treeId: TreeId, targetStream: ExtensionStream?, statuses: Set<WorkStatus>): List<DurableWork> {
        bridge.requireCapability(PluginCapability.EXTENSION_STORAGE)
        return delegate.listWork(treeId, targetStream, statuses)
    }
}

/** Revocable [ExecutionSupervisor] wrapper checking plugin installation validity on every supervision call. */
internal class ScopedPluginSupervisor(
    private val delegate: ExecutionSupervisor,
    private val bridge: AppServerPluginBridge,
) : ExecutionSupervisor {
    override suspend fun resources(sessionId: SessionId): ResourceSnapshot {
        bridge.requireCapability(PluginCapability.SUPERVISOR)
        return delegate.resources(sessionId)
    }

    override suspend fun requestInterrupt(sessionId: SessionId, reason: String): InterruptResult {
        bridge.requireCapability(PluginCapability.SUPERVISOR)
        return delegate.requestInterrupt(sessionId, reason)
    }

    override suspend fun interrupt(sessionId: SessionId, reason: String): InterruptResult {
        bridge.requireCapability(PluginCapability.SUPERVISOR)
        return delegate.interrupt(sessionId, reason)
    }

    override suspend fun cancelSubtree(sessionId: SessionId, reason: String): CancelResult {
        bridge.requireCapability(PluginCapability.SUPERVISOR)
        return delegate.cancelSubtree(sessionId, reason)
    }
}

/** Revocable [TurnOutcomeReader] wrapper checking plugin installation validity on every lookup. */
internal class ScopedPluginTurnOutcomeReader(
    private val delegate: TurnOutcomeReader,
    private val bridge: AppServerPluginBridge,
) : TurnOutcomeReader {
    override suspend fun resolveRequest(sessionId: SessionId, requestId: String): TurnLookup {
        bridge.requireAny(PluginCapability.SESSION_TREE, PluginCapability.TURN_EXECUTION)
        return delegate.resolveRequest(sessionId, requestId)
    }

    override suspend fun inspectTurn(sessionId: SessionId, turnId: TurnId): TurnLookup {
        bridge.requireAny(PluginCapability.SESSION_TREE, PluginCapability.TURN_EXECUTION)
        return delegate.inspectTurn(sessionId, turnId)
    }
}

/** Revocable [ExecutionJournal] wrapper checking plugin installation validity on reads and active observation flows. */
internal class ScopedPluginExecutionJournal(
    private val delegate: ExecutionJournal,
    private val bridge: AppServerPluginBridge,
) : ExecutionJournal {
    override suspend fun read(sessionId: SessionId, afterSeq: Long, limit: Int): JournalPage {
        bridge.requireAny(PluginCapability.SESSION_TREE, PluginCapability.TURN_EXECUTION)
        return delegate.read(sessionId, afterSeq, limit)
    }

    override fun observe(sessionId: SessionId, afterSeq: Long): Flow<JournalEntry> {
        bridge.requireAny(PluginCapability.SESSION_TREE, PluginCapability.TURN_EXECUTION)
        return bridge.bindFlowToLifecycle(delegate.observe(sessionId, afterSeq))
    }
}
