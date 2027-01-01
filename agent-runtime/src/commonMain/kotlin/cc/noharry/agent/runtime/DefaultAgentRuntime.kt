@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.runtime.session.DefaultAgentSession
import cc.noharry.agent.runtime.session.RecordRedactor
import cc.noharry.agent.runtime.session.RuntimeExecutionJournal
import cc.noharry.agent.runtime.session.RuntimeExecutionSupervisor
import cc.noharry.agent.runtime.session.RuntimeScopedExtensions
import cc.noharry.agent.runtime.session.RuntimeSessionTree
import cc.noharry.agent.runtime.session.SessionDirectory
import cc.noharry.agent.runtime.session.TreeCoordinator
import cc.noharry.agent.runtime.session.TreeLifecycleCoordinator
import cc.noharry.agent.runtime.tools.ProviderConcurrencyLimiter
import cc.noharry.agent.runtime.tools.ToolDispatcher
import cc.noharry.agent.runtime.turn.PromptAssembler
import cc.noharry.agent.runtime.turn.RepairReport
import cc.noharry.agent.runtime.turn.TurnEngine
import cc.noharry.agent.runtime.turn.TurnRepair
import cc.noharry.agent.session.AgentSession
import cc.noharry.agent.session.ExecutionJournal
import cc.noharry.agent.session.ExecutionSupervisor
import cc.noharry.agent.session.ExtensionContribution
import cc.noharry.agent.session.ScopedExtensions
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.SessionPage
import cc.noharry.agent.session.SessionQuery
import cc.noharry.agent.session.SessionTree
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnOutcomeReader
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.SessionStore
import cc.noharry.agent.store.StoredEvent
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.flow.Flow

/**
 * Pure-KMP coroutine-native Ring-1 agent runtime facade over `:agent-store` ([SessionStore]).
 *
 * Exposes ONLY domain-agnostic kernel primitives (`sessionTree`, `executionSupervisor`,
 * `turnOutcomes`, `executionJournal`, `scopedExtensions`, `ConsumptionReceipt`, `ToolAccess`).
 * Zero blocking primitives, zero SQLite/AndroidX/cinterop, zero multi-agent domain coupling.
 */
class DefaultAgentRuntime(
    val store: SessionStore,
    val config: RuntimeConfig,
) : AgentRuntime {
    private val runtimeScope = CoroutineScope(SupervisorJob() + config.dispatcher)
    private val providerLimiter = ProviderConcurrencyLimiter()
    internal val redactor: RecordRedactor = RecordRedactor()
    internal val coordinator: TreeCoordinator = TreeCoordinator(store, redactor, runtimeScope, config.holderHint, config.nowMillis)
    internal val directory: SessionDirectory = SessionDirectory(coordinator)
    internal val lifecycle: TreeLifecycleCoordinator = TreeLifecycleCoordinator(store)
    private val toolDispatcher = ToolDispatcher(config.toolProviders, providerLimiter, config.nowMillis)
    private val promptAssembler = PromptAssembler(
        config.systemInstructions, config.contextContributors, config.compactionStrategy,
        config.maxHistoryChars, config.maxContextContributorChars,
    )
    internal val turnEngine: TurnEngine = TurnEngine(
        coordinator, directory, lifecycle, config.modelClient, toolDispatcher, promptAssembler, runtimeScope,
        config.completionHooks, config.defaultApprovalPolicy, config.budget, providerLimiter,
        config.turnLifecycleHook, config.executionLimits.maxConcurrentChildTurns,
    )
    private val childCreationExtensions = RuntimeScopedExtensions(coordinator, emptySet(), rootAuthority = true)
    private val runtimeSessionTree = RuntimeSessionTree(
        coordinator = coordinator,
        directory = directory,
        extensions = childCreationExtensions,
        lifecycle = lifecycle,
        limits = config.executionLimits,
        sessionFactory = { sid, tid -> DefaultAgentSession(sid, tid, directory, coordinator, turnEngine) },
        interruptSession = { sid, reason -> turnEngine.interruptSession(sid, reason) },
    )
    private val runtimeJournal = RuntimeExecutionJournal(
        coordinator = coordinator,
        directory = directory,
        isTurnActive = turnEngine::isTurnActive,
        activeTurnForRequest = turnEngine::activeTurnIdForRequest,
    )
    private val runtimeSupervisor = RuntimeExecutionSupervisor(
        directory = directory,
        sessionTree = runtimeSessionTree,
        limits = config.executionLimits,
        treeTurnCounts = turnEngine::treeResourceCounts,
        requestInterruptSession = turnEngine::requestInterruptSession,
        interruptSession = turnEngine::interruptSession,
    )

    override val sessionTree: SessionTree get() = runtimeSessionTree
    override val executionSupervisor: ExecutionSupervisor get() = runtimeSupervisor
    override val turnOutcomes: TurnOutcomeReader get() = runtimeJournal
    override val executionJournal: ExecutionJournal get() = runtimeJournal

    override fun scopedExtensions(allowedNamespaces: Set<String>): ScopedExtensions =
        RuntimeScopedExtensions(coordinator, allowedNamespaces.toSet(), rootAuthority = false)

    override suspend fun createSession(options: SessionOptions): AgentSession {
        val summary = directory.createSession(options)
        val record = directory.resolveSummaryRecord(summary.id)
        return DefaultAgentSession(summary.id, record.treeId, directory, coordinator, turnEngine)
    }

    override suspend fun openSession(id: SessionId): AgentSession {
        val record = directory.resolveSummaryRecord(id)
        return DefaultAgentSession(record.sessionId, record.treeId, directory, coordinator, turnEngine)
    }

    override suspend fun openByAlias(alias: String): AgentSession {
        val summary = directory.openByAlias(alias)
        val record = directory.resolveSummaryRecord(summary.id)
        return DefaultAgentSession(record.sessionId, record.treeId, directory, coordinator, turnEngine)
    }

    override suspend fun listSessions(query: SessionQuery): SessionPage = directory.listSessions(query)

    override suspend fun forkSession(sourceId: SessionId, atTurnId: TurnId?, options: SessionOptions): AgentSession {
        val forked = directory.forkSession(sourceId, atTurnId, options)
        val record = directory.resolveSummaryRecord(forked.id)
        return DefaultAgentSession(record.sessionId, record.treeId, directory, coordinator, turnEngine)
    }

    override suspend fun deleteSession(id: SessionId, callerSessionId: SessionId?): Boolean =
        directory.deleteSession(
            id = id,
            callerSessionId = callerSessionId,
            onCascadeCancel = { targetId -> turnEngine.interruptSession(targetId, "Session deleted") },
            beforeDelete = { targetId -> config.turnLifecycleHook?.beforeDeleteSession(targetId) },
        )

    /** Atomically commits a Ring-2 [ExtensionContribution] (preserving `expectedHeadSeq` CAS) through the tree actor. */
    suspend fun contributeExtension(
        sessionId: SessionId,
        contribution: ExtensionContribution,
        expectedHeadSeq: Long? = contribution.expectedHeadSeq,
    ): CommitResult {
        val record = directory.resolveSummaryRecord(sessionId)
        return coordinator.contributeExtension(record.treeId, contribution, expectedHeadSeq)
    }

    /** Lossless lock-free replay and live observation of committed [StoredEvent]s keyed by `(treeId, streamId)`. */
    fun observeStream(treeId: TreeId, streamId: StreamId, afterSeq: Long = 0L): Flow<StoredEvent> =
        coordinator.observeStream(treeId, streamId, afterSeq)

    /** Runs owner-only crash takeover repair on [id] (`BC-2`), releasing the tree lease immediately afterward. */
    internal suspend fun repairSession(id: SessionId): RepairReport {
        val record = directory.resolveSummaryRecord(id)
        return coordinator.withTree(record.treeId) { pin ->
            TurnRepair.repairIfNeeded(record.treeId, record.sessionId, pin, coordinator)
        }
    }

    override suspend fun registerSecrets(explicitShortLiterals: Boolean, supplier: () -> Collection<String>): AutoCloseable =
        redactor.register(explicitShortLiterals, supplier)

    override fun redactText(text: String): String = redactor.redactHostView(text)

    override suspend fun shutdown() {
        try {
            turnEngine.interruptAll("Runtime shutdown")
        } finally {
            coordinator.quiesceAll()
            toolDispatcher.close()
            redactor.clearAll()
            runtimeScope.cancel()
        }
    }
}
