@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    cc.noharry.agent.appserver.AppServerPluginApi::class,
)

package cc.noharry.agent.appserver.multiagent

import cc.noharry.agent.appserver.core.ConnectionCeiling
import cc.noharry.agent.appserver.core.TurnPermissionPolicy
import cc.noharry.agent.appserver.plugin.AppServerPlugin
import cc.noharry.agent.appserver.plugin.HostBackgroundLifecycleHook
import cc.noharry.agent.appserver.plugin.HostChildTurnBoundsResolver
import cc.noharry.agent.appserver.plugin.HostRecoveryHandler
import cc.noharry.agent.appserver.plugin.HostSessionAttachHook
import cc.noharry.agent.appserver.plugin.PluginCapability
import cc.noharry.agent.appserver.plugin.PluginRegistrar
import cc.noharry.agent.appserver.plugin.PluginRuntimeBridge
import cc.noharry.agent.appserver.protocol.AssignmentUpdatedNotification
import cc.noharry.agent.appserver.protocol.BoardMessageDto
import cc.noharry.agent.appserver.protocol.BoardTaskDto
import cc.noharry.agent.appserver.protocol.BoardUpdatedNotification
import cc.noharry.agent.appserver.protocol.ExperimentalAppServerApi
import cc.noharry.agent.appserver.protocol.ProtocolFeatures
import cc.noharry.agent.appserver.protocol.ServerNotifications
import cc.noharry.agent.appserver.protocol.SwarmMemberDto
import cc.noharry.agent.appserver.protocol.SwarmMemberStateDto
import cc.noharry.agent.appserver.protocol.SwarmRosterChangedNotification
import cc.noharry.agent.kit.board.BoardMemberState
import cc.noharry.agent.kit.board.BoardMessage
import cc.noharry.agent.kit.board.BoardNamespaces
import cc.noharry.agent.kit.board.BoardService
import cc.noharry.agent.kit.board.BoardSnapshot
import cc.noharry.agent.kit.board.BoardTask
import cc.noharry.agent.kit.execution.AssignmentRecord
import cc.noharry.agent.kit.execution.AssignmentResult
import cc.noharry.agent.kit.execution.AssignmentResultStatus
import cc.noharry.agent.kit.execution.AssignmentState
import cc.noharry.agent.kit.execution.ChildExecutionBindingFactory
import cc.noharry.agent.kit.execution.ChildExecutionService
import cc.noharry.agent.kit.execution.ExecutionConfig
import cc.noharry.agent.kit.execution.ExecutionEventListener
import cc.noharry.agent.kit.execution.ExecutionMode
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.subagent.SubagentToolProvider
import cc.noharry.agent.kit.swarm.BoardStreamObserver
import cc.noharry.agent.kit.swarm.SwarmConfig
import cc.noharry.agent.kit.swarm.SwarmCoordinator
import cc.noharry.agent.kit.swarm.SwarmEventListener
import cc.noharry.agent.kit.swarm.SwarmMemberStatus
import cc.noharry.agent.kit.swarm.SwarmStatusSnapshot
import cc.noharry.agent.kit.swarm.SwarmToolProvider
import cc.noharry.agent.kit.swarm.SwarmWakeBindingFactory
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionDurability
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.ScopedExtensions
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.StoredEvent
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * First-party pluggable multi-agent plugin composing Ring-2's unified [ChildExecutionService],
 * one-shot [SubagentToolProvider], persistent [SwarmCoordinator]/[BoardService]/[SwarmToolProvider],
 * dynamic `swarm` and `assignment` RPCs, and lossless Channel A notifications onto [cc.noharry.agent.appserver.core.AppServer]
 * solely via [PluginRegistrar] and [PluginRuntimeBridge].
 */
@ExperimentalAppServerApi
class MultiAgentPlugin(
    val config: MultiAgentPluginConfig = MultiAgentPluginConfig(),
) : AppServerPlugin {
    override val pluginId: String = PLUGIN_ID
    override val trustedPublisher: String = AppServerPlugin.FIRST_PARTY_PUBLISHER
    override val isSigned: Boolean = true
    override val requestedCapabilities: Set<PluginCapability> = REQUIRED_CAPABILITIES

    private data class AssignmentProgressKey(
        val attemptOrder: Long,
        val stateRank: Int,
        val updatedAt: Long,
        val activeAttemptId: String?,
        val resultAttemptId: String?,
        val resultStatus: AssignmentResultStatus?,
        val hasResultPayload: Boolean,
    )

    private val stateMutex = Mutex()
    private val attachedTrees = LinkedHashSet<TreeId>()
    private val migratedTrees = LinkedHashSet<TreeId>()
    private val inFlightAttaches = LinkedHashMap<TreeId, CompletableDeferred<Unit>>()
    private val inFlightMigrations = LinkedHashMap<TreeId, CompletableDeferred<Unit>>()
    private val boardPushMutexes = LinkedHashMap<TreeId, Mutex>()
    private val assignmentNotifyMutexes = LinkedHashMap<Pair<TreeId, String>, Mutex>()
    private val lastPushedBoardSeq = LinkedHashMap<TreeId, Long>()
    private val lastPushedTasks = LinkedHashMap<TreeId, MutableMap<String, BoardTask>>()
    private val lastPushedRoster = LinkedHashMap<TreeId, MutableMap<String, Pair<BoardMemberState, Long>>>()
    private val lastPushedAssignments = LinkedHashMap<Pair<TreeId, String>, AssignmentProgressKey>()
    private val lastMemberErrors = LinkedHashMap<Pair<TreeId, String>, String>()

    private lateinit var bridge: PluginRuntimeBridge
    internal lateinit var authBridge: MultiAgentAuthorizationBridge
        private set
    internal lateinit var boardExt: ScopedExtensions
        private set
    internal lateinit var swarmLaunchExt: ScopedExtensions
        private set
    private lateinit var rpcHandler: MultiAgentRpcHandler

    lateinit var executionService: ChildExecutionService
        private set
    lateinit var boardService: BoardService
        private set
    lateinit var swarmCoordinator: SwarmCoordinator
        private set
    lateinit var subagentToolProvider: SubagentToolProvider
        private set
    lateinit var swarmToolProvider: SwarmToolProvider
        private set

    override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) {
        bridge = runtimeBridge
        val rt = requireNotNull(runtimeBridge.scopedRuntime) { "MultiAgentPlugin requires host-granted scopedRuntime." }
        val scope = requireNotNull(runtimeBridge.serverScope) { "MultiAgentPlugin requires host serverScope." }
        authBridge = MultiAgentAuthorizationBridge(
            config = config, bridge = runtimeBridge,
            boardProvider = { boardService }, executionProvider = { executionService },
            swarmToolProviderRef = { swarmToolProvider },
            onMemberWakeError = { key, msg -> stateMutex.withLock { if (msg == null) lastMemberErrors.remove(key) else lastMemberErrors[key] = msg } },
        )
        boardExt = rt.scopedExtensions(setOf(BoardNamespaces.BOARD, BoardNamespaces.MAILBOX))
        swarmLaunchExt = rt.scopedExtensions(setOf(SwarmToolProvider.DEFAULT_PROVIDER_ID))
        boardService = BoardService(extensions = boardExt, clock = runtimeBridge.clock).also {
            it.beforeAccess = ::ensureLegacyBoardMigrated
        }
        val maxDepth = minOf(config.maxDepth, runtimeBridge.maxChildDepth.coerceIn(0, SwarmAuthorization.HARD_MAX_DEPTH))
        executionService = ChildExecutionService(
            runtime = rt, scope = scope,
            config = ExecutionConfig(maxDepth = maxDepth, maxConcurrentChildren = minOf(config.maxConcurrentChildren, runtimeBridge.maxConcurrentChildren)),
            bindingFactory = ChildExecutionBindingFactory { req -> authBridge.buildChildBinding(req) },
            listener = buildExecutionListener(),
            clock = runtimeBridge.clock,
            authorizationFactory = { tid, spec, pol -> authBridge.captureDurableChildAuthorizationJson(tid, spec, pol) },
        ).also { it.hostEnforcesPolicyInBinding = true }
        swarmCoordinator = SwarmCoordinator(
            runtime = rt, executionService = executionService, board = boardService, scope = scope,
            streamObserver = buildBoardStreamObserver(boardExt, boardService.streamId),
            config = SwarmConfig(
                maxActiveMembers = config.maxActiveMembers, maxDepth = maxDepth,
                stallTimeoutMillis = config.stallTimeoutMillis, hostProfileCeiling = authBridge.hostProfileCeiling(),
            ),
            wakeBindingFactory = SwarmWakeBindingFactory { ctx -> authBridge.buildWakeBinding(ctx) },
            workspaceProvisioner = config.workspaceProvisioner,
            listener = buildSwarmListener(),
            clock = runtimeBridge.clock,
        )
        subagentToolProvider = SubagentToolProvider(rt, executionService, hostCeiling = authBridge.hostProfileCeiling(), policyInterceptor = config.subagentPolicyInterceptor)
        swarmToolProvider = SwarmToolProvider(
            runtime = rt, coordinator = swarmCoordinator,
            authorizationProvider = { req -> authBridge.deriveAuthorizationForRequest(req).encodeJson() },
            profileLoader = config.swarmProfileLoader,
        )
        rpcHandler = MultiAgentRpcHandler(this, runtimeBridge)
        registerCapabilities(registrar)
    }

    private fun buildBoardStreamObserver(extensions: ScopedExtensions, logicalStreamName: String): BoardStreamObserver {
        val extStream = ExtensionStream(logicalStreamName)
        val physicalStream = StreamId("ext:$logicalStreamName")
        return BoardStreamObserver { tid, _, after ->
            extensions.observe(tid, extStream, after).map { r ->
                StoredEvent(physicalStream, r.seq, r.seq, r.turnId, r.spanId, "ext.${r.namespace}.${r.eventType}", r.recordedAtEpochMillis, r.payloadJson)
            }
        }
    }

    private fun registerCapabilities(registrar: PluginRegistrar) {
        if (config.enableSubagentTools) {
            registrar.addToolProvider(subagentToolProvider); registrar.addFeatureFlag("subagents")
        }
        if (config.enableSwarmTools) {
            registrar.addToolProvider(swarmToolProvider, autoApproveToolNames = SwarmToolProvider.INTERNAL_COORDINATION_TOOLS)
            registrar.addFeatureFlag("swarm")
        }
        registrar.addFeatureFlag(ProtocolFeatures.MULTIAGENT_ASSIGNMENTS_V1)
        registrar.addFeatureFlag(ProtocolFeatures.SWARM_LAUNCH_V1)
        rpcHandler.routes(pluginId).forEach(registrar::addExtensionRoute)
        registrar.addSessionAttachHook(HostSessionAttachHook { treeId, _ -> ensureTreeAttached(treeId) })
        registrar.addRecoveryHandler(HostRecoveryHandler { treeId -> recoverTree(treeId) })
        registrar.addChildTurnBoundsResolver(HostChildTurnBoundsResolver { treeId, sid -> authBridge.resolveDirectChildBounds(treeId, sid) })
        registrar.addBackgroundLifecycleHook(object : HostBackgroundLifecycleHook {
            override suspend fun prepareForBackground() { swarmCoordinator.suspendAll(); executionService.suspendAll() }
            override suspend fun resumeFromBackground() {
                val trees = stateMutex.withLock { attachedTrees.toList() }
                executionService.resumeAll(trees); swarmCoordinator.resumeAll(trees)
            }
        })
    }

    /** Derives a strictly monotonic durable [SwarmAuthorization] for a member spawned by [sessionId]. */
    suspend fun deriveSwarmAuthorization(
        treeId: TreeId,
        sessionId: SessionId,
        preset: AgentPreset,
        profileConstraint: SwarmProfileConstraint? = null,
        turnId: TurnId? = null,
    ): SwarmAuthorization = authBridge.deriveAuthorizationForCaller(treeId, sessionId, preset, profileConstraint, turnId)

    internal suspend fun deriveSwarmAuthorizationForRpc(
        treeId: TreeId,
        sessionId: SessionId,
        preset: AgentPreset,
        profileConstraint: SwarmProfileConstraint?,
        callerCeiling: ConnectionCeiling,
        callerTurnPolicy: TurnPermissionPolicy,
        deadlineEpochMillis: Long?,
    ): SwarmAuthorization = authBridge.deriveAuthorizationForCaller(
        treeId, sessionId, preset, profileConstraint, null, callerCeiling, callerTurnPolicy,
        deadlineEpochMillisOverride = deadlineEpochMillis,
    )

    /** Runs one-time legacy board migration + BC-2 crash recovery for Ring-2 assignments and Swarm board on [treeId]. */
    suspend fun recoverTree(treeId: TreeId) {
        ensureLegacyBoardMigrated(treeId)
        rpcHandler.launchManager.recoverCompensations(treeId)
        swarmCoordinator.recoverTree(treeId)
        stateMutex.withLock { attachedTrees += treeId }
    }

    internal suspend fun ensureTreeAttached(treeId: TreeId) {
        val (existing, mine) = stateMutex.withLock {
            if (treeId in attachedTrees) return
            inFlightAttaches[treeId]?.let { it to null }
                ?: CompletableDeferred<Unit>().also { inFlightAttaches[treeId] = it }.let { null to it }
        }
        if (existing != null) { existing.await(); return }
        val deferred = requireNotNull(mine)
        try {
            ensureLegacyBoardMigrated(treeId)
            rpcHandler.launchManager.recoverCompensations(treeId)
            val snap = boardService.snapshot(treeId)
            val hasActiveAssignment = executionService.snapshot(treeId).assignments.values.any {
                it.state == AssignmentState.CREATED || it.state == AssignmentState.RUNNING
            }
            if (snap.members.isNotEmpty() || snap.wakeReservations.isNotEmpty() || hasActiveAssignment) {
                swarmCoordinator.recoverTree(treeId)
            } else {
                swarmCoordinator.ensureObserver(treeId, snap.headSeq)
            }
            stateMutex.withLock { attachedTrees += treeId; inFlightAttaches.remove(treeId) }
            deferred.complete(Unit)
        } catch (err: Throwable) {
            stateMutex.withLock { inFlightAttaches.remove(treeId) }
            deferred.completeExceptionally(err)
            throw err
        }
    }

    /** Coalesced, marker-verified legacy stream migration invoked before every board read or write (including tools). */
    internal suspend fun ensureLegacyBoardMigrated(treeId: TreeId) {
        val (existing, mine) = stateMutex.withLock {
            if (treeId in migratedTrees) return
            inFlightMigrations[treeId]?.let { it to null }
                ?: CompletableDeferred<Unit>().also { inFlightMigrations[treeId] = it }.let { null to it }
        }
        if (existing != null) { existing.await(); return }
        val deferred = requireNotNull(mine)
        try {
            runLegacyBoardMigration(treeId)
            stateMutex.withLock { migratedTrees += treeId; inFlightMigrations.remove(treeId) }
            deferred.complete(Unit)
        } catch (err: Throwable) {
            stateMutex.withLock { inFlightMigrations.remove(treeId) }
            deferred.completeExceptionally(err)
            throw err
        }
    }

    private suspend fun runLegacyBoardMigration(treeId: TreeId) {
        val extStream = ExtensionStream(boardService.streamId)
        val existingHead = inspectExtensionHeadAndMarker(treeId, extStream)
        if (existingHead.second) return
        val legacyEvents = bridge.readLegacyExtensionStream(treeId, boardService.streamId, 0L)
        if (legacyEvents.isEmpty()) return
        val writes = buildLegacyMigrationWrites(extStream, legacyEvents)
        val marker = ExtensionWrite(extStream, BoardNamespaces.BOARD, EVENT_LEGACY_MIGRATED, """{"sourceCount":${writes.size},"lastLegacySeq":${legacyEvents.last().seq}}""")
        val res = boardExt.commit(
            treeId,
            ExtensionBatch(
                operationId = OperationId("board:migrate:${treeId.value}:v1:${legacyEvents.last().seq}"),
                events = writes + marker,
                expectedHeads = mapOf(extStream to existingHead.first),
                durability = ExtensionDurability.BARRIER,
            ),
        )
        when (res) {
            is CommitResult.Committed, is CommitResult.Duplicate -> boardService.evictCache(treeId)
            is CommitResult.Conflict -> {
                val after = inspectExtensionHeadAndMarker(treeId, extStream)
                check(after.second) { "Legacy board migration conflicted without durable migration marker for '${treeId.value}'." }
                boardService.evictCache(treeId)
            }
            else -> throw IllegalStateException("Legacy board migration failed for '${treeId.value}': $res")
        }
    }

    private suspend fun inspectExtensionHeadAndMarker(treeId: TreeId, stream: ExtensionStream): Pair<Long, Boolean> {
        var after = 0L; var hasMarker = false
        while (true) {
            val page = boardExt.read(treeId, stream, afterSeq = after, limit = 200)
            if (page.records.any { it.eventType == EVENT_LEGACY_MIGRATED }) hasMarker = true
            if (!page.hasMore || page.headSeq <= after) return page.headSeq to hasMarker
            after = page.headSeq
        }
    }

    private fun buildLegacyMigrationWrites(stream: ExtensionStream, legacy: List<cc.noharry.agent.store.StoredEvent>): List<ExtensionWrite> =
        legacy.mapNotNull { ev ->
            if (!ev.type.startsWith("ext.")) return@mapNotNull null
            val rest = ev.type.removePrefix("ext.")
            val ns = rest.substringBefore('.')
            val eventType = rest.substringAfter('.', "")
            if (ns !in setOf(BoardNamespaces.BOARD, BoardNamespaces.MAILBOX) || eventType.isEmpty()) return@mapNotNull null
            ExtensionWrite(stream, ns, eventType, ev.payloadJson, ev.turnId, ev.spanId)
        }

    override suspend fun onShutdown() {
        if (::swarmCoordinator.isInitialized) swarmCoordinator.shutdown()
        if (::executionService.isInitialized) executionService.shutdown()
        val (pendingA, pendingM) = stateMutex.withLock {
            attachedTrees.clear(); migratedTrees.clear(); lastPushedBoardSeq.clear(); lastPushedTasks.clear()
            lastPushedRoster.clear(); lastPushedAssignments.clear(); lastMemberErrors.clear()
            boardPushMutexes.clear(); assignmentNotifyMutexes.clear()
            val a = inFlightAttaches.values.toList().also { inFlightAttaches.clear() }
            val m = inFlightMigrations.values.toList().also { inFlightMigrations.clear() }
            a to m
        }
        pendingA.forEach { it.cancel() }; pendingM.forEach { it.cancel() }
    }

    private fun buildExecutionListener(): ExecutionEventListener = object : ExecutionEventListener {
        override suspend fun onAssignmentUpdated(treeId: TreeId, record: AssignmentRecord) {
            // Settlement emits via onResultSettled with the authoritative AssignmentResult; skip duplicate result-less update.
            if (record.state == AssignmentState.SETTLED && record.latestResult != null) return
            pushAssignmentUpdate(treeId, record, null)
        }
        override suspend fun onResultSettled(treeId: TreeId, record: AssignmentRecord, result: AssignmentResult) {
            pushAssignmentUpdate(treeId, record, result)
        }
    }

    private fun buildSwarmListener(): SwarmEventListener = object : SwarmEventListener {
        override suspend fun onBoardUpdated(treeId: TreeId, snapshot: BoardSnapshot) { pushBoardUpdate(treeId, snapshot) }
        override suspend fun onRosterChanged(treeId: TreeId, status: SwarmStatusSnapshot) {
            if (status.members.isNotEmpty()) runCatching { config.onSwarmActivityStarted?.invoke(treeId) }
            pushRosterChanges(treeId)
        }
    }

    private suspend fun pushAssignmentUpdate(treeId: TreeId, record: AssignmentRecord, result: AssignmentResult?) {
        if (!::rpcHandler.isInitialized) return
        val key = treeId to record.assignmentId
        val lock = stateMutex.withLock { assignmentNotifyMutexes.getOrPut(key) { Mutex() } }
        lock.withLock {
            val effResult = result ?: record.latestResult
            val next = AssignmentProgressKey(
                attemptOrder = parseAttemptOrder(record.activeAttemptId ?: effResult?.attemptId),
                stateRank = stateRank(record.state), updatedAt = record.updatedAtEpochMillis,
                activeAttemptId = record.activeAttemptId, resultAttemptId = effResult?.attemptId,
                resultStatus = effResult?.status, hasResultPayload = result != null,
            )
            val prev = stateMutex.withLock { lastPushedAssignments[key] }
            if (prev != null && isRegressiveOrDuplicate(prev, next)) return
            val dto = rpcHandler.toAssignmentDto(record)
            val resDto = result?.let { rpcHandler.toAssignmentResultDto(it) }
            val notice = AssignmentUpdatedNotification(record.parentSessionId, treeId.value, dto, resDto)
            val targets = setOf(SessionId(treeId.value), SessionId(record.parentSessionId), SessionId(record.childSessionId))
            val delivered = runCatching {
                bridge.deliverNotification(targets, ServerNotifications.ASSIGNMENT_UPDATED, notice, "assignment:${record.assignmentId}")
            }.getOrDefault(false)
            if (delivered) stateMutex.withLock { lastPushedAssignments[key] = next }
        }
    }

    private fun parseAttemptOrder(attemptId: String?): Long =
        attemptId?.dropWhile { !it.isDigit() }?.takeWhile { it.isDigit() }?.toLongOrNull() ?: 0L

    private fun stateRank(state: AssignmentState): Int = when (state) {
        AssignmentState.CREATED -> 0; AssignmentState.RUNNING -> 1; AssignmentState.SETTLED -> 2
        AssignmentState.CONSUMED -> 3; AssignmentState.CANCELLED -> 4
    }

    private fun isRegressiveOrDuplicate(prev: AssignmentProgressKey, next: AssignmentProgressKey): Boolean {
        if (prev == next) return true
        if (next.stateRank == 4 && prev.stateRank < 4) return false // CANCELLED always supersedes
        if (prev.stateRank == 4 && next.stateRank < 4) return true
        if (next.attemptOrder < prev.attemptOrder) return true
        if (next.attemptOrder == prev.attemptOrder) {
            if (next.stateRank < prev.stateRank) return true
            if (next.stateRank == prev.stateRank && prev.hasResultPayload && !next.hasResultPayload) return true
        }
        return false
    }

    private suspend fun pushBoardUpdate(treeId: TreeId, snapshot: BoardSnapshot) {
        val lock = stateMutex.withLock { boardPushMutexes.getOrPut(treeId) { Mutex() } }
        lock.withLock {
            val (prevSeq, prevTasks) = stateMutex.withLock {
                (lastPushedBoardSeq[treeId] ?: 0L) to lastPushedTasks[treeId].orEmpty().toMap()
            }
            val pendingMsgs = snapshot.messages.filter { it.seq > prevSeq }.sortedBy { it.seq }
            val changedTasks = snapshot.tasks.values.filter { (prevTasks[it.taskId]?.version ?: -1L) < it.version }
            if (pendingMsgs.isEmpty() && changedTasks.isEmpty()) return
            var contiguousSeq = prevSeq
            for (msg in pendingMsgs) {
                val targets = resolveVisibleTargetSessions(treeId, snapshot, msg)
                val notice = BoardUpdatedNotification(treeId.value, treeId.value, msg.seq, message = toMessageDto(msg))
                if (bridge.deliverNotification(targets, ServerNotifications.BOARD_UPDATED, notice, "messages:$treeId")) {
                    contiguousSeq = msg.seq
                } else {
                    break // Stop at first failed seq so subsequent messages cannot skip over it.
                }
            }
            val deliveredTasks = LinkedHashMap<String, BoardTask>()
            if (changedTasks.isNotEmpty()) {
                val targets = buildSet { add(SessionId(treeId.value)); snapshot.members.values.forEach { add(SessionId(it.sessionId)) } }
                for (task in changedTasks) {
                    val notice = BoardUpdatedNotification(treeId.value, treeId.value, snapshot.headSeq, task = toTaskDto(task))
                    if (bridge.deliverNotification(targets, ServerNotifications.BOARD_UPDATED, notice, "task:$treeId:${task.taskId}")) deliveredTasks[task.taskId] = task
                }
            }
            stateMutex.withLock {
                if (contiguousSeq > (lastPushedBoardSeq[treeId] ?: 0L)) lastPushedBoardSeq[treeId] = contiguousSeq
                if (deliveredTasks.isNotEmpty()) lastPushedTasks.getOrPut(treeId) { LinkedHashMap() }.putAll(deliveredTasks)
            }
        }
    }

    private suspend fun pushRosterChanges(treeId: TreeId) {
        val lock = stateMutex.withLock { boardPushMutexes.getOrPut(treeId) { Mutex() } }
        lock.withLock {
            // Callbacks can suspend and arrive out of order. Sample again under the publication lock.
            val status = swarmCoordinator.status(treeId)
            val prev = stateMutex.withLock { lastPushedRoster[treeId].orEmpty().toMap() }
            val changed = status.members.filter { member ->
                val prior = prev[member.memberId]
                prior == null || (member.generation >= prior.second && prior != (member.state to member.generation))
            }
            if (changed.isEmpty()) return
            val targets = buildSet { add(SessionId(treeId.value)); status.members.forEach { add(SessionId(it.sessionId)) } }
            val delivered = LinkedHashMap<String, Pair<BoardMemberState, Long>>()
            for (member in changed) {
                val notice = SwarmRosterChangedNotification(treeId.value, treeId.value, status.headSeq, toMemberDto(treeId, member), member.state.name.lowercase())
                if (bridge.deliverNotification(targets, ServerNotifications.SWARM_ROSTER_CHANGED, notice, "roster:$treeId:${member.memberId}")) {
                    delivered[member.memberId] = member.state to member.generation
                }
            }
            if (delivered.isNotEmpty()) {
                stateMutex.withLock { lastPushedRoster.getOrPut(treeId) { LinkedHashMap() }.putAll(delivered) }
            }
        }
    }

    private fun resolveVisibleTargetSessions(treeId: TreeId, snapshot: BoardSnapshot, msg: BoardMessage): Set<SessionId> {
        val directed = msg.directedTo ?: return buildSet {
            add(SessionId(treeId.value)); snapshot.members.values.forEach { add(SessionId(it.sessionId)) }
        }
        return buildSet {
            resolveParticipantSession(treeId, snapshot, msg.fromMemberId)?.let(::add)
            resolveParticipantSession(treeId, snapshot, directed)?.let(::add)
        }
    }

    /** Strictly resolves participants belonging to [treeId] only; never routes to arbitrary foreign SessionIds. */
    private fun resolveParticipantSession(treeId: TreeId, snapshot: BoardSnapshot, idOrName: String): SessionId? = when {
        idOrName == "coordinator" || idOrName == treeId.value -> SessionId(treeId.value)
        else -> snapshot.members[idOrName]?.sessionId?.let(::SessionId)
            ?: snapshot.memberByName(idOrName)?.sessionId?.let(::SessionId)
            ?: snapshot.memberBySessionId(idOrName)?.sessionId?.let(::SessionId)
    }

    internal suspend fun toMemberDto(treeId: TreeId, m: SwarmMemberStatus): SwarmMemberDto {
        val err = if (m.state == BoardMemberState.CLOSED) m.closeReason
        else stateMutex.withLock { lastMemberErrors[treeId to m.memberId] } ?: m.closeReason
        return SwarmMemberDto(
            memberId = m.memberId, name = m.name, preset = m.preset.name, sessionId = m.sessionId,
            workspaceId = m.workspaceId, state = toMemberStateDto(m.state), parkedSinceSeq = m.parkedSinceSeq,
            mentionsOnly = m.mentionsOnly, generation = m.generation, lastError = err?.let { bridge.redactHostText(it) },
        )
    }

    internal suspend fun toMessageDto(m: BoardMessage): BoardMessageDto = BoardMessageDto(
        seq = m.seq, fromMemberId = m.fromMemberId, fromName = m.fromName,
        mentions = m.mentions, broadcastAll = m.broadcastAll, directedTo = m.directedTo,
        body = bridge.redactHostText(m.body), createdAtEpochMillis = m.recordedAtEpochMillis,
    )

    internal suspend fun toTaskDto(t: BoardTask): BoardTaskDto = BoardTaskDto(
        taskId = t.taskId, title = bridge.redactHostText(t.title), status = t.status.name,
        ownerMemberId = t.assignee, summary = t.notes?.let { bridge.redactHostText(it) },
        updatedAtEpochMillis = t.updatedAtEpochMillis,
    )

    private fun toMemberStateDto(s: BoardMemberState): SwarmMemberStateDto = when (s) {
        BoardMemberState.REGISTERED -> SwarmMemberStateDto.REGISTERED; BoardMemberState.READY -> SwarmMemberStateDto.READY
        BoardMemberState.RUNNING -> SwarmMemberStateDto.RUNNING; BoardMemberState.PARKING -> SwarmMemberStateDto.PARKING
        BoardMemberState.PARKED -> SwarmMemberStateDto.PARKED; BoardMemberState.FAILED -> SwarmMemberStateDto.FAILED
        BoardMemberState.BLOCKED -> SwarmMemberStateDto.BLOCKED; BoardMemberState.CLOSING -> SwarmMemberStateDto.CLOSING
        BoardMemberState.CLOSED -> SwarmMemberStateDto.CLOSED
    }

    companion object {
        const val PLUGIN_ID: String = "multi-agent"
        private const val EVENT_LEGACY_MIGRATED: String = "legacy_migrated"
        val EXTENSION_NAMESPACES: Set<String> = setOf("execution", "board", "mailbox", "subagent", "swarm")
        val REQUIRED_CAPABILITIES: Set<PluginCapability> = setOf(
            PluginCapability.EXTENSION_STORAGE,
            PluginCapability.WORK_TRANSITIONS,
            PluginCapability.SESSION_TREE,
            PluginCapability.TURN_EXECUTION,
            PluginCapability.SUPERVISOR,
            PluginCapability.NOTIFICATIONS,
            PluginCapability.AUTO_APPROVE_TOOLS,
        )
    }
}
