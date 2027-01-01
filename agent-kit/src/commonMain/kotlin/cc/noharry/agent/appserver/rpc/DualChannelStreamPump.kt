package cc.noharry.agent.appserver.rpc

import cc.noharry.agent.InputPart
import cc.noharry.agent.RespondResult
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.Usage
import cc.noharry.agent.appserver.protocol.ApprovalDecision
import cc.noharry.agent.appserver.protocol.ApprovalRequestParams
import cc.noharry.agent.appserver.protocol.ApprovalResolvedNotification
import cc.noharry.agent.appserver.protocol.ItemDeltaNotification
import cc.noharry.agent.appserver.protocol.ItemInvalidatedNotification
import cc.noharry.agent.appserver.protocol.ItemNotification
import cc.noharry.agent.appserver.protocol.QuestionAskedNotification
import cc.noharry.agent.appserver.protocol.ServerNotifications
import cc.noharry.agent.appserver.protocol.ServerRequests
import cc.noharry.agent.appserver.protocol.SessionItemDto
import cc.noharry.agent.appserver.protocol.SessionStatus as ProtocolSessionStatus
import cc.noharry.agent.appserver.protocol.SessionSummaryDto
import cc.noharry.agent.appserver.protocol.SessionSummaryUpdatedNotification
import cc.noharry.agent.appserver.protocol.SubagentEventNotification
import cc.noharry.agent.appserver.protocol.TurnCompletedNotification
import cc.noharry.agent.appserver.protocol.TurnFailedNotification
import cc.noharry.agent.appserver.protocol.TurnStartedNotification
import cc.noharry.agent.appserver.protocol.TurnStatus as ProtocolTurnStatus
import cc.noharry.agent.appserver.protocol.UsageDto
import cc.noharry.agent.appserver.protocol.UsageUpdatedNotification
import cc.noharry.agent.appserver.core.ServerConnectionSession
import cc.noharry.agent.appserver.plugin.HostExtensionBridge
import cc.noharry.agent.appserver.plugin.HostNotificationProjector
import cc.noharry.agent.session.AgentSession
import cc.noharry.agent.session.SessionApprovalScope
import cc.noharry.agent.session.SessionCursor
import cc.noharry.agent.session.SessionEvent
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionItem
import cc.noharry.agent.session.SessionStatus
import cc.noharry.agent.session.SessionSummary
import cc.noharry.agent.session.TurnEvent
import cc.noharry.agent.session.TurnHandle
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnResult
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext

internal sealed interface TerminalProbe {
    data class FreshTerminal(val terminalSeq: Long) : TerminalProbe
    data class Absent(val headSeq: Long) : TerminalProbe
    data object Uncertain : TerminalProbe
}

/**
 * Dual-channel streaming coordinator:
 * - **Channel A (Durable)**: lossless per-connection cursor replay + live durable `SessionEvent` tailing
 *   (advances cursor only after enqueue succeeds; emits `session/resyncRequired` and stops stalled collector on overflow).
 * - **Channel B (Provisional)**: bounded droppable `TurnHandle.events` (`item/delta` with real `turnId`, `item/invalidated`,
 *   `usage/updated`) + interactive-only `approval/request` routing isolated from client disconnects.
 */
internal class DualChannelStreamPump(
    private val scope: CoroutineScope,
    private val extensionBridge: HostExtensionBridge,
    private val connectionsProvider: suspend () -> List<ServerConnectionSession>,
    private val approvalProxyTargetsProvider: (suspend (SessionId) -> List<SessionId>)? = null,
    private val notificationProjectorsProvider: (suspend () -> List<HostNotificationProjector>)? = null,
) {
    private data class SubscriptionKey(val connectionId: String, val sessionId: SessionId)
    private data class ApprovalKey(val sessionId: SessionId, val approvalId: String)
    private data class PendingApprovalEntry(
        val sessionId: SessionId,
        val proxiedSessionId: SessionId?,
        val approval: SessionItem.Approval,
        val targetConnectionIds: MutableSet<String>,
        val requestJobs: MutableList<Job> = mutableListOf(),
    )

    private val mutex = Mutex()
    private val subscriptionJobs = LinkedHashMap<SubscriptionKey, Job>()
    private val pendingApprovals = LinkedHashMap<ApprovalKey, PendingApprovalEntry>()
    private val activeTurns = LinkedHashMap<SessionId, ArrayDeque<TurnHandle>>()

    /** Starts Channel A durable replay + live tail for [connection] on [session]. */
    suspend fun subscribe(connection: ServerConnectionSession, session: AgentSession, afterSeq: Long?) {
        val key = SubscriptionKey(connection.connectionId, session.id)
        connection.subscribe(session.id, SessionCursor(afterSeq ?: 0L))
        val job = scope.launch {
            try {
                session.events(afterSeq?.let(::SessionCursor)).collect { event ->
                    val ok = deliverDurableEvent(connection, event)
                    if (!ok) throw CancellationException("Durable queue overflow; resync emitted.")
                }
            } catch (_: CancellationException) {
                // Unsubscribe, disconnect, or durable overflow cancels only this collector, never active turns.
            } finally {
                withContext(NonCancellable) { mutex.withLock { if (subscriptionJobs[key]?.isCancelled == true) subscriptionJobs.remove(key) } }
            }
        }
        mutex.withLock { subscriptionJobs.put(key, job)?.cancel() }
    }

    suspend fun unsubscribe(connection: ServerConnectionSession, sessionId: SessionId) {
        val key = SubscriptionKey(connection.connectionId, sessionId)
        mutex.withLock { subscriptionJobs.remove(key)?.cancel() }
        connection.unsubscribe(sessionId)
    }

    suspend fun removeConnection(connectionId: String) {
        val toCancel = mutex.withLock {
            subscriptionJobs.keys.filter { it.connectionId == connectionId }.mapNotNull(subscriptionJobs::remove)
        }
        toCancel.forEach { it.cancel() }
    }

    /**
     * Attaches Channel B provisional streaming, approval routing, and replay-terminal delivery
     * to an admitted [TurnHandle] in strict FIFO order per session.
     */
    suspend fun attachTurn(
        sessionId: SessionId,
        handle: TurnHandle,
        preStartHeadSeq: Long = 0L,
        freshTerminalCheck: (suspend (SessionId, TurnId, Long) -> TerminalProbe)? = null,
    ) {
        val added = mutex.withLock {
            val queue = activeTurns.getOrPut(sessionId) { ArrayDeque() }
            if (queue.any { it === handle }) false else { queue.addLast(handle); true }
        }
        if (!added) return
        scope.launch {
            var observedTerminal: TurnEvent? = null
            try {
                handle.events.collect { event ->
                    if (event is TurnEvent.TurnCompleted || event is TurnEvent.TurnFailed) {
                        observedTerminal = event
                    } else {
                        dispatchProvisional(sessionId, handle.id, event)
                    }
                }
                val result = runCatching { handle.await() }.getOrNull()
                emitReplayTerminalIfNeeded(sessionId, handle.id, preStartHeadSeq, observedTerminal, result, freshTerminalCheck)
            } catch (_: CancellationException) {
                // Server shutdown.
            } finally {
                cleanupFinishedTurn(sessionId, handle)
            }
        }
    }

    suspend fun activeTurn(sessionId: SessionId, turnId: TurnId? = null): TurnHandle? = mutex.withLock {
        val queue = activeTurns[sessionId] ?: return@withLock null
        if (turnId != null) queue.firstOrNull { it.id == turnId } else queue.firstOrNull()
    }

    suspend fun interruptAllActiveTurns() {
        val handles = mutex.withLock { activeTurns.values.flatten() }
        handles.forEach { h -> runCatching { h.interrupt() } }
        handles.forEach { h -> runCatching { h.await() } }
    }

    private suspend fun cleanupFinishedTurn(sessionId: SessionId, handle: TurnHandle) {
        withContext(NonCancellable) {
            mutex.withLock {
                activeTurns[sessionId]?.let { q ->
                    q.removeAll { it === handle }
                    if (q.isEmpty()) activeTurns.remove(sessionId)
                }
                pendingApprovals.entries
                    .filter { it.key.sessionId == sessionId && it.value.approval.turnId == handle.id }
                    .map { it.key }
                    .forEach(pendingApprovals::remove)
            }
        }
    }

    private suspend fun emitReplayTerminalIfNeeded(
        sessionId: SessionId,
        turnId: TurnId,
        preStartHeadSeq: Long,
        observedTerminal: TurnEvent?,
        result: TurnResult?,
        freshTerminalCheck: (suspend (SessionId, TurnId, Long) -> TerminalProbe)?,
    ) {
        val check = freshTerminalCheck ?: return
        var probe = check(sessionId, turnId, preStartHeadSeq)
        if (probe is TerminalProbe.Uncertain) {
            kotlinx.coroutines.delay(25L)
            probe = check(sessionId, turnId, preStartHeadSeq)
        }
        val headSeq = when (probe) {
            is TerminalProbe.FreshTerminal -> return
            is TerminalProbe.Absent -> probe.headSeq
            TerminalProbe.Uncertain -> {
                broadcastDurable(sessionId) { conn -> conn.requestResync(sessionId, "TERMINAL_PROBE_UNCERTAIN"); true }
                return
            }
        }
        when (observedTerminal) {
            is TurnEvent.TurnFailed -> broadcastDurable(sessionId) { conn ->
                conn.deliverDurable(
                    ServerNotifications.TURN_FAILED,
                    TurnFailedNotification(sessionId.value, turnId.value, headSeq, observedTerminal.error.code, observedTerminal.error.message, observedTerminal.error.recoverable),
                    sessionId, headSeq,
                )
            }
            is TurnEvent.TurnCompleted -> broadcastDurable(sessionId) { conn ->
                val r = observedTerminal.result
                conn.deliverDurable(
                    ServerNotifications.TURN_COMPLETED,
                    TurnCompletedNotification(sessionId.value, r.turnId.value, headSeq, toTurnStatus(r.status), r.finalResponse, r.usage?.let(::toUsageDto)),
                    sessionId, headSeq,
                )
            }
            else -> emitTerminalFromResult(sessionId, turnId, headSeq, result)
        }
    }

    private suspend fun emitTerminalFromResult(sessionId: SessionId, turnId: TurnId, headSeq: Long, result: TurnResult?) {
        if (result == null) return
        val err = result.error
        if (result.status == TurnStatus.FAILED && err != null) {
            broadcastDurable(sessionId) { conn ->
                conn.deliverDurable(
                    ServerNotifications.TURN_FAILED,
                    TurnFailedNotification(sessionId.value, turnId.value, headSeq, err.code, err.message, err.recoverable),
                    sessionId, headSeq,
                )
            }
        } else {
            broadcastDurable(sessionId) { conn ->
                conn.deliverDurable(
                    ServerNotifications.TURN_COMPLETED,
                    TurnCompletedNotification(sessionId.value, result.turnId.value, headSeq, toTurnStatus(result.status), result.finalResponse, result.usage?.let(::toUsageDto)),
                    sessionId, headSeq,
                )
            }
        }
    }

    /** Resolves a pending [SessionItem.Approval] from an explicit `approval/respond` RPC or reverse request reply. */
    suspend fun resolveApproval(
        sessionId: SessionId,
        approvalId: String,
        decision: ApprovalDecision,
        decidedBy: String,
        reason: String? = null,
    ): Boolean {
        val entry = mutex.withLock {
            pendingApprovals.values.firstOrNull {
                it.approval.id.value == approvalId &&
                    (it.sessionId == sessionId || it.proxiedSessionId == sessionId) &&
                    (it.targetConnectionIds.isEmpty() || decidedBy in it.targetConnectionIds)
            }
        } ?: return false
        val approval = entry.approval
        val result = when (decision) {
            ApprovalDecision.APPROVE_ONCE -> approval.approve(SessionApprovalScope.ONCE)
            ApprovalDecision.APPROVE_SESSION -> approval.approve(SessionApprovalScope.SESSION)
            ApprovalDecision.DENY -> approval.deny(reason)
        }
        if (result == RespondResult.ACCEPTED) {
            val jobs = mutex.withLock {
                pendingApprovals.remove(ApprovalKey(entry.sessionId, approvalId))?.requestJobs?.toList().orEmpty()
            }
            jobs.forEach { it.cancel() }
            val notice = ApprovalResolvedNotification(entry.sessionId.value, approval.turnId.value, approvalId, decision, decidedBy)
            broadcastDurableToAny(listOfNotNull(entry.sessionId, entry.proxiedSessionId)) { conn ->
                conn.deliverDurable(ServerNotifications.APPROVAL_RESOLVED, notice)
            }
            return true
        }
        return false
    }

    /** Fails closed any pending approval whose last interactive target connection disconnected. */
    suspend fun onConnectionDisconnected(connectionId: String) {
        val orphaned = mutex.withLock {
            val toDeny = mutableListOf<PendingApprovalEntry>()
            val it = pendingApprovals.entries.iterator()
            while (it.hasNext()) {
                val entry = it.next().value
                if (entry.targetConnectionIds.remove(connectionId) && entry.targetConnectionIds.isEmpty()) {
                    toDeny += entry
                    it.remove()
                }
            }
            toDeny
        }
        orphaned.forEach { denyEntry(it, "INTERACTION_UNAVAILABLE: interactive subscriber disconnected") }
    }

    /** Cancels and denies any pending approvals belonging to [sessionId] (direct or proxied). */
    suspend fun cancelSessionApprovals(sessionId: SessionId, reason: String) {
        val removed = mutex.withLock {
            val toDeny = mutableListOf<PendingApprovalEntry>()
            val it = pendingApprovals.entries.iterator()
            while (it.hasNext()) {
                val entry = it.next().value
                if (entry.sessionId == sessionId || entry.proxiedSessionId == sessionId) {
                    toDeny += entry
                    it.remove()
                }
            }
            toDeny
        }
        removed.forEach { denyEntry(it, reason) }
    }

    /** Removes any stale pending approvals for a finished turn on [sessionId]. */
    suspend fun cancelTurnApprovals(sessionId: SessionId, turnId: TurnId, reason: String) {
        val removed = mutex.withLock {
            val toDeny = mutableListOf<PendingApprovalEntry>()
            val it = pendingApprovals.entries.iterator()
            while (it.hasNext()) {
                val entry = it.next().value
                if (entry.sessionId == sessionId && entry.approval.turnId == turnId) {
                    toDeny += entry
                    it.remove()
                }
            }
            toDeny
        }
        removed.forEach { denyEntry(it, reason) }
    }

    suspend fun shutdown() {
        val (jobs, pending) = mutex.withLock {
            val copyJobs = subscriptionJobs.values.toList()
            val copyPending = pendingApprovals.values.toList()
            subscriptionJobs.clear(); pendingApprovals.clear(); activeTurns.clear()
            copyJobs to copyPending
        }
        pending.forEach { entry ->
            entry.requestJobs.forEach { it.cancel() }
            runCatching { entry.approval.deny("Server shutting down") }
        }
        jobs.forEach { it.cancel() }
    }

    private suspend fun deliverDurableEvent(conn: ServerConnectionSession, event: SessionEvent): Boolean {
        notificationProjectorsProvider?.invoke()?.forEach { projector -> runCatching { projector.onSessionEvent(event) } }
        return when (event) {
            is SessionEvent.Extension -> extensionBridge.emitToConnection(conn, event)
            is SessionEvent.SummaryUpdated -> conn.deliverDurable(
                ServerNotifications.SESSION_SUMMARY_UPDATED,
                SessionSummaryUpdatedNotification(event.sessionId.value, event.cursor.seq, toSummaryDto(event.summary)),
                event.sessionId, event.cursor.seq,
            )
            is SessionEvent.SubagentSpawned -> conn.deliverDurable(
                ServerNotifications.SESSION_SUBAGENT_EVENT,
                SubagentEventNotification(event.sessionId.value, event.childSessionId.value, event.cursor.seq, "spawned", label = event.label),
                event.sessionId, event.cursor.seq,
            )
            is SessionEvent.SubagentSettled -> conn.deliverDurable(
                ServerNotifications.SESSION_SUBAGENT_EVENT,
                SubagentEventNotification(event.sessionId.value, event.childSessionId.value, event.cursor.seq, "settled", status = toTurnStatus(event.status)),
                event.sessionId, event.cursor.seq,
            )
            is SessionEvent.Turn -> deliverDurableTurnEvent(conn, event.sessionId, event.cursor.seq, event.event)
        }
    }

    private suspend fun deliverDurableTurnEvent(conn: ServerConnectionSession, sid: SessionId, seq: Long, ev: TurnEvent): Boolean = when (ev) {
        is TurnEvent.TurnStarted -> conn.deliverDurable(ServerNotifications.TURN_STARTED, TurnStartedNotification(sid.value, ev.turnId.value, seq), sid, seq)
        is TurnEvent.ItemStarted -> conn.deliverDurable(ServerNotifications.ITEM_STARTED, ItemNotification(sid.value, ev.item.turnId.value, seq, toItemDto(ev.item)), sid, seq)
        is TurnEvent.ItemCompleted -> conn.deliverDurable(ServerNotifications.ITEM_COMPLETED, ItemNotification(sid.value, ev.item.turnId.value, seq, toItemDto(ev.item)), sid, seq)
        is TurnEvent.TurnCompleted -> conn.deliverDurable(
            ServerNotifications.TURN_COMPLETED,
            TurnCompletedNotification(sid.value, ev.result.turnId.value, seq, toTurnStatus(ev.result.status), ev.result.finalResponse, ev.result.usage?.let(::toUsageDto)),
            sid, seq,
        )
        is TurnEvent.TurnFailed -> conn.deliverDurable(
            ServerNotifications.TURN_FAILED,
            TurnFailedNotification(sid.value, ev.turnId.value, seq, ev.error.code, ev.error.message, ev.error.recoverable),
            sid, seq,
        )
        else -> true
    }

    private suspend fun dispatchProvisional(sessionId: SessionId, turnId: TurnId, event: TurnEvent) {
        when (event) {
            is TurnEvent.ItemDelta -> broadcastProvisional(sessionId) { conn ->
                conn.tryNotifyProvisional(ServerNotifications.ITEM_DELTA, ItemDeltaNotification(sessionId.value, turnId.value, event.itemId.value, event.text, event.attemptId))
            }
            is TurnEvent.ItemUpdated -> broadcastProvisional(sessionId) { conn ->
                conn.tryNotifyProvisional(ServerNotifications.ITEM_UPDATED, ItemNotification(sessionId.value, event.item.turnId.value, 0L, toItemDto(event.item)))
            }
            is TurnEvent.OutputInvalidated -> broadcastProvisional(sessionId) { conn ->
                conn.tryNotifyProvisional(ServerNotifications.ITEM_INVALIDATED, ItemInvalidatedNotification(sessionId.value, event.turnId.value, event.attemptId, event.itemIds.map { it.value }, event.reason))
            }
            is TurnEvent.UsageUpdated -> broadcastProvisional(sessionId) { conn ->
                conn.tryNotifyProvisional(ServerNotifications.USAGE_UPDATED, UsageUpdatedNotification(sessionId.value, event.turnId.value, toUsageDto(event.usage)))
            }
            is TurnEvent.ItemStarted -> handleInteractiveItem(sessionId, event.item)
            else -> Unit
        }
    }

    private suspend fun handleInteractiveItem(sessionId: SessionId, item: SessionItem) {
        when (item) {
            is SessionItem.Approval -> routeApprovalToInteractiveSubscribers(sessionId, item)
            is SessionItem.Question -> broadcastDurable(sessionId) { conn ->
                conn.deliverDurable(
                    ServerNotifications.QUESTION_ASKED,
                    QuestionAskedNotification(sessionId.value, item.turnId.value, item.id.value, item.text, item.choices, item.async, item.expiresAtEpochMillis),
                )
            }
            else -> Unit
        }
    }

    private suspend fun routeApprovalToInteractiveSubscribers(sessionId: SessionId, approval: SessionItem.Approval) {
        val approvalId = approval.id.value
        val connections = connectionsProvider()
        val directTargets = connections.filter { it.isInteractiveSubscriber(sessionId) }
        val (interactiveTargets, proxiedSessionId) = if (directTargets.isNotEmpty()) {
            directTargets to null
        } else {
            findProxiedInteractiveTargets(sessionId, connections)
        }
        if (interactiveTargets.isEmpty()) {
            approval.deny("INTERACTION_UNAVAILABLE: no interactive subscriber for session '${sessionId.value}'")
            broadcastDurable(sessionId) { conn ->
                conn.deliverDurable(
                    ServerNotifications.APPROVAL_RESOLVED,
                    ApprovalResolvedNotification(sessionId.value, approval.turnId.value, approvalId, ApprovalDecision.DENY, "SYSTEM"),
                )
            }
            return
        }
        val targetIds = interactiveTargets.mapTo(linkedSetOf()) { it.connectionId }
        val entry = PendingApprovalEntry(sessionId, proxiedSessionId, approval, targetIds)
        val effectiveReason = formatApprovalReason(sessionId, approval.reason, proxied = proxiedSessionId != null)
        val req = ApprovalRequestParams(
            sessionId.value, approval.turnId.value, approvalId, approvalId,
            approval.tool, approval.arguments, approval.domain, effectiveReason, approval.alwaysAsk, approval.expiresAtEpochMillis,
        )
        mutex.withLock {
            pendingApprovals[ApprovalKey(sessionId, approvalId)] = entry
            for (conn in interactiveTargets) {
                entry.requestJobs += scope.launch {
                    val answer = runCatching { conn.requestClient(ServerRequests.APPROVAL_REQUEST, req) }.getOrNull()
                    val accepted = answer != null && answer.approvalId == approvalId &&
                        resolveApproval(sessionId, answer.approvalId, answer.decision, conn.connectionId, answer.reason)
                    if (!accepted) failApprovalTarget(sessionId, approvalId, conn.connectionId)
                }
            }
        }
    }

    private suspend fun failApprovalTarget(sessionId: SessionId, approvalId: String, connectionId: String) {
        val exhausted = mutex.withLock {
            val key = ApprovalKey(sessionId, approvalId)
            val entry = pendingApprovals[key] ?: return@withLock null
            entry.targetConnectionIds.remove(connectionId)
            if (entry.targetConnectionIds.isEmpty()) pendingApprovals.remove(key) else null
        }
        exhausted?.let { denyEntry(it, "INTERACTION_UNAVAILABLE: interactive approval delivery failed") }
    }

    private suspend fun denyEntry(entry: PendingApprovalEntry, reason: String) {
        entry.requestJobs.forEach { it.cancel() }
        val approval = entry.approval
        if (approval.deny(reason) == RespondResult.ACCEPTED) {
            val notice = ApprovalResolvedNotification(
                entry.sessionId.value, approval.turnId.value, approval.id.value, ApprovalDecision.DENY, "SYSTEM",
            )
            broadcastDurableToAny(listOfNotNull(entry.sessionId, entry.proxiedSessionId)) { conn ->
                conn.deliverDurable(ServerNotifications.APPROVAL_RESOLVED, notice)
            }
        }
    }

    private suspend fun findProxiedInteractiveTargets(
        sessionId: SessionId,
        connections: List<ServerConnectionSession>,
    ): Pair<List<ServerConnectionSession>, SessionId?> {
        val ancestors = approvalProxyTargetsProvider?.invoke(sessionId).orEmpty()
        for (ancestorId in ancestors) {
            val matches = connections.filter { it.isInteractiveSubscriber(ancestorId) }
            if (matches.isNotEmpty()) return matches to ancestorId
        }
        return emptyList<ServerConnectionSession>() to null
    }

    private fun formatApprovalReason(sessionId: SessionId, rawReason: String, proxied: Boolean): String {
        if (!proxied) return rawReason
        val prefix = "[subagent: ${sessionId.value}]"
        return if (rawReason.startsWith(prefix)) rawReason else "$prefix $rawReason"
    }

    private suspend fun broadcastProvisional(sessionId: SessionId, send: (ServerConnectionSession) -> Boolean) {
        for (conn in connectionsProvider()) if (conn.isSubscribed(sessionId)) send(conn)
    }

    private suspend fun broadcastDurable(sessionId: SessionId, send: suspend (ServerConnectionSession) -> Boolean) {
        for (conn in connectionsProvider()) if (conn.isSubscribed(sessionId)) send(conn)
    }

    private suspend fun broadcastDurableToAny(sessionIds: List<SessionId>, send: suspend (ServerConnectionSession) -> Boolean) {
        val uniqueSessions = sessionIds.distinct()
        for (conn in connectionsProvider()) {
            if (uniqueSessions.any { conn.isSubscribed(it) }) send(conn)
        }
    }

    companion object {
        fun toSummaryDto(s: SessionSummary): SessionSummaryDto = SessionSummaryDto(
            s.id.value, s.parentSessionId?.value, s.alias, s.workspaceId, s.title, s.userTitleSet, s.pinned,
            when (s.status) {
                SessionStatus.IDLE -> ProtocolSessionStatus.IDLE
                SessionStatus.RUNNING -> ProtocolSessionStatus.RUNNING
                SessionStatus.WAITING_FOR_APPROVAL -> ProtocolSessionStatus.WAITING_FOR_APPROVAL
                SessionStatus.WAITING_FOR_ANSWER -> ProtocolSessionStatus.WAITING_FOR_ANSWER
            },
            s.headSeq, s.createdAtEpochMillis, s.updatedAtEpochMillis,
        )

        fun toUsageDto(u: Usage): UsageDto = UsageDto(u.inputTokens, u.outputTokens, u.reasoningTokens, u.cacheReadTokens, u.cacheWriteTokens)

        fun toTurnStatus(s: TurnStatus): ProtocolTurnStatus = when (s) {
            TurnStatus.COMPLETED -> ProtocolTurnStatus.COMPLETED
            TurnStatus.WAITING_FOR_ANSWER -> ProtocolTurnStatus.WAITING_FOR_ANSWER
            TurnStatus.INTERRUPTED -> ProtocolTurnStatus.INTERRUPTED
            TurnStatus.FAILED -> ProtocolTurnStatus.FAILED
        }

        fun toItemDto(item: SessionItem): SessionItemDto = when (item) {
            is SessionItem.UserMessage -> SessionItemDto(item.id.value, item.turnId.value, if (item.steer) "user_steer" else "user_message", item.status.name, text = item.shown ?: item.input.filterIsInstance<InputPart.Text>().joinToString("\n") { it.text })
            is SessionItem.AgentMessage -> SessionItemDto(item.id.value, item.turnId.value, "agent_message", item.status.name, text = item.text)
            is SessionItem.Reasoning -> SessionItemDto(item.id.value, item.turnId.value, "reasoning", item.status.name, text = item.text)
            is SessionItem.ToolCall -> SessionItemDto(item.id.value, item.turnId.value, "tool_call", item.status.name, tool = item.tool, argumentsJson = item.arguments, output = item.output)
            is SessionItem.WebSearch -> SessionItemDto(item.id.value, item.turnId.value, "web_search", item.status.name, text = item.query)
            is SessionItem.FileChange -> SessionItemDto(item.id.value, item.turnId.value, "file_change", item.status.name, text = item.path, tool = item.tool)
            is SessionItem.Notice -> SessionItemDto(item.id.value, item.turnId.value, "notice", item.status.name, text = item.message)
            is SessionItem.Error -> SessionItemDto(item.id.value, item.turnId.value, "error", item.status.name, text = item.message, errorCode = item.code)
            is SessionItem.Approval -> SessionItemDto(item.id.value, item.turnId.value, "approval", item.status.name, text = item.reason, tool = item.tool, argumentsJson = item.arguments)
            is SessionItem.Question -> SessionItemDto(item.id.value, item.turnId.value, "question", item.status.name, text = item.text)
        }
    }
}
