@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.session

import cc.noharry.agent.ItemStatus
import cc.noharry.agent.TurnError
import cc.noharry.agent.session.ItemId
import cc.noharry.agent.session.SessionCursor
import cc.noharry.agent.session.SessionEvent
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionItem
import cc.noharry.agent.session.TurnEvent
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnResult
import cc.noharry.agent.store.PendingEvent
import cc.noharry.agent.store.StoredEvent
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.SummaryPatch
import cc.noharry.agent.store.WorkChange

/** Pure input-digest and stored-event replay/live projection helpers for [TreeCoordinator]. */
internal object TreeCommitHelpers {
    fun computeInputDigest(req: TreeCommitRequest): String {
        var h1 = 0xcbf29ce484222325uL
        var h2 = 0x84222325cbf29ce4uL
        fun mix(s: String) {
            for (c in s) {
                h1 = (h1 xor c.code.toULong()) * 0x100000001b3uL
                h2 = (h2 * 0x100000001b3uL) xor c.code.toULong()
            }
            h1 = (h1 xor 0xffuL) * 0x100000001b3uL
        }
        req.events.forEach { mix(it.streamId.value); mix(it.type); mix(it.payloadJson) }
        req.work.forEach { mixWork(it, ::mix) }
        req.objects.forEach { mix(it.streamId.value); mix(it.objectId.value); mix(it.mediaType) }
        req.summaryPatch?.let { mixSummary(it, ::mix) }
        return "${h1.toString(16).padStart(16, '0')}${h2.toString(16).padStart(16, '0')}"
    }

    fun isSynthesizedToolStart(d: KernelEvent.ToolStarted): Boolean =
        !d.acting && d.server == null && d.providerId == null && d.operationId == null

    fun isSynthesizedToolResult(d: KernelEvent.ToolResult): Boolean =
        d.providerId == null && d.operationId == null && d.commitStatus == "NOT_COMMITTED"

    fun synthesizedToolResultKey(stored: StoredEvent): Pair<TurnId, String>? {
        if (stored.type != EventTypes.TOOL_RESULT) return null
        val d = SessionEventCodec.decode(stored) as? KernelEvent.ToolResult ?: return null
        return if (isSynthesizedToolResult(d)) d.turnId to d.callId else null
    }

    fun projectToolCallStart(seq: Long, e: KernelEvent.ToolStarted, redactor: RecordRedactor): SessionItem.ToolCall =
        SessionItem.ToolCall(
            id = ItemId(seq.toString()), turnId = e.turnId, tool = redactor.redactHostView(e.tool), source = e.source,
            server = e.server?.let(redactor::redactHostView),
            arguments = redactor.redactHostView(e.argumentsJson), status = ItemStatus.IN_PROGRESS, approvedBy = e.approvedBy,
        )

    fun sameCommitSynthesizedToolKeys(events: List<PendingEvent>): Set<Pair<StreamId, String>> {
        val starts = hashSetOf<Pair<StreamId, String>>()
        val results = hashSetOf<Pair<StreamId, String>>()
        for (ev in events) {
            if (ev.type != EventTypes.TOOL_STARTED && ev.type != EventTypes.TOOL_RESULT) continue
            val synthetic = StoredEvent(ev.streamId, 1L, 1L, ev.turnId, ev.spanId, ev.type, ev.recordedAtEpochMillis, ev.payloadJson)
            when (val d = SessionEventCodec.decode(synthetic)) {
                is KernelEvent.ToolStarted -> if (isSynthesizedToolStart(d)) starts += (ev.streamId to d.callId)
                is KernelEvent.ToolResult -> results += (ev.streamId to d.callId)
                else -> Unit
            }
        }
        return starts.apply { retainAll(results) }
    }

    fun extractSynthesizedToolTurnEvents(
        events: List<PendingEvent>,
        endSeq: Long,
        redactor: RecordRedactor,
    ): List<TurnEvent> {
        val synthKeys = sameCommitSynthesizedToolKeys(events)
        if (synthKeys.isEmpty()) return emptyList()
        val starts = linkedMapOf<Pair<StreamId, String>, SessionItem.ToolCall>()
        val out = mutableListOf<TurnEvent>()
        events.forEachIndexed { idx, ev ->
            val seq = (endSeq - (events.size - 1 - idx)).coerceAtLeast(1L)
            val stored = StoredEvent(ev.streamId, seq, 1L, ev.turnId, ev.spanId, ev.type, ev.recordedAtEpochMillis, ev.payloadJson)
            toSynthesizedToolTurnEvent(stored, redactor, synthKeys, starts)?.let(out::add)
        }
        return out
    }

    fun trackMatchingSynthesizedStart(
        stored: StoredEvent,
        expectedKey: Pair<TurnId, String>,
        redactor: RecordRedactor,
        starts: MutableMap<Pair<TurnId, String>, SessionItem.ToolCall>,
    ) {
        if (stored.type != EventTypes.TOOL_STARTED) return
        val d = SessionEventCodec.decode(stored) as? KernelEvent.ToolStarted ?: return
        val key = d.turnId to d.callId
        if (key == expectedKey && isSynthesizedToolStart(d)) {
            starts[key] = projectToolCallStart(stored.seq, d, redactor)
        }
    }

    fun toLiveCommittedSessionEvent(
        sessionId: SessionId,
        stored: StoredEvent,
        redactor: RecordRedactor,
        sameCommitToolKeys: Set<Pair<StreamId, String>>,
        synthesizedStarts: MutableMap<Pair<StreamId, String>, SessionItem.ToolCall>,
    ): SessionEvent? {
        toSynthesizedToolTurnEvent(stored, redactor, sameCommitToolKeys, synthesizedStarts)?.let { turnEv ->
            return SessionEvent.Turn(sessionId, SessionCursor(stored.seq), stored.recordedAtEpochMillis, turnEv)
        }
        return toReplaySessionEvent(sessionId, stored, redactor, includeTurnLifecycle = false)
    }

    fun toReplaySessionEvent(
        sessionId: SessionId,
        stored: StoredEvent,
        redactor: RecordRedactor,
        includeTurnLifecycle: Boolean,
        replayStarts: MutableMap<Pair<TurnId, String>, SessionItem.ToolCall>? = null,
    ): SessionEvent? {
        val cursor = SessionCursor(stored.seq)
        val ts = stored.recordedAtEpochMillis
        return when (val d = SessionEventCodec.decode(stored)) {
            is KernelEvent.Extension -> SessionEvent.Extension(sessionId, cursor, ts, d.namespace, d.eventType, redactor.redactHostView(d.payloadJson))
            is KernelEvent.SubagentSpawned -> SessionEvent.SubagentSpawned(sessionId, cursor, ts, d.childSessionId, d.label?.let(redactor::redactHostView))
            is KernelEvent.SubagentSettled -> SessionEvent.SubagentSettled(sessionId, cursor, ts, d.childSessionId, d.status)
            is KernelEvent.ToolStarted -> if (replayStarts != null && isSynthesizedToolStart(d)) {
                val item = projectToolCallStart(stored.seq, d, redactor)
                replayStarts[d.turnId to d.callId] = item
                SessionEvent.Turn(sessionId, cursor, ts, TurnEvent.ItemStarted(item))
            } else null
            is KernelEvent.ToolResult -> if (replayStarts != null && isSynthesizedToolResult(d)) {
                replayStarts.remove(d.turnId to d.callId)?.let { started ->
                    val done = started.copy(output = redactor.redactHostView(d.output), status = d.status)
                    SessionEvent.Turn(sessionId, cursor, ts, TurnEvent.ItemCompleted(done))
                }
            } else null
            is KernelEvent.TurnStarted -> if (!includeTurnLifecycle) null else SessionEvent.Turn(sessionId, cursor, ts, TurnEvent.TurnStarted(sessionId, d.turnId))
            is KernelEvent.TurnFinished -> if (!includeTurnLifecycle) null else {
                val ev = if (d.errorCode != null) {
                    TurnEvent.TurnFailed(d.turnId, TurnError(d.errorCode, redactor.redactHostView(d.errorMessage ?: d.errorCode), d.recoverable))
                } else {
                    TurnEvent.TurnCompleted(TurnResult(d.turnId, d.status, redactor.redactHostView(d.finalResponse), emptyList(), d.usage))
                }
                SessionEvent.Turn(sessionId, cursor, ts, ev)
            }
            else -> null
        }
    }

    fun turnEventDedupKey(event: SessionEvent): String? {
        val ev = (event as? SessionEvent.Turn)?.event ?: return null
        return when (ev) {
            is TurnEvent.TurnStarted -> "TURN_STARTED:${ev.turnId.value}"
            is TurnEvent.ItemStarted -> "ITEM_STARTED:${ev.item.id.value}"
            is TurnEvent.ItemCompleted -> "ITEM_COMPLETED:${ev.item.id.value}"
            is TurnEvent.TurnCompleted -> "TURN_COMPLETED:${ev.result.turnId.value}"
            is TurnEvent.TurnFailed -> "TURN_FAILED:${ev.turnId.value}"
            else -> null
        }
    }

    private fun toSynthesizedToolTurnEvent(
        stored: StoredEvent,
        redactor: RecordRedactor,
        sameCommitToolKeys: Set<Pair<StreamId, String>>,
        synthesizedStarts: MutableMap<Pair<StreamId, String>, SessionItem.ToolCall>,
    ): TurnEvent? {
        if (sameCommitToolKeys.isEmpty() || (stored.type != EventTypes.TOOL_STARTED && stored.type != EventTypes.TOOL_RESULT)) return null
        return when (val d = SessionEventCodec.decode(stored)) {
            is KernelEvent.ToolStarted -> {
                val key = stored.streamId to d.callId
                if (key !in sameCommitToolKeys) return null
                val item = projectToolCallStart(stored.seq, d, redactor)
                synthesizedStarts[key] = item
                TurnEvent.ItemStarted(item)
            }
            is KernelEvent.ToolResult -> synthesizedStarts.remove(stored.streamId to d.callId)?.let { started ->
                TurnEvent.ItemCompleted(started.copy(output = redactor.redactHostView(d.output), status = d.status))
            }
            else -> null
        }
    }

    private fun mixWork(w: WorkChange, mix: (String) -> Unit) {
        mix(w.deliveryId.value)
        when (w) {
            is WorkChange.Enqueue -> { mix("enq"); mix(w.targetStreamId.value); mix(w.kind); mix(w.payloadJson) }
            is WorkChange.Claim -> { mix("clm"); mix(w.claimToken); mix(w.claimedBy) }
            is WorkChange.Consume -> { mix("con"); w.claimToken?.let(mix) }
            is WorkChange.Complete -> { mix("cmp"); w.claimToken?.let(mix) }
            is WorkChange.Cancel -> { mix("can"); w.reason?.let(mix) }
        }
    }

    private fun mixSummary(p: SummaryPatch, mix: (String) -> Unit) {
        p.sessionId?.value?.let(mix); p.alias?.let(mix); p.workspaceId?.let(mix)
        p.title?.let(mix); mix(p.titleIsUserSet.toString()); mix(p.clearTitle.toString()); p.pinned?.let { mix(it.toString()) }
        p.createdSessions.forEach { mix(it.sessionId.value); it.parentSessionId?.value?.let(mix); it.title?.let(mix) }
        p.additionalPatches.forEach { mixSummary(it, mix) }
    }
}
