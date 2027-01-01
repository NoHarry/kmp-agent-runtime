@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.session

import cc.noharry.agent.TurnError
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.runtime.turn.TurnAdmission
import cc.noharry.agent.session.CommittedTurnOutcome
import cc.noharry.agent.session.CompletionOrigin
import cc.noharry.agent.session.ExecutionJournal
import cc.noharry.agent.session.JournalEntry
import cc.noharry.agent.session.JournalPage
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnLookup
import cc.noharry.agent.session.TurnOutcomeReader
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.spi.reliability.RuntimeCompletionSummary
import cc.noharry.agent.store.StoredEvent
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map

/** Public Ring-1 implementation of [TurnOutcomeReader] and [ExecutionJournal] with zero raw `v2.*` leakage. */
internal class RuntimeExecutionJournal(
    private val coordinator: TreeCoordinator,
    private val directory: SessionDirectory,
    private val isTurnActive: suspend (SessionId, TurnId) -> Boolean,
    private val activeTurnForRequest: suspend (SessionId, String) -> TurnId?,
) : TurnOutcomeReader, ExecutionJournal {
    private val store get() = coordinator.store
    private val redactor get() = coordinator.redactor

    override suspend fun resolveRequest(sessionId: SessionId, requestId: String): TurnLookup {
        require(requestId.isNotBlank()) { "requestId must not be blank." }
        val record = directory.resolveSummaryRecord(sessionId)
        val liveBefore = activeTurnForRequest(sessionId, requestId)
        val decoded = loadDecoded(record.treeId, sessionId)
        val native = nativeEventsAfterFork(decoded)
        val exactMatch = native.firstOrNull { (_, ev) -> ev is KernelEvent.TurnStarted && ev.requestId == requestId }
            ?.second?.let { (it as KernelEvent.TurnStarted).turnId }
        val matchedTurnId = exactMatch ?: findLegacyRequestTurnId(native, requestId)
        if (matchedTurnId != null) return resolveTurnConsistent(record.treeId, sessionId, matchedTurnId, decoded)
        if (liveBefore != null) {
            return resolveAfterObservedLive(record.treeId, sessionId, requestId)
        }
        val liveAfter = activeTurnForRequest(sessionId, requestId)
        return if (liveAfter != null) TurnLookup.Running(liveAfter) else TurnLookup.NotStarted
    }

    override suspend fun inspectTurn(sessionId: SessionId, turnId: TurnId): TurnLookup {
        val record = directory.resolveSummaryRecord(sessionId)
        val decoded = loadDecoded(record.treeId, sessionId)
        return resolveTurnConsistent(record.treeId, sessionId, turnId, decoded)
    }

    override suspend fun read(sessionId: SessionId, afterSeq: Long, limit: Int): JournalPage {
        require(afterSeq >= 0L) { "afterSeq must not be negative." }
        val capped = limit.coerceIn(1, RuntimeScopedExtensions.MAX_PAGE_LIMIT)
        val record = directory.resolveSummaryRecord(sessionId)
        val raw = store.loadEvents(record.treeId, StreamId.forSession(sessionId), afterSeq = afterSeq, limit = capped + 1)
        val hasMore = raw.size > capped
        val slice = if (hasMore) raw.take(capped) else raw
        val repairedTurns = hashSetOf<TurnId>()
        val entries = slice.map { stored ->
            val decoded = SessionEventCodec.decode(stored)
            if (decoded is KernelEvent.TurnRepaired) repairedTurns += decoded.turnId
            toJournalEntry(stored, decoded, repairedTurns)
        }
        return JournalPage(entries, slice.lastOrNull()?.seq ?: afterSeq, hasMore)
    }

    override fun observe(sessionId: SessionId, afterSeq: Long): Flow<JournalEntry> {
        require(afterSeq >= 0L) { "afterSeq must not be negative." }
        return flow {
            val record = directory.resolveSummaryRecord(sessionId)
            val repairedTurns = hashSetOf<TurnId>()
            coordinator.observeStream(record.treeId, StreamId.forSession(sessionId), afterSeq)
                .map { stored ->
                    val decoded = SessionEventCodec.decode(stored)
                    if (decoded is KernelEvent.TurnRepaired) repairedTurns += decoded.turnId
                    toJournalEntry(stored, decoded, repairedTurns)
                }
                .collect { emit(it) }
        }
    }

    private suspend fun resolveAfterObservedLive(
        treeId: TreeId,
        sessionId: SessionId,
        requestId: String,
    ): TurnLookup {
        val reread = loadDecoded(treeId, sessionId)
        findExactRequestTurnId(reread, requestId)?.let { return resolveTurnConsistent(treeId, sessionId, it, reread) }
        val stillLive = activeTurnForRequest(sessionId, requestId)
        if (stillLive != null) return TurnLookup.Running(stillLive)
        // Final read strictly after observing queue exit guarantees visibility of turns that finished mid-lookup.
        val finalRead = loadDecoded(treeId, sessionId)
        val exactFinal = findExactRequestTurnId(finalRead, requestId) ?: return TurnLookup.NotStarted
        return resolveTurnConsistent(treeId, sessionId, exactFinal, finalRead)
    }

    private fun findExactRequestTurnId(decoded: List<Pair<StoredEvent, KernelEvent>>, requestId: String): TurnId? =
        nativeEventsAfterFork(decoded)
            .firstOrNull { (_, ev) -> ev is KernelEvent.TurnStarted && ev.requestId == requestId }
            ?.second?.let { (it as KernelEvent.TurnStarted).turnId }

    private suspend fun loadDecoded(treeId: TreeId, sessionId: SessionId): List<Pair<StoredEvent, KernelEvent>> =
        store.loadEvents(treeId, StreamId.forSession(sessionId)).map { it to SessionEventCodec.decode(it) }

    private suspend fun resolveTurnConsistent(
        treeId: TreeId,
        sessionId: SessionId,
        turnId: TurnId,
        initialDecoded: List<Pair<StoredEvent, KernelEvent>>,
    ): TurnLookup {
        findFinished(sessionId, turnId, initialDecoded)?.let { return TurnLookup.Finished(it) }
        if (isTurnActive(sessionId, turnId)) return TurnLookup.Running(turnId)
        // Re-read once to eliminate the race where a turn finished between initial read and active check.
        val reread = loadDecoded(treeId, sessionId)
        findFinished(sessionId, turnId, reread)?.let { return TurnLookup.Finished(it) }
        if (isTurnActive(sessionId, turnId)) return TurnLookup.Running(turnId)
        val started = reread.any { (_, ev) -> ev is KernelEvent.TurnStarted && ev.turnId == turnId }
        return if (started) {
            TurnLookup.Indeterminate(turnId, "Turn '${turnId.value}' has a start record without terminal outcome and is not active.")
        } else {
            TurnLookup.NotStarted
        }
    }

    private fun findFinished(
        sessionId: SessionId,
        turnId: TurnId,
        decoded: List<Pair<StoredEvent, KernelEvent>>,
    ): CommittedTurnOutcome? {
        val finishedPair = decoded.lastOrNull { (_, ev) -> ev is KernelEvent.TurnFinished && ev.turnId == turnId }
            ?: return null
        val (stored, ev) = finishedPair
        val fin = ev as KernelEvent.TurnFinished
        val repaired = decoded.any { (_, k) -> k is KernelEvent.TurnRepaired && k.turnId == turnId }
        val reqCounts = computeLegacyRequiredCounts(turnId, decoded.map { it.second })
        return toCommittedOutcome(sessionId, stored.seq, fin, repaired, reqCounts)
    }

    private fun nativeEventsAfterFork(
        decoded: List<Pair<StoredEvent, KernelEvent>>,
    ): List<Pair<StoredEvent, KernelEvent>> {
        val boundary = forkBoundarySeq(decoded)
        return if (boundary == 0L) decoded else decoded.filter { (st, _) -> st.seq > boundary }
    }

    private fun findLegacyRequestTurnId(
        decoded: List<Pair<StoredEvent, KernelEvent>>,
        requestId: String,
    ): TurnId? {
        val legacyId = TurnAdmission.legacyRequestTurnId(requestId)
        // Only claim a legacy turn when its TurnStarted explicitly had NO recorded requestId.
        val legacyStart = decoded.firstOrNull { (_, ev) ->
            ev is KernelEvent.TurnStarted && ev.turnId == legacyId && ev.requestId == null
        }
        return if (legacyStart != null) legacyId else null
    }

    private fun toCommittedOutcome(
        sessionId: SessionId,
        seq: Long,
        fin: KernelEvent.TurnFinished,
        repaired: Boolean,
        reqCounts: Pair<Int, Int> = 0 to 0,
    ): CommittedTurnOutcome {
        val err = fin.errorCode?.let { code ->
            TurnError(code, redactor.redactHostView(fin.errorMessage ?: code), fin.recoverable)
        }
        val summary = fin.outcome?.let { out ->
            val total = fin.requiredTotal ?: maxOf(reqCounts.first, fin.unresolvedCodes.size)
            val succeeded = (fin.requiredSucceeded ?: reqCounts.second).coerceAtMost(total)
            val unresolved = maxOf(total - succeeded, fin.unresolvedCodes.size)
            RuntimeCompletionSummary(
                outcome = out, requiredTotal = total, requiredSucceeded = succeeded,
                requiredUnresolved = unresolved, unresolvedCodes = fin.unresolvedCodes,
            )
        }
        val origin = fin.origin ?: inferLegacyOrigin(fin.status, repaired)
        return CommittedTurnOutcome(
            sessionId = sessionId, turnId = fin.turnId, status = fin.status,
            finalResponse = redactor.redactHostView(fin.finalResponse), error = err,
            usage = fin.usage, completion = summary, terminalSeq = seq, origin = origin,
        )
    }

    private fun inferLegacyOrigin(status: TurnStatus, repaired: Boolean): CompletionOrigin = when {
        repaired -> CompletionOrigin.CRASH_REPAIRED
        status == TurnStatus.COMPLETED -> CompletionOrigin.LEGACY_UNKNOWN
        status == TurnStatus.INTERRUPTED -> CompletionOrigin.INTERRUPTED
        else -> CompletionOrigin.FAILED
    }

    private fun toJournalEntry(stored: StoredEvent, e: KernelEvent, repairedTurns: Set<TurnId>): JournalEntry =
        toTurnJournalEntry(stored, e) ?: toLifecycleJournalEntry(stored, e, repairedTurns)

    private fun toTurnJournalEntry(s: StoredEvent, e: KernelEvent): JournalEntry? = when (e) {
        is KernelEvent.SessionCreated -> JournalEntry.SessionCreated(
            s.seq, s.turnId, s.recordedAtEpochMillis, e.parentSessionId, e.title?.let(redactor::redactHostView),
            e.workspaceId, e.scene, e.approvalPolicy, e.model,
        )
        is KernelEvent.SessionForked -> JournalEntry.SessionForked(
            s.seq, s.turnId, s.recordedAtEpochMillis, e.sourceSessionId, e.atTurnId,
        )
        is KernelEvent.TurnStarted -> JournalEntry.TurnStarted(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.spanId,
            redactor.redactHostView(e.inputText), e.shown?.let(redactor::redactHostView), e.requestId,
        )
        is KernelEvent.SteerReceived -> JournalEntry.SteerReceived(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.requestId,
            redactor.redactHostView(e.text), e.answering, e.shown?.let(redactor::redactHostView),
        )
        is KernelEvent.ModelRequestRecorded -> JournalEntry.ModelRequestRecorded(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.round, e.modelId, e.providerId, e.headerDigest,
            e.compacted, e.beforeMessages, e.afterMessages, e.summaryChars, e.compactionMode,
            e.beforeChars, e.afterChars, e.promptChars,
        )
        is KernelEvent.CompactionCheckpoint -> JournalEntry.CompactionCheckpoint(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.round, e.mode,
            redactor.redactHostView(e.messages.firstOrNull()?.content.orEmpty()),
            e.messages.size, e.summaryChars, e.beforeChars, e.afterChars, e.summarizerUsage,
        )
        is KernelEvent.AssistantMessage -> JournalEntry.AssistantMessage(
            s.seq, e.turnId, s.recordedAtEpochMillis, redactor.redactHostView(e.text),
            e.phase, e.reasoning?.let(redactor::redactHostView),
        )
        is KernelEvent.ToolStarted -> JournalEntry.ToolStarted(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.callId, redactor.redactHostView(e.tool),
            e.source, e.server?.let(redactor::redactHostView), redactor.redactHostView(e.argumentsJson),
            e.acting, e.providerId, e.operationId, e.requiredOnCall, e.approvedBy, e.aliasRemapped,
        )
        is KernelEvent.ToolResult -> JournalEntry.ToolResult(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.callId, redactor.redactHostView(e.tool),
            redactor.redactHostView(e.output), e.status, e.errorCode, e.commitStatus, e.providerId, e.operationId,
        )
        else -> null
    }

    private fun toLifecycleJournalEntry(s: StoredEvent, e: KernelEvent, repairedTurns: Set<TurnId>): JournalEntry = when (e) {
        is KernelEvent.ApprovalAsked -> JournalEntry.ApprovalAsked(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.approvalId, e.callId, redactor.redactHostView(e.tool),
            redactor.redactHostView(e.argumentsJson), e.domain, redactor.redactHostView(e.reason),
            e.alwaysAsk, e.expiresAtEpochMillis,
        )
        is KernelEvent.ApprovalDecided -> JournalEntry.ApprovalDecided(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.approvalId, e.state, e.scope, e.decidedBy,
            e.reason?.let(redactor::redactHostView),
        )
        is KernelEvent.QuestionAsked -> JournalEntry.QuestionAsked(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.questionId, redactor.redactHostView(e.text),
            e.choices.map(redactor::redactHostView), e.async, e.expiresAtEpochMillis,
        )
        is KernelEvent.QuestionAnswered -> JournalEntry.QuestionAnswered(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.questionId, redactor.redactHostView(e.answerText),
        )
        is KernelEvent.UsageRecorded -> JournalEntry.UsageRecorded(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.usage, e.isTerminal, e.round, e.durationMillis,
            e.firstEventMillis, e.modelId, e.status,
        )
        is KernelEvent.NoticeRecorded -> JournalEntry.NoticeRecorded(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.kind, redactor.redactHostView(e.message),
        )
        is KernelEvent.TurnFinished -> JournalEntry.TurnFinished(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.spanId, e.status, redactor.redactHostView(e.finalResponse),
            e.errorCode, e.errorMessage?.let(redactor::redactHostView), e.recoverable, e.usage, e.outcome,
            e.unresolvedCodes, e.origin ?: inferLegacyOrigin(e.status, e.turnId in repairedTurns),
        )
        is KernelEvent.TurnRepaired -> JournalEntry.TurnRepaired(
            s.seq, e.turnId, s.recordedAtEpochMillis, e.spanId, e.reason, e.repairedCallIds, e.repairedApprovalIds,
        )
        is KernelEvent.SessionClosed -> JournalEntry.SessionClosed(
            s.seq, s.turnId, s.recordedAtEpochMillis, redactor.redactHostView(e.reason),
        )
        is KernelEvent.Extension -> JournalEntry.Extension(
            s.seq, s.turnId, s.recordedAtEpochMillis, e.namespace, e.eventType,
            redactor.redactHostView(e.payloadJson), s.spanId,
        )
        is KernelEvent.SubagentSpawned -> JournalEntry.LegacySubagent(s.seq, s.turnId, s.recordedAtEpochMillis, "spawned", e.childSessionId, deliveryId = e.deliveryId.value, callId = e.callId, label = e.label)
        is KernelEvent.SubagentStalled -> JournalEntry.LegacySubagent(s.seq, s.turnId, s.recordedAtEpochMillis, "stalled", e.childSessionId, reportKey = e.reportKey, payload = redactor.redactHostView(e.hostSummary), deliveryId = e.deliveryId.value)
        is KernelEvent.SubagentSettled -> JournalEntry.LegacySubagent(s.seq, s.turnId, s.recordedAtEpochMillis, "settled", e.childSessionId, status = e.status, reportKey = e.reportKey, payload = redactor.redactHostView(e.hostSummary), deliveryId = e.deliveryId.value, usage = e.usage, errorMessage = e.errorMessage)
        is KernelEvent.SubagentDeliveryClaimed -> JournalEntry.LegacySubagent(s.seq, s.turnId, s.recordedAtEpochMillis, "claimed", e.childSessionId, reportKey = e.reportKey, callId = e.callId)
        is KernelEvent.SubagentDelivered -> JournalEntry.LegacySubagent(s.seq, s.turnId, s.recordedAtEpochMillis, "delivered", e.childSessionId, reportKey = e.reportKey, callId = e.callId)
        else -> JournalEntry.Unknown(s.seq, s.turnId, s.recordedAtEpochMillis, s.type)
    }
}

/** Reconstructs `(requiredTotal, requiredSucceeded)` for legacy pre-1.1 logs lacking persisted counts. */
internal fun computeLegacyRequiredCounts(turnId: TurnId, decoded: List<KernelEvent>): Pair<Int, Int> {
    val requiredOps = linkedSetOf<String>()
    val latestResult = hashMapOf<String, KernelEvent.ToolResult>()
    for (ev in decoded) {
        if (ev is KernelEvent.ToolStarted && ev.turnId == turnId && ev.requiredOnCall && ev.operationId != null) {
            requiredOps += ev.operationId
        } else if (ev is KernelEvent.ToolResult && ev.turnId == turnId && ev.operationId != null) {
            latestResult[ev.operationId] = ev
        }
    }
    val succeeded = requiredOps.count { opId ->
        val r = latestResult[opId]
        r != null && r.status == cc.noharry.agent.ItemStatus.COMPLETED &&
            (r.commitStatus == null || r.commitStatus == "COMMITTED" || r.commitStatus == "NO_CHANGE_REQUIRED")
    }
    return requiredOps.size to succeeded
}

/** Computes the inclusive sequence boundary of inherited pre-fork events (handles both 1.1+ and legacy 1.0.x forks). */
internal fun forkBoundarySeq(pairs: List<Pair<StoredEvent, KernelEvent>>): Long =
    pairs.mapNotNull { (st, ev) ->
        (ev as? KernelEvent.SessionForked)?.let { forked ->
            forked.inheritedThroughSeq
                ?: pairs.filter { (other, _) -> other.treeRevision <= st.treeRevision }.maxOfOrNull { it.first.seq }
                ?: st.seq
        }
    }.maxOrNull() ?: 0L
