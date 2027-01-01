@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.trajectory

import cc.noharry.agent.NoticeKind
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.Usage
import cc.noharry.agent.kit.execution.AssignmentResultStatus
import cc.noharry.agent.kit.execution.AssignmentState
import cc.noharry.agent.kit.execution.ExecutionNamespaces
import cc.noharry.agent.kit.execution.ExecutionProjection
import cc.noharry.agent.kit.execution.readExecutionRecords
import cc.noharry.agent.kit.trajectory.TrajectoryParseHelpers.addUsage
import cc.noharry.agent.kit.trajectory.TrajectoryParseHelpers.extractShellCommand
import cc.noharry.agent.kit.trajectory.TrajectoryParseHelpers.parseObject
import cc.noharry.agent.kit.trajectory.TrajectoryParseHelpers.str
import cc.noharry.agent.kit.trajectory.TrajectoryParseHelpers.unionDuration
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.ExecutionJournal
import cc.noharry.agent.session.ExtensionRecord
import cc.noharry.agent.session.JournalEntry
import cc.noharry.agent.session.ScopedExtensions
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.SessionStore
import cc.noharry.agent.store.SessionSummaryRecord
import cc.noharry.agent.store.StoredEvent
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.emptyFlow

/**
 * Pure-KMP trajectory projector built over Ring-1's typed [ExecutionJournal] ([JournalEntry]).
 * Eliminates raw kernel event string parsing and direct SQLite queries across trajectory UIs and benchmark forensics.
 */
@ExperimentalAgentRuntimeApi
class TrajectoryProjector(
    private val previewMaxChars: Int = DEFAULT_PREVIEW_CHARS,
) {
    init { require(previewMaxChars > 0) { "previewMaxChars must be positive." } }

    suspend fun projectSession(
        store: SessionStore,
        treeId: TreeId,
        sessionId: SessionId,
        streamId: StreamId = StreamId.forSession(sessionId),
    ): TrajectorySessionView {
        val summary = store.getSummary(sessionId, includeDeleted = true)
        validateSource(treeId, streamId, sessionId, summary)
        val runtime = DefaultAgentRuntime(store, RuntimeConfig(modelClient = READ_ONLY_MODEL_CLIENT))
        return try {
            val extensions = runtime.scopedExtensions(setOf(ExecutionNamespaces.EXECUTION))
            projectJournal(runtime.executionJournal, treeId, sessionId, summary, streamId, extensions)
        } finally {
            runtime.shutdown()
        }
    }

    /** Projects directly from a live or host-provided Ring-1 [ExecutionJournal] without opening a [SessionStore]. */
    suspend fun projectJournal(
        journal: ExecutionJournal,
        treeId: TreeId,
        sessionId: SessionId,
        summary: SessionSummaryRecord? = null,
        streamId: StreamId = StreamId.forSession(sessionId),
    ): TrajectorySessionView {
        validateSource(treeId, streamId, sessionId, summary)
        return projectEntries(treeId, streamId, sessionId, readAllJournalEntries(journal, sessionId), summary)
    }

    /** Includes direct child assignments when the host also supplies the execution extension reader. */
    suspend fun projectJournal(
        journal: ExecutionJournal, treeId: TreeId, sessionId: SessionId,
        summary: SessionSummaryRecord? = null, streamId: StreamId = StreamId.forSession(sessionId),
        extensions: ScopedExtensions,
    ): TrajectorySessionView {
        validateSource(treeId, streamId, sessionId, summary)
        val entries = readAllJournalEntries(journal, sessionId)
        return fold(treeId, streamId, sessionId, entries, summary, extensions.readExecutionRecords(treeId))
    }

    private fun validateSource(
        treeId: TreeId,
        streamId: StreamId,
        sessionId: SessionId,
        summary: SessionSummaryRecord?,
    ) {
        val canonicalStream = StreamId.forSession(sessionId)
        require(streamId == canonicalStream) {
            "TrajectoryProjector only supports canonical session stream '${canonicalStream.value}', got '${streamId.value}'."
        }
        if (summary != null) {
            require(summary.sessionId == sessionId) {
                "Summary sessionId '${summary.sessionId.value}' does not match requested session '${sessionId.value}'."
            }
            require(summary.treeId == treeId) {
                "Session '${sessionId.value}' belongs to tree '${summary.treeId.value}', not '${treeId.value}'."
            }
        }
    }

    /** O(1) direct event lookup via [SessionStore.readEvent] for trajectory drill-down inspection. */
    suspend fun readEventDetail(
        store: SessionStore,
        treeId: TreeId,
        streamId: StreamId,
        seq: Long,
    ): StoredEvent? = store.readEvent(treeId, streamId, seq)

    fun projectEntries(
        treeId: TreeId,
        streamId: StreamId,
        sessionId: SessionId,
        entries: List<JournalEntry>,
        summary: SessionSummaryRecord? = null,
    ): TrajectorySessionView {
        validateSource(treeId, streamId, sessionId, summary)
        return fold(treeId, streamId, sessionId, entries, summary, emptyList())
    }

    private fun fold(
        treeId: TreeId, streamId: StreamId, sessionId: SessionId, entries: List<JournalEntry>,
        summary: SessionSummaryRecord?, execution: List<ExtensionRecord>,
    ): TrajectorySessionView {
        val sorted = entries.sortedBy { it.seq }
        val state = SessionFoldState(title = summary?.title, workspaceId = summary?.workspaceId)
        val children = applyAssignments(state, treeId, sessionId, execution)
        for (entry in sorted) {
            state.headSeq = maxOf(state.headSeq, entry.seq)
            state.updatedAt = maxOf(state.updatedAt ?: 0L, entry.recordedAtEpochMillis)
            if (state.createdAt == null) state.createdAt = entry.recordedAtEpochMillis
            if (entry !is JournalEntry.LegacySubagent || entry.childSessionId.value !in children) applyEntry(state, entry)
        }
        val turns = state.turns.values.map { it.toView() }
        val totalUsage = turns.fold(Usage()) { acc, t -> addUsage(acc, t.usage) }
        val subagents = TrajectorySubagentSummary(
            count = state.subagentSpawnedIds.size, completed = state.subagentCompleted,
            failed = state.subagentFailed, cancelled = state.subagentCancelled,
            totalInputTokens = state.subagentInputTokens, totalOutputTokens = state.subagentOutputTokens,
        )
        val compaction = TrajectoryCompactionSummary(
            checkpointCount = state.compactionCheckpointCount,
            modes = state.compactionModes.toMap(),
            totalBeforeChars = state.compactionBeforeChars,
            totalAfterChars = state.compactionAfterChars,
            summarizerInputTokens = state.compactionSummarizerInputTokens,
            summarizerOutputTokens = state.compactionSummarizerOutputTokens,
        )
        return TrajectorySessionView(
            treeId = treeId.value, streamId = streamId.value, sessionId = sessionId.value,
            title = state.title, workspaceId = state.workspaceId, headSeq = state.headSeq,
            totalEvents = sorted.size, turns = turns, totalUsage = totalUsage,
            extensionEventCounts = state.extensionCounts.toMap(),
            createdAtEpochMillis = summary?.createdAtEpochMillis?.takeIf { it > 0L } ?: state.createdAt,
            updatedAtEpochMillis = summary?.updatedAtEpochMillis?.takeIf { it > 0L } ?: state.updatedAt,
            modelId = state.modelId, modelProvider = state.modelProvider,
            subagents = subagents, compaction = compaction, forensics = buildForensics(state), toolUnionMillis = unionDuration(state.toolIntervals),
        )
    }

    private suspend fun readAllJournalEntries(journal: ExecutionJournal, sessionId: SessionId): List<JournalEntry> {
        val out = mutableListOf<JournalEntry>()
        var after = 0L
        while (true) {
            val page = journal.read(sessionId, afterSeq = after, limit = 500)
            out += page.entries
            if (!page.hasMore || page.nextAfterSeq <= after) break
            after = page.nextAfterSeq
        }
        return out
    }

    private fun applyEntry(state: SessionFoldState, entry: JournalEntry) {
        when (entry) {
            is JournalEntry.Extension -> {
                val key = if (entry.namespace.isNotBlank()) "${entry.namespace}.${entry.eventType}" else entry.eventType
                state.extensionCounts[key] = (state.extensionCounts[key] ?: 0) + 1
            }
            is JournalEntry.SessionCreated -> {
                if (state.title == null) state.title = entry.title
                if (state.workspaceId == null) state.workspaceId = entry.workspaceId
            }
            is JournalEntry.TurnStarted -> applyTurnStarted(state, entry)
            is JournalEntry.CompactionCheckpoint -> applyCompactionCheckpoint(state, entry)
            is JournalEntry.ModelRequestRecorded -> applyModelRequest(state, entry)
            is JournalEntry.AssistantMessage -> turnFor(state, entry).let { it.inToolBatch = false; it.assistantMessageCount += 1 }
            is JournalEntry.ToolStarted -> applyToolStarted(state, entry)
            is JournalEntry.ToolResult -> applyToolResult(state, entry)
            is JournalEntry.UsageRecorded -> applyUsage(state, entry)
            is JournalEntry.NoticeRecorded -> applyNotice(state, entry)
            is JournalEntry.TurnFinished -> applyTurnFinished(state, entry)
            is JournalEntry.TurnRepaired -> applyTurnRepaired(state, entry)
            is JournalEntry.LegacySubagent -> applyLegacySubagent(state, entry)
            else -> Unit
        }
    }

    private fun applyTurnStarted(state: SessionFoldState, entry: JournalEntry.TurnStarted) {
        val turn = state.getOrCreateTurn(entry.turnId.value, entry.seq, entry.recordedAtEpochMillis)
        turn.spanId = entry.spanId
        turn.inputPreview = preview(entry.inputText)
    }

    private fun applyCompactionCheckpoint(state: SessionFoldState, entry: JournalEntry.CompactionCheckpoint) {
        state.compactionCheckpointCount += 1
        state.compactionModes[entry.mode] = (state.compactionModes[entry.mode] ?: 0) + 1
        state.compactionBeforeChars += entry.beforeChars.coerceAtLeast(0)
        state.compactionAfterChars += entry.afterChars.coerceAtLeast(0)
        entry.summarizerUsage?.let { u ->
            state.compactionSummarizerInputTokens += u.inputTokens
            state.compactionSummarizerOutputTokens += u.outputTokens
        }
    }

    private fun applyModelRequest(state: SessionFoldState, entry: JournalEntry.ModelRequestRecorded) {
        val turn = turnFor(state, entry)
        turn.explicitModelRounds += 1
        val roundNum = entry.round
        val modelId = entry.modelId?.also { state.modelId = it }
        val providerId = entry.providerId?.also { state.modelProvider = it }
        val headerDigest = entry.headerDigest
        if (entry.compacted) { state.compactionCount += 1; turn.compactedRounds += roundNum }
        val prevDigest = state.lastHeaderDigest
        val headerChanged = prevDigest != null && headerDigest != null && prevDigest != headerDigest && !entry.compacted
        val prefixStatus = when {
            entry.compacted -> "COMPACTION_RESET"
            prevDigest == null && !state.seenAnyRound -> "FIRST"
            headerChanged -> "HEADER_CHANGED"
            else -> "APPEND_ONLY"
        }
        if (headerDigest != null) state.lastHeaderDigest = headerDigest
        state.seenAnyRound = true
        val round = MutableRound(
            turn.turnId, roundNum, entry.seq, modelId, providerId, headerDigest, entry.recordedAtEpochMillis,
            prefixStatus, headerChanged, entry.compacted, entry.beforeMessages, entry.afterMessages, entry.summaryChars,
        )
        turn.rounds += round
        turn.roundsByNum[roundNum] = round
    }

    private fun applyToolStarted(state: SessionFoldState, entry: JournalEntry.ToolStarted) {
        val turn = turnFor(state, entry)
        val rawName = entry.tool.ifBlank { "unknown" }
        val shortName = rawName.substringAfterLast("__")
        val argsRaw = entry.argumentsJson
        if (!turn.inToolBatch) { turn.toolBatchCount += 1; turn.inToolBatch = true }
        state.toolCounts[shortName] = (state.toolCounts[shortName] ?: 0) + 1
        if (entry.aliasRemapped > 0) state.aliasRemappedCalls += 1
        if (shortName == "search_tools") state.searchToolsCalls += 1 else if (rawName.startsWith("mcp__")) state.businessToolCalls += 1
        if (shortName == "poll_process") state.pollCalls += 1
        if (shortName in FOLLOWUP_PROCESS_TOOLS) parseObject(argsRaw)?.str("session_id")?.let { state.followedUpSessions += it }
        val isPhantom = shortName in FILE_READ_TOOLS && PHANTOM_RE.containsMatchIn(argsRaw)
        if (isPhantom) {
            state.phantomPaths += 1
            state.findings += TrajectoryForensicFinding("PHANTOM_PATH", entry.seq, "$shortName: ${argsRaw.take(100)}")
        }
        val isRedundantCd = shortName in SHELL_TOOL_NAMES && extractShellCommand(argsRaw)?.let { REDUNDANT_CD_RE.containsMatchIn(it) } == true
        if (isRedundantCd) state.redundantCd += 1
        val tool = MutableToolCall(entry.callId, rawName, entry.source.name, entry.seq, entry.recordedAtEpochMillis, preview(argsRaw), isPhantom, isRedundantCd)
        turn.tools.add(tool)
        turn.openToolByCallId[entry.callId] = tool
    }

    private fun applyToolResult(state: SessionFoldState, entry: JournalEntry.ToolResult) {
        val turn = turnFor(state, entry)
        turn.inToolBatch = false
        val rawName = entry.tool.ifBlank { "unknown" }
        val shortName = rawName.substringAfterLast("__")
        val output = entry.output
        val errorCode = entry.errorCode
        val tool = turn.openToolByCallId.remove(entry.callId)
            ?: MutableToolCall(entry.callId, rawName, "UNKNOWN", entry.seq, entry.recordedAtEpochMillis, "").also(turn.tools::add)
        tool.completedSeq = entry.seq; tool.completedAt = entry.recordedAtEpochMillis
        tool.status = entry.status.name; tool.errorCode = errorCode; tool.outputPreview = preview(output)
        if (entry.recordedAtEpochMillis >= tool.startedAt) state.toolIntervals += (tool.startedAt to entry.recordedAtEpochMillis)
        if (errorCode != null) state.errorClasses[errorCode] = (state.errorClasses[errorCode] ?: 0) + 1
        val outputErrCode = parseObject(output)?.str("code")
        val isSchemaErr = errorCode in SCHEMA_ERROR_CODES || outputErrCode in SCHEMA_ERROR_CODES ||
            "SCHEMA_VALIDATION_FAILED" in output
        if (isSchemaErr) {
            tool.schemaError = true; state.schemaErrors += 1
            if (outputErrCode != null && outputErrCode != errorCode) {
                state.errorClasses[outputErrCode] = (state.errorClasses[outputErrCode] ?: 0) + 1
            }
            state.findings += TrajectoryForensicFinding("SCHEMA_ERROR", entry.seq, output.take(140))
        }
        if (shortName in SHELL_TOOL_NAMES && (""""status":"running"""" in output || """"status": "running"""" in output)) {
            tool.earlyYield = true; state.earlyYields += 1
            parseObject(output)?.str("session_id")?.let { state.runningSessions += it }
        }
    }

    private fun applyUsage(state: SessionFoldState, entry: JournalEntry.UsageRecorded) {
        val turn = turnFor(state, entry)
        val usage = entry.usage
        if (entry.isTerminal) { turn.terminalUsage = usage; return }
        turn.nonTerminalUsageCount += 1
        turn.accumulatedUsage = addUsage(turn.accumulatedUsage, usage)
        val roundNum = entry.round ?: turn.nonTerminalUsageCount
        val round = turn.roundsByNum[roundNum] ?: MutableRound(
            turn.turnId, roundNum, entry.seq, entry.modelId, state.modelProvider, null, entry.recordedAtEpochMillis,
            if (!state.seenAnyRound) "FIRST" else "APPEND_ONLY", false, false, null, null, null,
        ).also { state.seenAnyRound = true; turn.rounds += it; turn.roundsByNum[roundNum] = it }
        round.completedAt = entry.recordedAtEpochMillis
        round.durationMillis = entry.durationMillis ?: (entry.recordedAtEpochMillis - round.startedAt).coerceAtLeast(0L)
        round.firstEventMillis = entry.firstEventMillis
        round.usage = usage; round.status = entry.status ?: "COMPLETED"
        entry.modelId?.let { round.modelId = it; state.modelId = it }
        if (round.prefixStatus == "APPEND_ONLY" && usage.inputTokens > 0) {
            round.prefixStatus = if (usage.cacheReadTokens > 0) "HIT" else "MISS"
        }
    }

    private fun applyNotice(state: SessionFoldState, entry: JournalEntry.NoticeRecorded) {
        state.loopNoticeCount += 1
        val kind = entry.kind.name
        state.noticeCountsByKind[kind] = (state.noticeCountsByKind[kind] ?: 0) + 1
        if (entry.kind == NoticeKind.RETRY) {
            state.retryCount += 1
            if (!entry.message.startsWith("Transient model failure (")) state.completionChallenges += 1
        }
        if (entry.kind == NoticeKind.BUDGET_LOW) state.budgetLowNotices += 1
        if (entry.kind == NoticeKind.COMPACTION) {
            val turn = turnFor(state, entry)
            if (turn.explicitModelRounds !in turn.compactedRounds) state.compactionCount += 1
        }
    }

    private fun applyAssignments(
        state: SessionFoldState, treeId: TreeId, parent: SessionId, records: List<ExtensionRecord>,
    ): Set<String> {
        // Count each child once, but include usage from every distinct settled attempt, including earlier wakes.
        val projection = ExecutionProjection.project(treeId, records) { assignment, result ->
            if (assignment.parentSessionId == parent.value) {
                state.subagentInputTokens += result.usage?.inputTokens ?: 0
                state.subagentOutputTokens += result.usage?.outputTokens ?: 0
            }
        }
        for (child in projection.forParent(parent)) {
            if (!state.subagentSpawnedIds.add(child.childSessionId)) continue
            if (child.state == AssignmentState.CANCELLED) {
                state.subagentCancelled++
            } else if (!child.isActive) {
                when (child.latestResult?.status) {
                    AssignmentResultStatus.SUCCEEDED -> state.subagentCompleted++
                    AssignmentResultStatus.INTERRUPTED, AssignmentResultStatus.CANCELLED -> state.subagentCancelled++
                    AssignmentResultStatus.FAILED, AssignmentResultStatus.MISSING_RESULT -> state.subagentFailed++
                    null -> Unit
                }
            }
        }
        return state.subagentSpawnedIds.toSet()
    }

    private fun applyLegacySubagent(state: SessionFoldState, entry: JournalEntry.LegacySubagent) {
        state.subagentSpawnedIds += entry.childSessionId.value
        if (entry.kind != "settled") return
        when (entry.status) {
            TurnStatus.COMPLETED -> state.subagentCompleted += 1
            TurnStatus.INTERRUPTED -> state.subagentCancelled += 1
            else -> state.subagentFailed += 1
        }
        entry.usage?.let { u ->
            state.subagentInputTokens += u.inputTokens; state.subagentOutputTokens += u.outputTokens
        }
    }

    private fun applyTurnRepaired(state: SessionFoldState, entry: JournalEntry.TurnRepaired) {
        val turn = turnFor(state, entry)
        turn.repaired = true
        for (callId in entry.repairedCallIds) {
            val open = turn.openToolByCallId.remove(callId) ?: continue
            open.status = "FAILED"; open.errorCode = "TOOL_OUTCOME_UNKNOWN"
            open.completedSeq = entry.seq; open.completedAt = entry.recordedAtEpochMillis
            state.errorClasses["TOOL_OUTCOME_UNKNOWN"] = (state.errorClasses["TOOL_OUTCOME_UNKNOWN"] ?: 0) + 1
        }
    }

    private fun applyTurnFinished(state: SessionFoldState, entry: JournalEntry.TurnFinished) {
        val turn = turnFor(state, entry)
        turn.finishedSeq = entry.seq; turn.finishedAt = entry.recordedAtEpochMillis
        turn.status = entry.status.name; turn.outcome = entry.outcome?.name
        turn.errorCode = entry.errorCode; turn.finalResponsePreview = preview(entry.finalResponse)
        entry.usage?.let { turn.terminalUsage = it }
        if (entry.unresolvedCodes.isNotEmpty()) turn.unresolvedCodes = entry.unresolvedCodes
        entry.errorCode?.let { code ->
            state.errorClasses[code] = (state.errorClasses[code] ?: 0) + 1
            if (code == "MODEL_LOOP_TIMEOUT" || code == "MODEL_LOOP_BUDGET_EXCEEDED") {
                state.findings += TrajectoryForensicFinding("BUDGET_KILLED_ACTIVE_WORK", entry.seq, "$code: ${entry.errorMessage.orEmpty()}")
            }
        }
    }

    private fun buildForensics(state: SessionFoldState): TrajectoryForensicsSummary {
        val unpolled = (state.runningSessions - state.followedUpSessions).size
        val findings = state.findings.toMutableList()
        if (state.pollCalls >= 8 || state.earlyYields >= 8) {
            findings += TrajectoryForensicFinding("EXCESSIVE_EARLY_YIELD_POLLING", 0L, "early_yields=${state.earlyYields}, poll_calls=${state.pollCalls}")
        }
        if (unpolled >= 3) {
            findings += TrajectoryForensicFinding("UNPOLLED_BACKGROUND_PROCESSES", 0L, "$unpolled background exec sessions never polled/killed")
        }
        return TrajectoryForensicsSummary(
            state.compactionCount, state.retryCount, state.loopNoticeCount, state.earlyYields, state.pollCalls,
            unpolled, state.schemaErrors, state.phantomPaths, state.redundantCd, state.searchToolsCalls,
            state.businessToolCalls, state.toolCounts.toMap(), state.errorClasses.toMap(), findings,
            state.noticeCountsByKind.toMap(), state.completionChallenges, state.budgetLowNotices, state.aliasRemappedCalls,
        )
    }

    private fun turnFor(state: SessionFoldState, entry: JournalEntry): MutableTurn =
        state.getOrCreateTurn(requireNotNull(entry.turnId).value, entry.seq, entry.recordedAtEpochMillis)

    private fun preview(raw: String): String {
        val flat = raw.replace('\n', ' ').trim()
        return if (flat.length <= previewMaxChars) flat else flat.substring(0, previewMaxChars)
    }

    companion object {
        const val DEFAULT_PREVIEW_CHARS: Int = 240
        private val SHELL_TOOL_NAMES = setOf("exec_command", "run_command", "shell", "bash")
        private val FOLLOWUP_PROCESS_TOOLS = setOf("poll_process", "write_stdin", "kill_process")
        private val FILE_READ_TOOLS = setOf("list_dir", "read_file", "grep", "glob")
        private val SCHEMA_ERROR_CODES = setOf("SCHEMA_VALIDATION_FAILED", "INVALID_ARGUMENT", "PATCH_SYNTAX_ERROR")
        private val PHANTOM_RE = Regex(""""(?:path|dir)"\s*:\s*"/(?:context|sessions|mcp|\.agents)(?:/|")""")
        private val REDUNDANT_CD_RE = Regex("""^\s*cd\s+(?:/workspace|/app|\.)(?:\s*&&|\s*;)""")
        private val READ_ONLY_MODEL_CLIENT = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = emptyFlow()
        }
    }
}
