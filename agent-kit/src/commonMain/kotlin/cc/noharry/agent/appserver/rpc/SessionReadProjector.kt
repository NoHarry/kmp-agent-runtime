@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.appserver.rpc

import cc.noharry.agent.TurnStatus
import cc.noharry.agent.appserver.protocol.SessionItemDto
import cc.noharry.agent.session.JournalEntry

/** Paginated, redacted projection result for `session/read`. */
internal data class ProjectedReadPage(
    val items: List<SessionItemDto>,
    val cursorSeq: Long,
    val hasMore: Boolean,
)

/**
 * Projects typed Ring-1 [JournalEntry] records from `ExecutionJournal` into canonical, redacted
 * [SessionItemDto] records for cursor-paged `session/read` with zero raw kernel event parsing.
 */
internal object SessionReadProjector {
    fun projectEntries(
        allEntries: List<JournalEntry>,
        afterSeq: Long?,
        beforeSeq: Long?,
        limit: Int,
        redact: (String) -> String,
    ): ProjectedReadPage {
        val filtered = allEntries.filter { entry ->
            (afterSeq == null || entry.seq > afterSeq) && (beforeSeq == null || entry.seq < beforeSeq)
        }
        val projected = filtered.mapNotNull { entry -> projectEntry(entry, redact)?.let { entry.seq to it } }
        val window = if (beforeSeq != null && afterSeq == null) projected.takeLast(limit) else projected.take(limit)
        val hasMore = projected.size > window.size
        val cursorSeq = when {
            hasMore -> window.lastOrNull()?.first ?: (afterSeq ?: 0L)
            else -> filtered.lastOrNull()?.seq ?: (afterSeq ?: 0L)
        }
        return ProjectedReadPage(items = window.map { it.second }, cursorSeq = cursorSeq, hasMore = hasMore)
    }

    internal fun projectEntry(entry: JournalEntry, redact: (String) -> String): SessionItemDto? = when (entry) {
        is JournalEntry.Extension -> projectExtension(entry, redact)
        is JournalEntry.TurnStarted -> SessionItemDto(
            "user-${entry.seq}", entry.turnId.value, "user_message", "COMPLETED",
            text = redact(entry.shown ?: entry.inputText), metadata = mapOf("seq" to entry.seq.toString()),
        )
        is JournalEntry.SteerReceived -> SessionItemDto(
            "steer-${entry.seq}", entry.turnId.value, "user_steer", "COMPLETED",
            text = redact(entry.shown ?: entry.text), metadata = mapOf("seq" to entry.seq.toString()),
        )
        is JournalEntry.AssistantMessage -> projectAssistantMessage(entry, redact)
        is JournalEntry.ToolStarted -> SessionItemDto(
            entry.callId.ifBlank { "tool-${entry.seq}" }, entry.turnId.value, "tool_call", "IN_PROGRESS",
            tool = entry.tool, argumentsJson = redact(entry.argumentsJson), metadata = mapOf("seq" to entry.seq.toString()),
        )
        is JournalEntry.ToolResult -> SessionItemDto(
            entry.callId.ifBlank { "tool-${entry.seq}" }, entry.turnId.value, "tool_call", entry.status.name,
            tool = entry.tool, output = redact(entry.output), errorCode = entry.errorCode,
            metadata = mapOf("seq" to entry.seq.toString()),
        )
        is JournalEntry.ApprovalAsked -> SessionItemDto(
            entry.approvalId.ifBlank { "appr-${entry.seq}" }, entry.turnId.value, "approval", "PENDING",
            text = redact(entry.reason), tool = entry.tool,
            argumentsJson = redact(entry.argumentsJson), metadata = mapOf("seq" to entry.seq.toString()),
        )
        is JournalEntry.QuestionAsked -> SessionItemDto(
            entry.questionId.ifBlank { "q-${entry.seq}" }, entry.turnId.value, "question", "PENDING",
            text = redact(entry.text), metadata = mapOf("seq" to entry.seq.toString()),
        )
        is JournalEntry.NoticeRecorded -> SessionItemDto(
            "notice-${entry.seq}", entry.turnId.value, "notice", "COMPLETED", text = redact(entry.message),
            metadata = mapOf("seq" to entry.seq.toString(), "kind" to entry.kind.name),
        )
        is JournalEntry.TurnFinished -> projectTurnFinished(entry, redact)
        else -> null
    }

    private fun projectExtension(entry: JournalEntry.Extension, redact: (String) -> String): SessionItemDto {
        val fullType = if (entry.namespace.isNotBlank()) "ext.${entry.namespace}.${entry.eventType}" else "ext.${entry.eventType}"
        return SessionItemDto(
            itemId = "ext-${entry.seq}", turnId = entry.turnId?.value.orEmpty(), kind = "extension", status = "COMPLETED",
            text = redact(entry.payloadJson), metadata = mapOf("seq" to entry.seq.toString(), "eventType" to fullType),
        )
    }

    private fun projectAssistantMessage(entry: JournalEntry.AssistantMessage, redact: (String) -> String): SessionItemDto {
        val meta = buildMap {
            put("seq", entry.seq.toString())
            put("phase", entry.phase.name)
            entry.reasoning?.takeIf { it.isNotEmpty() }?.let { put("reasoning", redact(it)) }
        }
        return SessionItemDto("msg-${entry.seq}", entry.turnId.value, "agent_message", "COMPLETED", text = redact(entry.text), metadata = meta)
    }

    private fun projectTurnFinished(entry: JournalEntry.TurnFinished, redact: (String) -> String): SessionItemDto {
        val status = entry.status.name
        val kind = if (entry.status == TurnStatus.FAILED || entry.errorCode != null) "turn_failed" else "turn_completed"
        val meta = buildMap {
            put("seq", entry.seq.toString())
            put("status", status)
            entry.errorMessage?.let { put("errorMessage", redact(it)) }
            put("recoverable", entry.recoverable.toString())
        }
        return SessionItemDto(
            itemId = "turn-${entry.seq}", turnId = entry.turnId.value, kind = kind, status = status,
            text = redact(entry.finalResponse), errorCode = entry.errorCode, metadata = meta,
        )
    }
}
