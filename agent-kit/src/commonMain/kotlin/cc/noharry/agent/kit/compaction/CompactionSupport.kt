package cc.noharry.agent.kit.compaction

import cc.noharry.agent.kit.board.BoardSnapshot
import cc.noharry.agent.kit.coding.ExecutionEvidenceSnapshot
import cc.noharry.agent.session.CompactionRequest
import cc.noharry.agent.session.CompactionResult
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.spi.model.ModelMessage

/** Optional `.flog` pointer attached to pruned tool outputs or images in Layer 1 micro-pruning. */
@ExperimentalAgentRuntimeApi
data class FlogMessageRef(
    val eventSeq: Long,
    val objectId: String? = null,
) {
    fun formatTag(): String = buildString {
        append("eventSeq=").append(eventSeq)
        objectId?.takeIf { it.isNotBlank() }?.let { append(", objectId=").append(it) }
    }
}

/** Optional Layer 3 provider-native remote compaction hook (falls back to Layer 2 on error or invalid pairs). */
@ExperimentalAgentRuntimeApi
fun interface RemoteCompactionProvider {
    suspend fun compact(request: CompactionRequest, structuredContext: String): CompactionResult?
}

/** Tuning parameters for [TieredCompactionStrategy] across Layers 1, 2, and 3. */
@ExperimentalAgentRuntimeApi
data class TieredCompactionConfig(
    val microPruneOutputChars: Int = 2_000,
    val microPruneHeadChars: Int = 240,
    val microPruneTailChars: Int = 160,
    val maxRetainedImages: Int = 3,
    val retainedTailGroups: Int = 4,
    val maxSummaryUtf8Bytes: Int = 16_384,
    val previewChars: Int = 400,
    val imageCharEstimate: Int = 1_200,
    val preferRemoteWhenAvailable: Boolean = false,
    val layer1TargetRatio: Double = 0.90,
    val microPruneMinReductionRatio: Double = 0.35,
    val targetBudgetRatio: Double = 0.65,
    val enableLlmSummary: Boolean = true,
    val llmSummaryTimeoutMillis: Long = 120_000L,
    val llmMaxInputChars: Int = 64_000,
    val maxConsecutiveLlmFailures: Int = 3,
) {
    init {
        require(microPruneOutputChars > 0) { "microPruneOutputChars must be positive." }
        require(microPruneHeadChars >= 0) { "microPruneHeadChars must not be negative." }
        require(microPruneTailChars >= 0) { "microPruneTailChars must not be negative." }
        require(maxRetainedImages >= 0) { "maxRetainedImages must not be negative." }
        require(retainedTailGroups >= 1) { "retainedTailGroups must be >= 1." }
        require(maxSummaryUtf8Bytes >= 256) { "maxSummaryUtf8Bytes must be >= 256." }
        require(layer1TargetRatio in 0.2..1.0) { "layer1TargetRatio must be in 0.2..1.0." }
        require(microPruneMinReductionRatio in 0.0..0.9) { "microPruneMinReductionRatio must be in 0.0..0.9." }
        require(targetBudgetRatio in 0.2..1.0) { "targetBudgetRatio must be in 0.2..1.0." }
        require(llmSummaryTimeoutMillis > 0L) { "llmSummaryTimeoutMillis must be positive." }
        require(llmMaxInputChars >= 2_000) { "llmMaxInputChars must be >= 2000." }
        require(maxConsecutiveLlmFailures >= 1) { "maxConsecutiveLlmFailures must be >= 1." }
    }
}

/** Pure-KMP protocol-grouping, UTF-8/surrogate safety, and structured V2 summary helpers. */
internal object CompactionSupport {
    const val COMPACTION_SUMMARY_HEADER: String = "## Context Compaction Summary"

    fun isCompactionSummaryMessage(msg: ModelMessage): Boolean =
        msg.role == "user" && msg.toolCallId == null && msg.content.trimStart().startsWith(COMPACTION_SUMMARY_HEADER)

    /** Groups messages into atomic units so assistant tool calls and their matching tool results never split. */
    fun groupProtocolUnits(messages: List<ModelMessage>): List<List<ModelMessage>> {
        val groups = mutableListOf<List<ModelMessage>>()
        var i = 0
        while (i < messages.size) {
            val msg = messages[i]
            if (msg.role == "assistant" && !msg.toolCallId.isNullOrBlank()) {
                val unit = mutableListOf<ModelMessage>()
                val callIds = LinkedHashSet<String>()
                while (i < messages.size && messages[i].role == "assistant" && !messages[i].toolCallId.isNullOrBlank()) {
                    unit += messages[i]
                    callIds += messages[i].toolCallId!!
                    i += 1
                }
                while (i < messages.size && messages[i].role == "tool" && messages[i].toolCallId in callIds) {
                    unit += messages[i]
                    i += 1
                }
                groups += unit
            } else {
                groups += listOf(msg)
                i += 1
            }
        }
        return groups
    }

    /** Verifies every assistant `toolCallId` is paired with a subsequent `tool` result and no orphan `tool` exists. */
    fun hasBalancedToolPairs(messages: List<ModelMessage>): Boolean {
        val pendingCalls = LinkedHashSet<String>()
        for (msg in messages) {
            if (msg.role == "assistant" && !msg.toolCallId.isNullOrBlank()) {
                pendingCalls += msg.toolCallId!!
            } else if (msg.role == "tool") {
                val id = msg.toolCallId ?: return false
                if (!pendingCalls.remove(id)) return false
            } else if (pendingCalls.isNotEmpty()) {
                return false
            }
        }
        return pendingCalls.isEmpty()
    }

    fun estimateMessageChars(msg: ModelMessage, imageCharEstimate: Int): Int =
        msg.content.length +
            (msg.toolArgumentsJson?.length ?: 0) +
            (msg.assistantText.length) +
            (msg.reasoningContent?.length ?: 0) +
            (msg.images.size * imageCharEstimate)

    fun estimateTotalChars(messages: List<ModelMessage>, imageCharEstimate: Int): Int =
        messages.sumOf { estimateMessageChars(it, imageCharEstimate) }

    fun takeSurrogateSafePrefix(text: String, maxChars: Int): String {
        if (maxChars <= 0 || text.isEmpty()) return ""
        if (text.length <= maxChars) return text
        var end = maxChars
        if (end > 0 && text[end - 1].isHighSurrogate()) end -= 1
        return text.substring(0, end)
    }

    fun takeSurrogateSafeSuffix(text: String, maxChars: Int): String {
        if (maxChars <= 0 || text.isEmpty()) return ""
        if (text.length <= maxChars) return text
        var start = text.length - maxChars
        if (start < text.length && text[start].isLowSurrogate()) start += 1
        return text.substring(start)
    }

    /** Preserves both opening context and closing facts/conclusions when clipping long text. */
    fun takeHeadTailWindow(text: String, maxChars: Int): String {
        if (maxChars <= 0 || text.isEmpty()) return ""
        if (text.length <= maxChars) return text
        val marker = "\n[... ${text.length} chars total, middle omitted ...]\n"
        if (maxChars <= marker.length + 32) return takeSurrogateSafePrefix(text, maxChars)
        val avail = maxChars - marker.length
        val headChars = (avail * 45) / 100
        val tailChars = avail - headChars
        val head = takeSurrogateSafePrefix(text, headChars).trimEnd()
        val tail = takeSurrogateSafeSuffix(text, tailChars).trimStart()
        return "$head$marker$tail"
    }

    /** Drops historical reasoning traces from Layer-2 retained tail messages once compaction resets prefix cache. */
    fun stripRetainedTailReasoning(msg: ModelMessage): ModelMessage =
        if (msg.reasoningContent == null && msg.thinkingSignature == null) msg
        else msg.copy(reasoningContent = null, thinkingSignature = null)

    /** Bounds oversized retained tail messages so they never evict or starve the compaction checkpoint summary. */
    fun clipOversizedTail(messages: List<ModelMessage>, maxTailChars: Int, imageCharEstimate: Int): List<ModelMessage> {
        if (messages.isEmpty()) return messages
        val normalized = messages.map(::stripRetainedTailReasoning)
        if (estimateTotalChars(normalized, imageCharEstimate) <= maxTailChars) return normalized
        var remaining = maxTailChars.coerceAtLeast(128)
        return normalized.mapIndexed { idx, msg ->
            val slotsLeft = (normalized.size - idx).coerceAtLeast(1)
            val share = (remaining / slotsLeft).coerceAtLeast(64)
            val fixedOverhead = (msg.toolArgumentsJson?.length ?: 0) + (msg.images.size * imageCharEstimate)
            val textBudget = (share - fixedOverhead).coerceAtLeast(48)
            val clipped = clipMessageTexts(msg, textBudget)
            remaining = (remaining - estimateMessageChars(clipped, imageCharEstimate)).coerceAtLeast(0)
            clipped
        }
    }

    private fun clipMessageTexts(msg: ModelMessage, textBudget: Int): ModelMessage {
        val hasContent = msg.content.isNotEmpty()
        val hasAssistant = msg.assistantText.isNotEmpty()
        if (!hasContent && !hasAssistant) return msg
        val contentBudget = if (hasAssistant) (textBudget / 2).coerceAtLeast(24) else textBudget
        val assistantBudget = if (hasContent) (textBudget - contentBudget).coerceAtLeast(24) else textBudget
        val newContent = if (msg.content.length > contentBudget) takeHeadTailWindow(msg.content, contentBudget) else msg.content
        val newAssistant = if (msg.assistantText.length > assistantBudget) takeHeadTailWindow(msg.assistantText, assistantBudget) else msg.assistantText
        return if (newContent == msg.content && newAssistant == msg.assistantText) msg
        else msg.copy(content = newContent, assistantText = newAssistant)
    }

    /** Truncates [text] so its UTF-8 encoding is at most [maxBytes] without splitting surrogate pairs. */
    fun takeUtf8BytesSurrogateSafe(text: String, maxBytes: Int): String {
        if (maxBytes <= 0 || text.isEmpty()) return ""
        if (text.encodeToByteArray().size <= maxBytes) return text
        val out = StringBuilder()
        var usedBytes = 0
        var i = 0
        while (i < text.length) {
            val ch = text[i]
            val isPair = ch.isHighSurrogate() && i + 1 < text.length && text[i + 1].isLowSurrogate()
            val step = if (isPair) 2 else 1
            val cpBytes = when {
                isPair -> 4
                ch.isSurrogate() -> 3
                ch.code <= 0x7F -> 1
                ch.code <= 0x7FF -> 2
                else -> 3
            }
            if (usedBytes + cpBytes > maxBytes) break
            if (isPair) {
                out.append(ch).append(text[i + 1])
            } else if (!ch.isSurrogate()) {
                out.append(ch)
            } else {
                out.append('\uFFFD')
            }
            usedBytes += cpBytes
            i += step
        }
        return out.toString()
    }

    /** Renders LLM-generated semantic summary wrapped with authoritative deterministic evidence & board sections. */
    fun renderLlmBackedSummary(
        llmBody: String,
        evidence: ExecutionEvidenceSnapshot?,
        board: BoardSnapshot?,
        maxUtf8Bytes: Int,
    ): String {
        val header = "$COMPACTION_SUMMARY_HEADER (V2)\n"
        val authoritative = buildString {
            evidence?.renderPromptSummary()?.takeIf { it.isNotBlank() }?.let {
                appendLine()
                appendLine("### Authoritative Execution Evidence")
                appendLine(it)
            }
            board?.renderPromptSummary()?.takeIf { it.isNotBlank() }?.let {
                appendLine()
                appendLine("### Shared Task Board & Mailbox")
                appendLine(it)
            }
        }
        val fixedBytes = header.encodeToByteArray().size + authoritative.encodeToByteArray().size + 16
        val proseBudget = (maxUtf8Bytes - fixedBytes).coerceAtLeast(128)
        val cleanBody = llmBody.trim().removePrefix("$COMPACTION_SUMMARY_HEADER (V2)").removePrefix(COMPACTION_SUMMARY_HEADER).trim()
        val boundedProse = takeUtf8BytesSurrogateSafe(cleanBody, proseBudget)
        return takeUtf8BytesSurrogateSafe((header + boundedProse + authoritative).trim(), maxUtf8Bytes)
    }

    /** Builds a deterministic structured V2 checkpoint preserving evidence & board state outside prose. */
    fun renderStructuredSummary(
        objective: ModelMessage?,
        evidence: ExecutionEvidenceSnapshot?,
        board: BoardSnapshot?,
        compactedMessages: List<ModelMessage>,
        maxUtf8Bytes: Int,
        previewChars: Int,
    ): String {
        val fixedSections = renderFixedSections(objective, evidence, board)
        val remainingBytes = (maxUtf8Bytes - fixedSections.encodeToByteArray().size - 64).coerceAtLeast(0)
        val proseBlock = if (remainingBytes > 64 && compactedMessages.isNotEmpty()) {
            takeUtf8BytesSurrogateSafe(renderProseHighlights(compactedMessages, previewChars, remainingBytes), remainingBytes)
        } else {
            ""
        }
        return takeUtf8BytesSurrogateSafe((fixedSections + proseBlock).trim(), maxUtf8Bytes)
    }

    private fun renderFixedSections(
        objective: ModelMessage?,
        evidence: ExecutionEvidenceSnapshot?,
        board: BoardSnapshot?,
    ): String = buildString {
        appendLine("$COMPACTION_SUMMARY_HEADER (V2)")
        objective?.content?.trim()?.takeIf { it.isNotEmpty() }?.let {
            appendLine("### Original Objective (Pinned)")
            appendLine(takeHeadTailWindow(it.replace('\n', ' '), 600))
            appendLine()
        }
        evidence?.renderPromptSummary()?.takeIf { it.isNotBlank() }?.let {
            appendLine("### Authoritative Execution Evidence")
            appendLine(it)
            appendLine()
        }
        board?.renderPromptSummary()?.takeIf { it.isNotBlank() }?.let {
            appendLine("### Shared Task Board & Mailbox")
            appendLine(it)
            appendLine()
        }
    }

    private fun renderProseHighlights(compactedMessages: List<ModelMessage>, previewChars: Int, maxBytes: Int): String = buildString {
        val recent = compactedMessages.takeLast(16)
        appendLine("### Compacted Turn Highlights (${compactedMessages.size} messages)")
        val headerBytes = length
        val perMsgCap = (((maxBytes - headerBytes).coerceAtLeast(96) / recent.size.coerceAtLeast(1)) - 16).coerceAtLeast(64)
        val effectivePreview = minOf(previewChars, perMsgCap)
        for (msg in recent) {
            val label = msg.toolName?.takeIf { it.isNotBlank() }?.let { "${msg.role}[$it]" } ?: msg.role
            val normalized = msg.content.lineSequence().map { it.trim() }.filter { it.isNotEmpty() }.joinToString(" ")
            val preview = takeHeadTailWindow(normalized, effectivePreview)
            if (preview.isNotEmpty()) appendLine("- $label: $preview")
        }
    }
}
