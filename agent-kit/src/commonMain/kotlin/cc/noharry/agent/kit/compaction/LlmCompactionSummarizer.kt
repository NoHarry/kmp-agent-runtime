@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.compaction

import cc.noharry.agent.Usage
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelClientException
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelMessage
import cc.noharry.agent.spi.model.ModelRef
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import kotlin.concurrent.atomics.AtomicInt
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeoutOrNull

internal data class LlmSummaryOutput(
    val body: String,
    val usage: Usage?,
)

/**
 * Pure-KMP LLM semantic compaction summarizer aligned with frontier agent handoff practices
 * (structured 6-section preservation, iterative checkpoint merging, strict timeout, and circuit breaker).
 */
@OptIn(ExperimentalAtomicApi::class)
internal class LlmCompactionSummarizer(
    private val modelClient: ModelClient,
    private val modelRef: ModelRef? = null,
    private val timeoutMillis: Long = 120_000L,
    private val maxInputChars: Int = 64_000,
    private val maxConsecutiveFailures: Int = 3,
    private val retryDelayMillis: Long = 500L,
) {
    private val consecutiveFailures = AtomicInt(0)

    suspend fun summarize(
        objective: ModelMessage?,
        priorSummary: String?,
        compactedMessages: List<ModelMessage>,
        maxSummaryUtf8Bytes: Int,
        inputBudgetCharsOverride: Int? = null,
    ): LlmSummaryOutput? {
        if (consecutiveFailures.load() >= maxConsecutiveFailures) return null
        if (compactedMessages.isEmpty() && priorSummary.isNullOrBlank() && objective == null) return null

        val effectiveInputChars = maxOf(maxInputChars, inputBudgetCharsOverride ?: maxInputChars)
        val userPrompt = buildSummarizerInput(objective, priorSummary, compactedMessages, maxSummaryUtf8Bytes, effectiveInputChars)
        // Always-thinking models and relays that keep reasoning on count reasoning tokens against max_tokens;
        // provide generous headroom so reasoning never starves text output while the prompt + byte enforcer cap text length.
        val summaryMaxOutputTokens = maxSummaryUtf8Bytes.coerceIn(4_096, 16_384)
        val req = ModelRequest(
            messages = listOf(
                ModelMessage(role = "system", content = FRONTIER_HANDOFF_SYSTEM_PROMPT),
                ModelMessage(role = "user", content = userPrompt),
            ),
            tools = emptyList(),
            modelRef = modelRef,
            reasoningEffort = "none",
            maxOutputTokens = summaryMaxOutputTokens,
        )
        return try {
            val result = withTimeoutOrNull(timeoutMillis) { collectSummaryWithRetry(req) }
            if (result != null && result.body.isNotBlank()) {
                consecutiveFailures.store(0)
                result
            } else {
                consecutiveFailures.fetchAndAdd(1)
                null
            }
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (_: Throwable) {
            consecutiveFailures.fetchAndAdd(1)
            null
        }
    }

    private suspend fun collectSummaryWithRetry(request: ModelRequest): LlmSummaryOutput {
        var attempt = 0
        while (true) {
            try {
                return collectSummary(request)
            } catch (error: ModelClientException) {
                if (!isTransientSummarizerError(error) || attempt >= MAX_SUMMARIZER_RETRIES) throw error
                attempt += 1
                val waitMs = summarizerBackoffMillis(error.code, attempt)
                if (waitMs > 0L) delay(waitMs)
            }
        }
    }

    private fun summarizerBackoffMillis(code: RuntimeErrorCode, attempt: Int): Long {
        if (retryDelayMillis <= 0L) return 0L
        val mult = if (code == RuntimeErrorCode.PROVIDER_SERVER_ERROR || code == RuntimeErrorCode.PROVIDER_RATE_LIMITED) 2L else 1L
        return (retryDelayMillis * mult * attempt).coerceAtMost(MAX_SUMMARIZER_BACKOFF_MILLIS)
    }

    private fun isTransientSummarizerError(error: ModelClientException): Boolean =
        error.recoverable && error.code in TRANSIENT_SUMMARIZER_CODES

    private suspend fun collectSummary(request: ModelRequest): LlmSummaryOutput {
        val text = StringBuilder()
        var inTok = 0
        var outTok = 0
        var reasonTok = 0
        var cacheRead = 0
        var cacheWrite = 0
        var sawUsage = false
        modelClient.complete(request).collect { ev ->
            when (ev) {
                is ModelEvent.TextDelta -> text.append(ev.text)
                is ModelEvent.UsageDelta -> {
                    sawUsage = true
                    inTok = maxOf(inTok, ev.inputTokens)
                    outTok = maxOf(outTok, ev.outputTokens)
                    reasonTok = maxOf(reasonTok, ev.reasoningTokens)
                    cacheRead = maxOf(cacheRead, ev.cacheReadTokens)
                    cacheWrite = maxOf(cacheWrite, ev.cacheWriteTokens)
                }
                else -> Unit
            }
        }
        val usage = if (sawUsage) Usage(inTok, outTok, reasonTok, cacheRead, cacheWrite) else null
        return LlmSummaryOutput(text.toString().trim(), usage)
    }

    private fun buildSummarizerInput(
        objective: ModelMessage?,
        priorSummary: String?,
        compactedMessages: List<ModelMessage>,
        maxSummaryUtf8Bytes: Int,
        effectiveInputChars: Int,
    ): String = buildString {
        val targetWords = (maxSummaryUtf8Bytes / 7).coerceIn(60, 2_200)
        appendLine("HARD LENGTH CEILING: output MUST fit strictly within <= $maxSummaryUtf8Bytes UTF-8 bytes (~$targetWords words). Be ultra-concise and telegraphic when the byte budget is small; omit routine filler statistics (sequence ranges, routine OK/nominal rows, worker/latency/heap padding).")
        if (!priorSummary.isNullOrBlank()) {
            appendLine()
            appendLine("=== PRIOR COMPACTION CHECKPOINT (MERGE AND UPDATE) ===")
            appendLine(CompactionSupport.takeHeadTailWindow(priorSummary.trim(), (effectiveInputChars / 4).coerceAtLeast(1_500)))
        }
        if (objective != null && objective.content.isNotBlank()) {
            appendLine()
            appendLine("=== ORIGINAL USER OBJECTIVE ===")
            appendLine(CompactionSupport.takeHeadTailWindow(objective.content.trim(), (effectiveInputChars / 4).coerceAtLeast(1_500)))
        }
        appendLine()
        appendLine("=== NEWLY COMPACTED CONVERSATION SPAN (${compactedMessages.size} messages) ===")
        val remainingBudget = (effectiveInputChars - length).coerceAtLeast(2_000)
        append(renderBoundedTranscript(compactedMessages, remainingBudget))
    }

    private fun renderBoundedTranscript(messages: List<ModelMessage>, budgetChars: Int): String {
        val entries = messages.mapNotNull { msg ->
            val label = msg.toolName?.takeIf { it.isNotBlank() }?.let { "${msg.role}[$it]" } ?: msg.role
            val rawBody = buildString {
                if (msg.assistantText.isNotBlank()) append(msg.assistantText.trim()).append(' ')
                msg.toolArgumentsJson?.trim()?.takeIf { it.isNotEmpty() }?.let {
                    append("args=").append(it).append(' ')
                }
                append(msg.content.trim())
            }.trim()
            if (rawBody.isEmpty()) null else label to rawBody
        }
        if (entries.isEmpty()) return ""
        if (entries.sumOf { (label, body) -> label.length + body.length + 5 } <= budgetChars) {
            return buildString { entries.forEach { (label, body) -> append('[').append(label).append("]: ").append(body).append('\n') } }
        }
        val perMessageBudget = (budgetChars / entries.size).coerceAtLeast(320)
        var used = 0
        return buildString {
            for ((idx, entry) in entries.withIndex()) {
                val remaining = (budgetChars - used).coerceAtLeast(0)
                if (remaining < 80) break
                val slotsLeft = (entries.size - idx).coerceAtLeast(1)
                val share = minOf(maxOf(perMessageBudget, remaining / slotsLeft), remaining)
                val line = "[${entry.first}]: ${CompactionSupport.takeHeadTailWindow(entry.second, share)}\n"
                append(line)
                used += line.length
            }
        }
    }

    companion object {
        private const val MAX_SUMMARIZER_RETRIES: Int = 2
        private const val MAX_SUMMARIZER_BACKOFF_MILLIS: Long = 10_000L
        private val TRANSIENT_SUMMARIZER_CODES = setOf(
            RuntimeErrorCode.PROVIDER_TRANSPORT_FAILED,
            RuntimeErrorCode.PROVIDER_RATE_LIMITED,
            RuntimeErrorCode.PROVIDER_SERVER_ERROR,
            RuntimeErrorCode.PROVIDER_TIMEOUT,
        )

        private val FRONTIER_HANDOFF_SYSTEM_PROMPT = """
            You are a lossless context compaction engine for an autonomous agent.
            Compress the provided conversation history into a concise, structured handoff checkpoint so the agent can continue seamlessly without losing any actionable fact.

            STRICT RULES:
            1. Preserve EVERY exact constraint, hard rule, budget, SLA, forbidden item, immutable API signature, file path, symbol name, error code, hostname, ticket ID, date, timestamp, version, region, and numeric value verbatim.
            2. Track fact updates and supersessions chronologically: explicitly state which values are CURRENTLY ACTIVE vs which earlier values were CANCELLED or SUPERSEDED.
            3. If two statements contradict each other without explicit revocation, explicitly preserve BOTH conflicting claims and their numbers/sources. Never silently resolve a contradiction.
            4. Preserve ruled-out hypotheses and confirmed root causes separately so the agent does not re-investigate ruled-out leads.
            5. Discard repetitive log filler, routine status padding, sequence/worker/latency/heap stats from filler batches, and bare acknowledgements (at most one short clause if an ACK is still pending).
            6. If a Prior Compaction Checkpoint is present, MERGE it with the newly compacted span: keep ALL still-valid prior exact identifiers, constraints, and facts while applying newer updates/additions. Never drop earlier verified identifiers when merging new batches.
            7. Output ONLY the structured markdown sections below in the exact priority order listed (highest-value exact facts FIRST so nothing critical is ever truncated). No meta-commentary, no code fences wrapping the whole response. Omit empty sections.

            SECTIONS:
            ### Exact Identifiers, Numbers & Facts
            ### User Goal & Hard Constraints
            ### Current Active State & Fact Updates
            ### Contradictions & Unresolved Ambiguities
            ### Technical Progress, Ruled-Out Hypotheses & Evidence
            ### Open Questions & Next Steps
        """.trimIndent()
    }
}
