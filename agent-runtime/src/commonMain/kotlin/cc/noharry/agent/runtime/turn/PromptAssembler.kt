@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.Usage
import cc.noharry.agent.session.CompactionRequest
import cc.noharry.agent.session.CompactionStrategy
import cc.noharry.agent.session.ContextContribution
import cc.noharry.agent.session.ContextContributionRequest
import cc.noharry.agent.session.ContextContributor
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.model.ModelMessage
import cc.noharry.agent.spi.model.ModelRef
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.spi.model.ModelTool
import kotlinx.coroutines.CancellationException

/** Immutable turn-start prefix captured once per turn so prompt cache prefixes never drift mid-turn. */
internal data class CapturedPrefix(
    val systemPrompt: String,
    val prefixMessages: List<ModelMessage>,
)

/** Assembled model request paired with compaction and header-digest telemetry for durable logging. */
internal data class AssembledPrompt(
    val request: ModelRequest,
    val compacted: Boolean,
    val beforeMessages: Int,
    val afterMessages: Int,
    val summaryChars: Int,
    val headerDigest: String,
    val compactedHistory: List<ModelMessage> = emptyList(),
    val compactionMode: String? = null,
    val beforeChars: Int = 0,
    val afterChars: Int = 0,
    val summarizerUsage: Usage? = null,
)

/**
 * Append-only stable-prefix prompt assembler for Ring-1 turns.
 *
 * - Captures [ContextContributor] blocks ONCE at turn start under a strict char budget.
 * - Invokes optional Ring-2 [CompactionStrategy] only when history exceeds [maxHistoryChars],
 *   falling back safely to a tool-pair-preserving kernel window if strategy fails or orphans pairs.
 */
internal class PromptAssembler(
    private val systemInstructions: String = "",
    private val contextContributors: List<ContextContributor> = emptyList(),
    private val compactionStrategy: CompactionStrategy? = null,
    internal val maxHistoryChars: Int = 120_000,
    private val maxContextContributorChars: Int = 16_000,
) {
    suspend fun captureTurnStartPrefix(
        sessionId: SessionId,
        turnId: TurnId,
        scene: String? = null,
        workspaceId: String? = null,
        sessionInstructions: String? = null,
        contributorsOverride: List<ContextContributor>? = null,
    ): CapturedPrefix {
        var remaining = maxContextContributorChars
        val blocks = mutableListOf<String>()
        if (systemInstructions.isNotBlank()) blocks += systemInstructions.trim()
        if (!sessionInstructions.isNullOrBlank()) blocks += sessionInstructions.trim()
        val extraMessages = mutableListOf<ModelMessage>()
        val activeContributors = contributorsOverride ?: contextContributors
        for (contributor in activeContributors) {
            if (remaining <= 0) break
            val req = ContextContributionRequest(sessionId, turnId, scene, workspaceId, remaining)
            val contribution = try {
                contributor.contribute(req)
            } catch (c: CancellationException) {
                throw c
            } catch (_: Throwable) {
                null
            } ?: continue
            remaining = appendContribution(contribution, remaining, blocks, extraMessages)
        }
        return CapturedPrefix(blocks.joinToString("\n\n"), extraMessages)
    }

    suspend fun assemble(
        sessionId: SessionId,
        turnId: TurnId,
        prefix: CapturedPrefix,
        history: List<ModelMessage>,
        challengeHints: List<String>,
        tools: List<ModelTool>,
        modelRef: ModelRef?,
        reasoningEffort: String? = null,
        compactionOverride: CompactionStrategy? = null,
    ): ModelRequest = assembleDetailed(
        sessionId, turnId, prefix, history, challengeHints, tools, modelRef, reasoningEffort, compactionOverride,
    ).request

    suspend fun assembleDetailed(
        sessionId: SessionId,
        turnId: TurnId,
        prefix: CapturedPrefix,
        history: List<ModelMessage>,
        challengeHints: List<String>,
        tools: List<ModelTool>,
        modelRef: ModelRef?,
        reasoningEffort: String? = null,
        compactionOverride: CompactionStrategy? = null,
        budgetOverrideChars: Int? = null,
        forceCompact: Boolean = false,
    ): AssembledPrompt {
        val totalBudget = (budgetOverrideChars ?: maxHistoryChars).coerceAtLeast(1)
        val remainingHistoryBudget = computeHistoryBudget(totalBudget, prefix, tools)
        val outcome = compactWithTelemetry(sessionId, turnId, history, compactionOverride, remainingHistoryBudget, forceCompact)
        val messages = buildList {
            if (prefix.systemPrompt.isNotBlank()) add(ModelMessage(role = "system", content = prefix.systemPrompt))
            addAll(prefix.prefixMessages)
            addAll(outcome.messages)
            for (hint in challengeHints) {
                add(ModelMessage(role = "user", content = hint))
            }
        }
        val request = ModelRequest(
            messages = messages,
            tools = tools,
            modelRef = modelRef,
            promptCacheKey = "session:${sessionId.value}",
            reasoningEffort = reasoningEffort,
        )
        val digest = computeHeaderDigest(prefix.systemPrompt, tools, modelRef, reasoningEffort)
        return AssembledPrompt(
            request = request,
            compacted = outcome.compacted,
            beforeMessages = history.size,
            afterMessages = outcome.messages.size,
            summaryChars = outcome.summaryChars,
            headerDigest = digest,
            compactedHistory = outcome.messages,
            compactionMode = outcome.mode,
            beforeChars = outcome.beforeChars,
            afterChars = outcome.afterChars,
            summarizerUsage = outcome.summarizerUsage,
        )
    }

    internal suspend fun compactIfNeeded(
        sessionId: SessionId,
        turnId: TurnId,
        history: List<ModelMessage>,
        compactionOverride: CompactionStrategy? = null,
    ): List<ModelMessage> = compactWithTelemetry(sessionId, turnId, history, compactionOverride, maxHistoryChars, forceCompact = false).messages

    private data class CompactOutcome(
        val messages: List<ModelMessage>,
        val compacted: Boolean,
        val summaryChars: Int,
        val mode: String? = null,
        val beforeChars: Int = 0,
        val afterChars: Int = 0,
        val summarizerUsage: Usage? = null,
    )

    private fun computeHistoryBudget(totalBudgetChars: Int, prefix: CapturedPrefix, tools: List<ModelTool>): Int {
        val overhead = prefix.systemPrompt.length + estimateChars(prefix.prefixMessages) + estimateToolChars(tools)
        val remaining = totalBudgetChars - overhead
        val floor = if (totalBudgetChars >= LARGE_BUDGET_FLOOR_THRESHOLD) {
            minOf(totalBudgetChars / 4, MIN_LARGE_HISTORY_BUDGET_FLOOR_CHARS)
        } else {
            minOf(totalBudgetChars, MIN_HISTORY_BUDGET_FLOOR_CHARS)
        }.coerceAtLeast(1)
        return remaining.coerceAtLeast(floor)
    }

    private suspend fun compactWithTelemetry(
        sessionId: SessionId,
        turnId: TurnId,
        history: List<ModelMessage>,
        compactionOverride: CompactionStrategy? = null,
        historyBudgetChars: Int = maxHistoryChars,
        forceCompact: Boolean = false,
    ): CompactOutcome {
        val currentChars = estimateChars(history)
        if (!forceCompact && currentChars <= historyBudgetChars) {
            return CompactOutcome(history, compacted = false, summaryChars = 0, beforeChars = currentChars, afterChars = currentChars)
        }
        val effectiveBudget = if (forceCompact && currentChars <= historyBudgetChars) {
            (currentChars / 2).coerceAtLeast(1)
        } else {
            historyBudgetChars.coerceAtLeast(1)
        }
        val strategy = compactionOverride ?: compactionStrategy
        if (strategy != null) {
            val result = try {
                strategy.compact(CompactionRequest(sessionId, turnId, history, effectiveBudget))
            } catch (c: CancellationException) {
                throw c
            } catch (_: Throwable) {
                null
            }
            if (result != null && result.messages.isNotEmpty() && hasBalancedToolPairs(result.messages)) {
                val bounded = enforceHardCharBudget(result.messages, effectiveBudget)
                return CompactOutcome(
                    messages = bounded,
                    compacted = true,
                    summaryChars = result.summaryText?.length ?: 0,
                    mode = result.mode,
                    beforeChars = currentChars,
                    afterChars = estimateChars(bounded),
                    summarizerUsage = result.summarizerUsage,
                )
            }
        }
        val trimmed = enforceHardCharBudget(history, effectiveBudget)
        return CompactOutcome(
            messages = trimmed,
            compacted = true,
            summaryChars = 0,
            mode = "FALLBACK_TRIM",
            beforeChars = currentChars,
            afterChars = estimateChars(trimmed),
        )
    }

    private fun appendContribution(
        contribution: ContextContribution,
        budgetChars: Int,
        blocks: MutableList<String>,
        extraMessages: MutableList<ModelMessage>,
    ): Int {
        var remaining = budgetChars
        for (block in contribution.systemBlocks) {
            if (remaining <= 0) break
            val clipped = block.take(remaining)
            if (clipped.isNotBlank()) {
                blocks += clipped
                remaining -= clipped.length
            }
        }
        for (msg in contribution.prefixMessages) {
            if (remaining <= 0) break
            val clipped = msg.content.take(remaining)
            extraMessages += msg.copy(content = clipped)
            remaining -= clipped.length
        }
        return remaining
    }

    companion object {
        private const val MIN_HISTORY_BUDGET_FLOOR_CHARS = 64
        private const val LARGE_BUDGET_FLOOR_THRESHOLD = 8_000
        private const val MIN_LARGE_HISTORY_BUDGET_FLOOR_CHARS = 2_000

        internal fun estimateChars(messages: List<ModelMessage>): Int =
            messages.sumOf {
                it.content.length +
                    (it.toolArgumentsJson?.length ?: 0) +
                    it.assistantText.length +
                    (it.reasoningContent?.length ?: 0)
            }

        internal fun estimateToolChars(tools: List<ModelTool>): Int =
            tools.sumOf { it.name.length + it.description.length + it.schemaJson.length }

        /** Verifies no orphan `tool(toolCallId)` or unmatched `assistant(toolCallId)` pair exists. */
        internal fun hasBalancedToolPairs(messages: List<ModelMessage>): Boolean {
            val openCalls = linkedSetOf<String>()
            for (msg in messages) {
                val callId = msg.toolCallId?.takeIf(String::isNotBlank) ?: continue
                when (msg.role) {
                    "assistant" -> openCalls += callId
                    "tool" -> if (!openCalls.remove(callId)) return false
                }
            }
            return openCalls.isEmpty()
        }

        /** Safe kernel fallback keeping the first user objective, any compaction summary, and newest balanced suffix under [targetChars]. */
        internal fun fallbackPairSafeTrim(history: List<ModelMessage>, targetChars: Int): List<ModelMessage> {
            if (history.size <= 2) return history
            val latestSummaryIdx = history.indexOfLast { isCompactionSummary(it) }
            val latestSummary = latestSummaryIdx.takeIf { it >= 0 }?.let { history[it] }
            val firstUserIdx = if (latestSummaryIdx == 0) {
                -1
            } else {
                history.indexOfFirst { it.role == "user" && !isCompactionSummary(it) }
                    .takeIf { it >= 0 && (latestSummaryIdx < 0 || it < latestSummaryIdx) && it < history.lastIndex } ?: -1
            }
            val firstUser = firstUserIdx.takeIf { it >= 0 }?.let { history[it] }
            val groups = groupAtomicTurns(history)
            val kept = ArrayDeque<List<ModelMessage>>()
            var chars = (firstUser?.content?.length ?: 0) + (latestSummary?.content?.length ?: 0)
            for (i in groups.lastIndex downTo 0) {
                val g = groups[i]
                val gChars = estimateChars(g)
                if (kept.isNotEmpty() && chars + gChars > targetChars) break
                kept.addFirst(g)
                chars += gChars
            }
            val result = mutableListOf<ModelMessage>()
            val keptSet = kept.flatten()
            if (firstUser != null && keptSet.none { it === firstUser }) result += firstUser
            if (latestSummary != null && keptSet.none { it === latestSummary }) result += latestSummary
            kept.forEach { result.addAll(it) }
            return result
        }

        private fun isCompactionSummary(message: ModelMessage): Boolean =
            message.role == "user" && message.content.trimStart().startsWith("## Context Compaction Summary")

        /** Guarantees final history NEVER exceeds [targetChars], preserving balanced tool pairs. */
        internal fun enforceHardCharBudget(messages: List<ModelMessage>, targetChars: Int): List<ModelMessage> {
            if (estimateChars(messages) <= targetChars) return messages
            val trimmed = fallbackPairSafeTrim(messages, targetChars)
            if (estimateChars(trimmed) <= targetChars) return trimmed
            return clipOversizedMessages(trimmed, targetChars)
        }

        private const val TRUNCATED_ARGS_JSON = """{"_truncated":true}"""

        private fun clipOversizedMessages(messages: List<ModelMessage>, targetChars: Int): List<ModelMessage> {
            if (messages.isEmpty()) return messages
            val lastReserve = if (messages.size > 1) minOf(estimateChars(listOf(messages.last())), targetChars / 2) else 0
            var remaining = targetChars
            return messages.mapIndexed { idx, msg ->
                val isLast = idx == messages.lastIndex
                val slotsLeft = (messages.size - idx).coerceAtLeast(1)
                val share = if (isLast) remaining else ((remaining - lastReserve).coerceAtLeast(0) / (slotsLeft - 1).coerceAtLeast(1))
                val clipped = clipSingleMessage(msg, share)
                remaining = (remaining - estimateChars(listOf(clipped))).coerceAtLeast(0)
                clipped
            }
        }

        private fun clipSingleMessage(msg: ModelMessage, share: Int): ModelMessage {
            val rawArgs = msg.toolArgumentsJson
            val clippedArgs = when {
                rawArgs == null || rawArgs.length <= share -> rawArgs
                share >= TRUNCATED_ARGS_JSON.length -> TRUNCATED_ARGS_JSON
                else -> "{}"
            }
            val argsLen = clippedArgs?.length ?: 0
            val availForText = (share - argsLen).coerceAtLeast(0)
            val clippedContent = if (msg.content.length <= availForText) msg.content else msg.content.take(availForText)
            val availAssist = (availForText - clippedContent.length).coerceAtLeast(0)
            val clippedAssist = if (msg.assistantText.length <= availAssist) msg.assistantText else msg.assistantText.take(availAssist)
            return msg.copy(content = clippedContent, assistantText = clippedAssist, toolArgumentsJson = clippedArgs)
        }

        internal fun computeHeaderDigest(
            systemPrompt: String,
            tools: List<ModelTool>,
            modelRef: ModelRef?,
            reasoningEffort: String? = null,
        ): String {
            var h = 0xcbf29ce484222325uL
            fun mix(s: String) {
                for (c in s) h = (h xor c.code.toULong()) * 0x100000001b3uL
                h = (h xor 0xffuL) * 0x100000001b3uL
            }
            mix(systemPrompt)
            modelRef?.let { mix(it.providerId); mix(it.modelId); it.variant?.let(::mix) }
            reasoningEffort?.let(::mix)
            tools.forEach { mix(it.name); mix(it.description); mix(it.schemaJson) }
            return h.toString(16).padStart(16, '0')
        }

        private fun groupAtomicTurns(messages: List<ModelMessage>): List<List<ModelMessage>> {
            val groups = mutableListOf<List<ModelMessage>>()
            var i = 0
            while (i < messages.size) {
                val msg = messages[i]
                val callId = msg.toolCallId?.takeIf { msg.role == "assistant" && it.isNotBlank() }
                if (callId != null) {
                    val block = mutableListOf(msg)
                    val open = linkedSetOf(callId)
                    i++
                    while (i < messages.size && open.isNotEmpty()) {
                        val next = messages[i++]
                        block += next
                        val nextId = next.toolCallId?.takeIf(String::isNotBlank)
                        if (next.role == "assistant" && nextId != null) open += nextId
                        if (next.role == "tool" && nextId != null) open -= nextId
                    }
                    groups += block
                } else {
                    groups += listOf(msg)
                    i++
                }
            }
            return groups
        }
    }
}
