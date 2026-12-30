package cc.noharry.agent.kit.compaction

import cc.noharry.agent.kit.board.BoardSnapshot
import cc.noharry.agent.kit.coding.ExecutionEvidenceSnapshot
import cc.noharry.agent.session.CompactionRequest
import cc.noharry.agent.session.CompactionResult
import cc.noharry.agent.session.CompactionStrategy
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelMessage
import cc.noharry.agent.spi.model.ModelRef

/**
 * Ring-2 3-layer [CompactionStrategy] aligned with frontier agent context governance:
 * 1. **Layer 1 (Zero-LLM micro-prune with hysteresis)**: prunes stale large tool outputs (preserving head + tail +
 *    `.flog` refs) and older images beyond [TieredCompactionConfig.maxRetainedImages]; stops without LLM calls if
 *    reclaimed headroom meets [TieredCompactionConfig.layer1TargetRatio].
 * 2. **Layer 2 (LLM-backed structured handoff + deterministic V2 fallback)**: distills compacted spans (and merges
 *    any prior compaction checkpoint) via [LlmCompactionSummarizer] with circuit breaker, appending deterministic
 *    [ExecutionEvidenceSnapshot] & [BoardSnapshot] outside prose and compacting to hysteresis headroom.
 * 3. **Layer 3 (Optional remote compaction hook)**: delegates to [RemoteCompactionProvider] with strict
 *    tool-pair validation and safe fallback to Layer 2.
 */
@ExperimentalAgentRuntimeApi
class TieredCompactionStrategy(
    private val config: TieredCompactionConfig = TieredCompactionConfig(),
    private val evidenceProvider: (suspend () -> ExecutionEvidenceSnapshot?)? = null,
    private val boardProvider: (suspend () -> BoardSnapshot?)? = null,
    private val refResolver: ((messageIndex: Int, message: ModelMessage) -> FlogMessageRef?)? = null,
    private val remoteProvider: RemoteCompactionProvider? = null,
    private val modelClient: ModelClient? = null,
    private val modelRef: ModelRef? = null,
) : CompactionStrategy {

    private val llmSummarizer: LlmCompactionSummarizer? =
        if (config.enableLlmSummary && modelClient != null) {
            LlmCompactionSummarizer(
                modelClient = modelClient,
                modelRef = modelRef,
                timeoutMillis = config.llmSummaryTimeoutMillis,
                maxInputChars = config.llmMaxInputChars,
                maxConsecutiveFailures = config.maxConsecutiveLlmFailures,
            )
        } else {
            null
        }

    internal fun withTurnEvidenceProvider(
        provider: suspend () -> ExecutionEvidenceSnapshot?,
    ): TieredCompactionStrategy = if (evidenceProvider != null) {
        this
    } else {
        TieredCompactionStrategy(
            config = config,
            evidenceProvider = provider,
            boardProvider = boardProvider,
            refResolver = refResolver,
            remoteProvider = remoteProvider,
            modelClient = modelClient,
            modelRef = modelRef,
        )
    }

    /** Returns a copy bound to [client] / [ref] for Layer-2 LLM semantic summarization (when enabled). */
    fun withModelClient(client: ModelClient, ref: ModelRef? = null): TieredCompactionStrategy =
        if (modelClient === client && modelRef == ref) {
            this
        } else {
            TieredCompactionStrategy(
                config = config,
                evidenceProvider = evidenceProvider,
                boardProvider = boardProvider,
                refResolver = refResolver,
                remoteProvider = remoteProvider,
                modelClient = client,
                modelRef = ref,
            )
        }

    override suspend fun compact(request: CompactionRequest): CompactionResult {
        val original = request.messages
        val originalChars = CompactionSupport.estimateTotalChars(original, config.imageCharEstimate)
        if (original.isEmpty() || originalChars <= request.targetMaxChars) {
            return CompactionResult(messages = original, compactedCount = 0, mode = MODE_UNCHANGED)
        }

        val layer1Ceiling = (request.targetMaxChars * config.layer1TargetRatio).toInt().coerceAtLeast(1)
        val minReclaimedChars = (originalChars.toDouble() * config.microPruneMinReductionRatio).toInt().coerceAtLeast(0)
        val (microPruned, microCount) = applyLayer1MicroPrune(original, originalChars, layer1Ceiling, minReclaimedChars)
        if (microCount > 0 && isLayer1PruneWorthwhile(originalChars, microPruned, layer1Ceiling, minReclaimedChars)) {
            return CompactionResult(messages = microPruned, compactedCount = microCount, mode = MODE_MICRO_PRUNE)
        }

        val evidence = evidenceProvider?.invoke()
        val board = boardProvider?.invoke()
        val layer2 = applyLayer2Compaction(original, request.targetMaxChars, evidence, board)
        val stillOverBudget = CompactionSupport.estimateTotalChars(layer2.messages, config.imageCharEstimate) > request.targetMaxChars

        if (remoteProvider != null && (stillOverBudget || config.preferRemoteWhenAvailable)) {
            val remote = tryLayer3Remote(request, layer2.summaryText.orEmpty())
            if (remote != null) return remote
        }
        return layer2
    }

    private fun isLayer1PruneWorthwhile(
        originalChars: Int,
        candidate: List<ModelMessage>,
        layer1Ceiling: Int,
        minReclaimedChars: Int,
    ): Boolean {
        val afterChars = CompactionSupport.estimateTotalChars(candidate, config.imageCharEstimate)
        return afterChars <= layer1Ceiling && (originalChars - afterChars) >= minReclaimedChars
    }

    private fun applyLayer1MicroPrune(
        messages: List<ModelMessage>,
        originalChars: Int,
        layer1Ceiling: Int,
        minReclaimedChars: Int,
    ): Pair<List<ModelMessage>, Int> {
        val groups = CompactionSupport.groupProtocolUnits(messages)
        val tailStartGroup = (groups.size - config.retainedTailGroups).coerceAtLeast(1)
        val protectedTailStartMsg = groups.take(tailStartGroup).sumOf { it.size }
        val keepImagesAt = selectRetainedImagePositions(messages, config.maxRetainedImages)

        // Pass 1A: prune older images + noisy/ephemeral tool outputs first while preserving read_file source contents.
        val (passA, countA) = pruneLayer1Pass(messages, protectedTailStartMsg, keepImagesAt, pruneSourceReads = false)
        if (countA > 0 && isLayer1PruneWorthwhile(originalChars, passA, layer1Ceiling, minReclaimedChars)) {
            return passA to countA
        }
        // Pass 1B: only prune older source-read tool outputs if Pass 1A did not meet both headroom and cache-ROI gates.
        val (passB, countB) = pruneLayer1Pass(passA, protectedTailStartMsg, keepImagesAt, pruneSourceReads = true)
        return passB to (countA + countB)
    }

    private fun pruneLayer1Pass(
        messages: List<ModelMessage>,
        protectedStart: Int,
        keepImagesAt: Set<Pair<Int, Int>>,
        pruneSourceReads: Boolean,
    ): Pair<List<ModelMessage>, Int> {
        var prunedCount = 0
        val updated = messages.mapIndexed { idx, msg ->
            val afterImages = if (!pruneSourceReads) pruneMessageImages(idx, msg, keepImagesAt) else msg
            val isSourceRead = isSourceReadTool(afterImages.toolName)
            val afterTool = if (pruneSourceReads == isSourceRead) {
                pruneOldToolOutput(idx, protectedStart, afterImages)
            } else {
                afterImages
            }
            if (afterTool != msg) prunedCount += 1
            afterTool
        }
        return updated to prunedCount
    }

    private fun isSourceReadTool(toolName: String?): Boolean {
        val short = toolName?.substringAfterLast("__")?.trim()?.lowercase().orEmpty()
        return short in SOURCE_READ_TOOL_NAMES
    }

    private fun pruneMessageImages(idx: Int, msg: ModelMessage, keepImagesAt: Set<Pair<Int, Int>>): ModelMessage {
        if (msg.images.isEmpty()) return msg
        val kept = mutableListOf<cc.noharry.agent.spi.model.ModelImage>()
        val notes = mutableListOf<String>()
        msg.images.forEachIndexed { imgIdx, img ->
            if ((idx to imgIdx) in keepImagesAt) {
                kept += img
            } else {
                val refTag = refResolver?.invoke(idx, msg)?.formatTag() ?: "messageIndex=$idx"
                notes += "[image pruned: sha256=${img.sha256.take(12)}, $refTag]"
            }
        }
        if (notes.isEmpty()) return msg
        val content = if (msg.content.isBlank()) notes.joinToString("\n") else "${msg.content}\n${notes.joinToString("\n")}"
        return msg.copy(content = content, images = kept)
    }

    private fun pruneOldToolOutput(idx: Int, protectedStart: Int, msg: ModelMessage): ModelMessage {
        if (idx >= protectedStart || msg.role != "tool" || msg.content.length <= config.microPruneOutputChars) return msg
        val refTag = refResolver?.invoke(idx, msg)?.formatTag() ?: "messageIndex=$idx"
        val head = CompactionSupport.takeSurrogateSafePrefix(msg.content, config.microPruneHeadChars).trimEnd()
        val effectiveTailChars = minOf(config.microPruneTailChars, (config.microPruneOutputChars / 2).coerceAtLeast(0))
        val tail = if (effectiveTailChars > 0 && msg.content.length > config.microPruneHeadChars + effectiveTailChars + 64) {
            CompactionSupport.takeSurrogateSafeSuffix(msg.content, effectiveTailChars).trimStart()
        } else {
            ""
        }
        val toolTag = msg.toolName?.takeIf { it.isNotBlank() }?.let { "tool=$it, " }.orEmpty()
        val marker = "[tool output pruned: ${toolTag}originalChars=${msg.content.length}, $refTag]"
        val placeholder = buildString {
            if (head.isNotEmpty()) append(head).append('\n')
            append(marker)
            if (tail.isNotEmpty()) append('\n').append(tail)
        }
        return msg.copy(content = placeholder)
    }

    private suspend fun applyLayer2Compaction(
        messages: List<ModelMessage>,
        targetMaxChars: Int,
        evidence: ExecutionEvidenceSnapshot?,
        board: BoardSnapshot?,
    ): CompactionResult {
        val hysteresisTarget = (targetMaxChars * config.targetBudgetRatio).toInt().coerceAtLeast(minOf(targetMaxChars, 512))
        val priorSummaryIdx = messages.indexOfFirst(CompactionSupport::isCompactionSummaryMessage)
        val priorSummary = priorSummaryIdx.takeIf { it >= 0 }?.let { messages[it].content }
        val objIdx = if (priorSummaryIdx == 0) {
            -1
        } else {
            messages.indexOfFirst { it.role == "user" && it.toolCallId == null && !CompactionSupport.isCompactionSummaryMessage(it) }
                .takeIf { it >= 0 && (priorSummaryIdx < 0 || it < priorSummaryIdx) && it < messages.lastIndex } ?: -1
        }
        val objective = objIdx.takeIf { it >= 0 }?.let { messages[it] }

        val groups = CompactionSupport.groupProtocolUnits(messages.filterIndexed { idx, _ -> idx != objIdx && idx != priorSummaryIdx })
        val objChars = objective?.let { CompactionSupport.estimateMessageChars(it, config.imageCharEstimate) } ?: 0
        val pinObjectiveSeparately = objective != null && (llmSummarizer == null || objChars <= (hysteresisTarget * 35) / 100)
        val effectivePinned = if (pinObjectiveSeparately) objective else null

        val (prefixGroups, rawTailGroups) = splitForBudget(groups, effectivePinned, hysteresisTarget)
        val rawTail = rawTailGroups.flatten()
        val maxTailChars = computeTailBudget(hysteresisTarget, effectivePinned, hasSummary = true)
        val (boundedTail, tailFoldedOrClipped) = prepareRetainedTail(rawTail, maxTailChars)
        val compactedPrefix = buildList {
            if (!pinObjectiveSeparately && objective != null) add(objective)
            addAll(prefixGroups.flatten())
            if (tailFoldedOrClipped && (llmSummarizer != null || boundedTail.isEmpty())) addAll(rawTail)
        }
        val used = CompactionSupport.estimateTotalChars(boundedTail, config.imageCharEstimate) +
            (effectivePinned?.let { CompactionSupport.estimateMessageChars(it, config.imageCharEstimate) } ?: 0)
        val summaryCeiling = (hysteresisTarget - used).coerceAtLeast(minOf(targetMaxChars - used, 512)).coerceAtLeast(256)
        val summaryBudget = minOf(config.maxSummaryUtf8Bytes, summaryCeiling)
        val llmInputBudget = minOf(maxOf(config.llmMaxInputChars, targetMaxChars), MAX_DYNAMIC_LLM_INPUT_CHARS)

        val (summary, mode, summarizerUsage) = produceLayer2Summary(
            objective, pinObjectiveSeparately, priorSummary, compactedPrefix, evidence, board, summaryBudget, llmInputBudget,
        )
        val assembled = buildList {
            if (effectivePinned != null) add(effectivePinned)
            if (summary.isNotBlank()) add(ModelMessage(role = "user", content = summary))
            addAll(boundedTail)
        }
        val safe = if (CompactionSupport.hasBalancedToolPairs(assembled)) assembled
        else listOfNotNull(effectivePinned, summary.takeIf { it.isNotBlank() }?.let { ModelMessage(role = "user", content = it) })
        return CompactionResult(safe, compactedPrefix.size + if (priorSummary != null) 1 else 0, summary, mode, summarizerUsage)
    }

    private fun prepareRetainedTail(rawTail: List<ModelMessage>, maxTailChars: Int): Pair<List<ModelMessage>, Boolean> {
        if (rawTail.isEmpty()) return emptyList<ModelMessage>() to false
        val keepImages = selectRetainedImagePositions(rawTail, config.maxRetainedImages)
        val imgCapped = rawTail.mapIndexed { idx, msg -> pruneMessageImages(idx, msg, keepImages) }
        val stripped = imgCapped.map(CompactionSupport::stripRetainedTailReasoning)
        val clipped = CompactionSupport.clipOversizedTail(stripped, maxTailChars, config.imageCharEstimate)
        val fits = CompactionSupport.estimateTotalChars(clipped, config.imageCharEstimate) <= maxTailChars
        return if (fits) clipped to (clipped != stripped) else emptyList<ModelMessage>() to true
    }

    private suspend fun produceLayer2Summary(
        objective: ModelMessage?,
        pinObjectiveSeparately: Boolean,
        priorSummary: String?,
        compactedPrefix: List<ModelMessage>,
        evidence: ExecutionEvidenceSnapshot?,
        board: BoardSnapshot?,
        summaryBudget: Int,
        llmInputBudget: Int,
    ): Triple<String, String, cc.noharry.agent.Usage?> {
        val llmOut = llmSummarizer?.summarize(
            objective = if (pinObjectiveSeparately) objective else null,
            priorSummary = priorSummary,
            compactedMessages = compactedPrefix,
            maxSummaryUtf8Bytes = summaryBudget,
            inputBudgetCharsOverride = llmInputBudget,
        )
        if (llmOut != null) {
            return Triple(
                CompactionSupport.renderLlmBackedSummary(llmOut.body, evidence, board, summaryBudget),
                MODE_LLM_SUMMARY,
                llmOut.usage,
            )
        }
        val fallbackInput = buildList {
            if (!priorSummary.isNullOrBlank()) add(ModelMessage(role = "user", content = priorSummary))
            addAll(compactedPrefix)
        }
        return Triple(
            CompactionSupport.renderStructuredSummary(objective, evidence, board, fallbackInput, summaryBudget, config.previewChars),
            MODE_STRUCTURED_SUMMARY,
            null,
        )
    }

    private fun computeTailBudget(targetChars: Int, pinnedObjective: ModelMessage?, hasSummary: Boolean): Int {
        val objChars = pinnedObjective?.let { CompactionSupport.estimateMessageChars(it, config.imageCharEstimate) } ?: 0
        val avail = (targetChars - objChars).coerceAtLeast(256)
        if (!hasSummary) return avail
        val tailPercent = if (avail < 3_000) 30 else 45
        return (avail * tailPercent / 100).coerceAtLeast(180)
    }

    private fun splitForBudget(
        groups: List<List<ModelMessage>>,
        pinnedObjective: ModelMessage?,
        targetChars: Int,
    ): Pair<List<List<ModelMessage>>, List<List<ModelMessage>>> {
        if (groups.isEmpty()) return emptyList<List<ModelMessage>>() to emptyList()
        if (groups.size == 1) {
            val onlyChars = CompactionSupport.estimateTotalChars(groups[0], config.imageCharEstimate)
            return if (onlyChars > targetChars) groups to emptyList() else emptyList<List<ModelMessage>>() to groups
        }
        val maxTailChars = computeTailBudget(targetChars, pinnedObjective, hasSummary = true)
        val maxTailGroups = minOf(config.retainedTailGroups, groups.size - 1)

        var tailCount = 0
        var tailChars = 0
        for (i in groups.lastIndex downTo (groups.size - maxTailGroups)) {
            val gChars = CompactionSupport.estimateTotalChars(
                groups[i].map(CompactionSupport::stripRetainedTailReasoning),
                config.imageCharEstimate,
            )
            if (tailCount > 0 && tailChars + gChars > maxTailChars) break
            tailCount += 1
            tailChars += gChars
        }
        if (tailCount == 0) tailCount = 1
        val split = (groups.size - tailCount).coerceAtLeast(0)
        return groups.subList(0, split) to groups.subList(split, groups.size)
    }

    private suspend fun tryLayer3Remote(request: CompactionRequest, structuredContext: String): CompactionResult? {
        val candidate = runCatching { remoteProvider?.compact(request, structuredContext) }.getOrNull() ?: return null
        if (candidate.messages.isEmpty()) return null
        if (!CompactionSupport.hasBalancedToolPairs(candidate.messages)) return null
        return candidate.copy(mode = MODE_REMOTE)
    }

    private fun selectRetainedImagePositions(messages: List<ModelMessage>, limit: Int): Set<Pair<Int, Int>> {
        if (limit <= 0) return emptySet()
        val kept = LinkedHashSet<Pair<Int, Int>>()
        for (msgIdx in messages.lastIndex downTo 0) {
            val imgs = messages[msgIdx].images
            for (imgIdx in imgs.lastIndex downTo 0) {
                kept += (msgIdx to imgIdx)
                if (kept.size >= limit) return kept
            }
        }
        return kept
    }

    companion object {
        const val MODE_UNCHANGED: String = "UNCHANGED"
        const val MODE_MICRO_PRUNE: String = "MICRO_PRUNE"
        const val MODE_LLM_SUMMARY: String = "LLM_SUMMARY"
        const val MODE_STRUCTURED_SUMMARY: String = "STRUCTURED_SUMMARY"
        const val MODE_REMOTE: String = "REMOTE"
        private const val MAX_DYNAMIC_LLM_INPUT_CHARS: Int = 360_000
        private val SOURCE_READ_TOOL_NAMES: Set<String> = setOf("read_file", "read", "view_file", "read_document")
    }
}
