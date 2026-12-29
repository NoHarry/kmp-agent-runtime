@file:OptIn(cc.noharry.agent.spi.InternalAgentRuntimeApi::class)

package cc.noharry.agent.models

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.longOrNull

/**
 * Pure-KMP model context-window catalog backed by [EmbeddedServicesCatalog] (`services.json`) plus
 * conservative family heuristics, shared across JVM, Android, and iOS hosts.
 */
object ModelContextWindowCatalog {
    private data class CatalogIndex(
        val byProviderAndModel: Map<Pair<String, String>, Long>,
        val byModelOnly: Map<String, Long>,
    )

    private val index: CatalogIndex by lazy(::loadCatalogIndex)

    /** Resolves context window tokens from explicit override, embedded `services.json`, or conservative family heuristics. */
    fun resolve(
        providerId: String,
        modelId: String,
        explicitOverride: Long? = null,
    ): Long? {
        explicitOverride?.takeIf { it > 0L }?.let { return it }
        val normalizedProvider = providerId.trim().lowercase()
        val normalizedModel = modelId.trim().lowercase()
        if (normalizedModel.isEmpty()) return null
        if (normalizedProvider.startsWith("ollama")) {
            return inferOllamaHeuristic(normalizedModel)
        }
        lookupFromCatalog(providerId, modelId)?.let { return it }
        return inferHeuristic(normalizedProvider, normalizedModel)
    }

    /** Exact/alias lookup strictly against embedded `services.json` (returns null if model is unlisted). */
    fun lookupFromCatalog(providerId: String, modelId: String): Long? {
        val rawModel = modelId.trim().lowercase()
        if (rawModel.isEmpty()) return null
        val canonicalProvider = ModelProviderCatalog.find(providerId)?.id?.lowercase() ?: providerId.trim().lowercase()
        val candidates = modelIdCandidates(rawModel)
        for (m in candidates) {
            index.byProviderAndModel[canonicalProvider to m]?.let { return it }
        }
        for (m in candidates) {
            index.byModelOnly[m]?.let { return it }
        }
        return null
    }

    /** Converts a token window + trigger threshold ratio into a safe `maxHistoryChars` budget. */
    fun recommendedHistoryChars(
        contextWindowTokens: Long,
        thresholdRatio: Double = DEFAULT_THRESHOLD_RATIO,
        charsPerToken: Double = DEFAULT_CHARS_PER_TOKEN,
    ): Int {
        val clampedRatio = thresholdRatio.coerceIn(0.2, 0.95)
        val clampedDensity = charsPerToken.coerceIn(1.5, 5.0)
        return (contextWindowTokens.toDouble() * clampedRatio * clampedDensity)
            .toLong()
            .coerceIn(MIN_HISTORY_CHARS, MAX_HISTORY_CHARS)
            .toInt()
    }

    private fun inferOllamaHeuristic(lowerModel: String): Long = when {
        "deepseek" in lowerModel -> 131_072L
        "qwen3" in lowerModel || "qwen2.5" in lowerModel -> 131_072L
        "llama-3" in lowerModel || "llama3" in lowerModel -> 131_072L
        "gemma" in lowerModel -> 131_072L
        else -> 65_536L
    }

    private fun inferHeuristic(lowerProvider: String, lowerModel: String): Long? = when {
        "claude" in lowerModel -> 200_000L
        "gemini-2" in lowerModel || "gemini-3" in lowerModel -> 1_048_576L
        "gpt-6" in lowerModel -> 1_000_000L
        "gpt-5" in lowerModel -> 400_000L
        "gpt-4o" in lowerModel || "gpt-4.1" in lowerModel || lowerModel.startsWith("o3") || lowerModel.startsWith("o4") -> 128_000L
        "deepseek-v4" in lowerModel || "deepseek-flash" in lowerModel ->
            if (lowerProvider == "deepseek") 1_048_576L else 131_072L
        "deepseek" in lowerModel -> 131_072L
        "qwen" in lowerModel -> 131_072L
        "minimax" in lowerModel || "glm" in lowerModel || "kimi" in lowerModel -> 131_072L
        else -> null
    }

    private fun modelIdCandidates(lowerModel: String): List<String> = buildList {
        add(lowerModel)
        val withoutTag = lowerModel.substringBefore(':')
        if (withoutTag != lowerModel && withoutTag.isNotEmpty()) add(withoutTag)
        val afterSlash = lowerModel.substringAfterLast('/')
        if (afterSlash != lowerModel && afterSlash.isNotEmpty()) add(afterSlash)
        val afterSlashNoTag = afterSlash.substringBefore(':')
        if (afterSlashNoTag != afterSlash && afterSlashNoTag.isNotEmpty()) add(afterSlashNoTag)
    }

    private fun loadCatalogIndex(): CatalogIndex {
        val byPair = LinkedHashMap<Pair<String, String>, Long>()
        val byModel = LinkedHashMap<String, Long>()
        val root = runCatching { Json.parseToJsonElement(EmbeddedServicesCatalog.json) as? JsonObject }.getOrNull()
            ?: return CatalogIndex(emptyMap(), emptyMap())
        val services = root["services"] as? JsonArray ?: return CatalogIndex(emptyMap(), emptyMap())
        for (srvEl in services) {
            val srv = srvEl as? JsonObject ?: continue
            val srvId = (srv["id"] as? JsonPrimitive)?.contentOrNull?.trim()?.lowercase().orEmpty()
            val models = srv["models"] as? JsonArray ?: continue
            indexServiceModels(srvId, models, byPair, byModel)
        }
        return CatalogIndex(byPair, byModel)
    }

    private fun indexServiceModels(
        srvId: String,
        models: JsonArray,
        byPair: MutableMap<Pair<String, String>, Long>,
        byModel: MutableMap<String, Long>,
    ) {
        for (mEl in models) {
            val mObj = mEl as? JsonObject ?: continue
            val ctx = (mObj["contextWindow"] as? JsonPrimitive)?.longOrNull?.takeIf { it > 0L } ?: continue
            val id = (mObj["id"] as? JsonPrimitive)?.contentOrNull?.trim()?.lowercase().orEmpty()
            val aliases = (mObj["aliases"] as? JsonArray)?.mapNotNull {
                (it as? JsonPrimitive)?.contentOrNull?.trim()?.lowercase()?.takeIf(String::isNotEmpty)
            }.orEmpty()
            for (name in (listOf(id) + aliases).filter { it.isNotEmpty() }) {
                if (srvId.isNotEmpty() && (srvId to name) !in byPair) byPair[srvId to name] = ctx
                if (name !in byModel) byModel[name] = ctx
            }
        }
    }

    const val DEFAULT_THRESHOLD_RATIO: Double = 0.80
    const val DEFAULT_CHARS_PER_TOKEN: Double = 3.5
    private const val MIN_HISTORY_CHARS: Long = 8_000L
    private const val MAX_HISTORY_CHARS: Long = 2_000_000L
}
