@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.tools

import cc.noharry.agent.spi.RuntimeCommitStatus
import cc.noharry.agent.spi.reliability.RuntimeErrorCode
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

internal sealed interface AliasNormalizationResult {
    data class Normalized(val canonicalJson: String, val remappedCount: Int = 0) : AliasNormalizationResult
    data class Conflict(val aliasKey: String, val canonicalKey: String) : AliasNormalizationResult
}

/**
 * Normalizes top-level JSON arguments according to [parameterAliases] (`alias -> canonical`)
 * prior to approval freezing, policy evaluation, and provider invocation.
 * Rejects payloads that specify both an alias and its canonical parameter (or two aliases for the same target).
 */
internal fun normalizeToolArguments(
    rawArgumentsJson: String,
    parameterAliases: Map<String, String>,
): AliasNormalizationResult {
    if (parameterAliases.isEmpty()) {
        return AliasNormalizationResult.Normalized(canonicalActionArguments(rawArgumentsJson))
    }
    val parsed = runCatching { Json.parseToJsonElement(rawArgumentsJson) }.getOrNull()
        ?: return AliasNormalizationResult.Normalized(rawArgumentsJson.trim())
    val obj = parsed as? JsonObject
        ?: return AliasNormalizationResult.Normalized(canonicalJsonElement(parsed))

    val normalized = LinkedHashMap<String, JsonElement>(obj.size)
    var remapped = 0
    for ((rawKey, value) in obj.entries) {
        val mapped = parameterAliases[rawKey]?.trim()?.takeIf { it.isNotEmpty() }
        val targetKey = mapped ?: rawKey
        if (targetKey in normalized) {
            if (normalized[targetKey] == value) {
                if (mapped != null && mapped != rawKey) remapped += 1
                continue
            }
            val aliasKey = if (mapped != null) rawKey else parameterAliases.entries.firstOrNull { it.value == targetKey }?.key ?: rawKey
            return AliasNormalizationResult.Conflict(aliasKey = aliasKey, canonicalKey = targetKey)
        }
        if (mapped != null && mapped != rawKey) remapped += 1
        normalized[targetKey] = value
    }
    return AliasNormalizationResult.Normalized(canonicalJsonElement(JsonObject(normalized)), remapped)
}

internal fun conflictingAliasResult(toolName: String, aliasKey: String, canonicalKey: String): String = buildJsonObject {
    put("ok", false)
    put("code", RuntimeErrorCode.SCHEMA_VALIDATION_FAILED.wireCode)
    put("tool", toolName)
    put("message", "Tool '$toolName' received conflicting parameters '$aliasKey' and '$canonicalKey'; pass only '$canonicalKey'.")
    put("commitStatus", RuntimeCommitStatus.NOT_COMMITTED.name)
    put("retryable", false)
}.toString()
