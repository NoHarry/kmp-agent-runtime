package cc.noharry.agent.runtime.session

import cc.noharry.agent.Usage
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.model.ModelMessage
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put

/** Compact JSON serializer for durable `.flog` `v2.compaction.checkpoint` events. */
internal object CompactionCheckpointCodec {
    fun encode(e: KernelEvent.CompactionCheckpoint): JsonObject = buildJsonObject {
        put("turnId", e.turnId.value)
        put("round", e.round)
        put("mode", e.mode)
        put("summaryChars", e.summaryChars)
        put("beforeChars", e.beforeChars)
        put("afterChars", e.afterChars)
        e.summarizerUsage?.let { u ->
            put("summarizerUsage", buildJsonObject {
                put("in", u.inputTokens)
                put("out", u.outputTokens)
                put("reason", u.reasoningTokens)
                put("cr", u.cacheReadTokens)
                put("cw", u.cacheWriteTokens)
            })
        }
        put("messages", buildJsonArray {
            for (msg in e.messages) {
                add(encodeMessage(msg))
            }
        })
    }

    fun decode(o: JsonObject): KernelEvent.CompactionCheckpoint {
        val turnId = TurnId(o.reqStr("turnId"))
        val round = o.int("round") ?: 0
        val mode = o.str("mode") ?: "COMPACTED"
        val summaryChars = o.int("summaryChars") ?: 0
        val beforeChars = o.int("beforeChars") ?: 0
        val afterChars = o.int("afterChars") ?: 0
        val summarizerUsage = o["summarizerUsage"]?.jsonObject?.let { u ->
            Usage(
                inputTokens = u.int("in") ?: 0,
                outputTokens = u.int("out") ?: 0,
                reasoningTokens = u.int("reason") ?: 0,
                cacheReadTokens = u.int("cr") ?: 0,
                cacheWriteTokens = u.int("cw") ?: 0,
            )
        }
        val messages = (o["messages"] as? JsonArray)?.mapNotNull { el ->
            (el as? JsonObject)?.let(::decodeMessage)
        }.orEmpty()
        return KernelEvent.CompactionCheckpoint(
            turnId = turnId,
            round = round,
            mode = mode,
            messages = messages,
            summaryChars = summaryChars,
            beforeChars = beforeChars,
            afterChars = afterChars,
            summarizerUsage = summarizerUsage,
        )
    }

    private fun encodeMessage(m: ModelMessage): JsonObject = buildJsonObject {
        put("role", m.role)
        put("content", m.content)
        m.toolCallId?.let { put("toolCallId", it) }
        m.toolName?.let { put("toolName", it) }
        m.toolArgumentsJson?.let { put("toolArgumentsJson", it) }
        if (m.assistantText.isNotEmpty()) put("assistantText", m.assistantText)
        m.reasoningContent?.let { put("reasoningContent", it) }
        m.thinkingSignature?.let { put("thinkingSignature", it) }
    }

    private fun decodeMessage(o: JsonObject): ModelMessage? {
        val role = o.str("role") ?: return null
        return ModelMessage(
            role = role,
            content = o.str("content") ?: "",
            toolCallId = o.str("toolCallId"),
            toolName = o.str("toolName"),
            toolArgumentsJson = o.str("toolArgumentsJson"),
            assistantText = o.str("assistantText") ?: "",
            reasoningContent = o.str("reasoningContent"),
            thinkingSignature = o.str("thinkingSignature"),
        )
    }

    private fun JsonObject.str(k: String): String? = (this[k] as? JsonPrimitive)?.takeIf { it.isString }?.content
    private fun JsonObject.reqStr(k: String): String = str(k) ?: error("Missing '$k'")
    private fun JsonObject.int(k: String): Int? = this[k]?.jsonPrimitive?.intOrNull
}
