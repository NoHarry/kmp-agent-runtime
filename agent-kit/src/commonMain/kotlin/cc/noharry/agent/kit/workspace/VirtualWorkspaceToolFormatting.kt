@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.workspace

import cc.noharry.agent.spi.ToolAnnotations
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolOutcomeKind
import cc.noharry.agent.vfs.VfsListResult
import cc.noharry.agent.vfs.VfsReadResult
import cc.noharry.agent.vfs.VfsSearchResult
import cc.noharry.agent.vfs.VfsWriteMode
import cc.noharry.agent.vfs.VfsWriteResult
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.put

internal fun formatWorkspaceGrepResult(
    res: VfsSearchResult,
    contextLines: Int,
    options: WorkspaceBasicToolOptions,
): ToolCallResult = when (res) {
    is VfsSearchResult.Matches -> {
        val bounded = boundGrepMatches(res, contextLines, options.maxGrepOutputChars, options.maxGrepPreviewChars)
        wsOkJson(
            obj = buildJsonObject {
                put("ok", true)
                put("matches", bounded.array)
                put("scanned_bytes", res.scannedBytes)
                put("truncated", bounded.truncated)
                bounded.reason?.let { put("truncation_reason", it) }
                if (bounded.truncated) {
                    put("hint", "Results truncated (${bounded.reason}); narrow with 'path', 'include', or 'files_only: true'.")
                }
            },
            modelContent = bounded.modelText,
        )
    }
    VfsSearchResult.NotFound -> wsRejected("PATH_NOT_FOUND", "Search path not found.")
    VfsSearchResult.InvalidPath -> wsRejected("PATH_INVALID", "Invalid search path.")
    VfsSearchResult.InvalidPattern -> wsRejected("INVALID_PATTERN", "Invalid search pattern.")
    VfsSearchResult.BudgetExceeded -> wsOkJson(
        obj = buildJsonObject {
            put("ok", true)
            put("matches", buildJsonArray {})
            put("truncated", true)
            put("truncation_reason", "SCAN_BUDGET")
            put("hint", "Scan budget reached before matches were found; narrow with 'path' or 'include'.")
        },
        modelContent = "(no matches before SCAN_BUDGET; narrow with path or include)",
    )
    is VfsSearchResult.Error -> wsRejected(res.code, res.message)
}

internal fun renderCompactListDir(path: String?, res: VfsListResult.Entries): String {
    if (res.entries.isEmpty()) return "${path ?: "."}: (empty)"
    return buildString {
        path?.takeIf { it.isNotBlank() }?.let { append("# ").append(it).append('\n') }
        res.entries.forEachIndexed { idx, e ->
            if (idx > 0) append('\n')
            if (e.type == "dir") {
                append("d ").append(e.name).append('/')
            } else {
                append("f ").append(e.name)
                e.sizeBytes?.let { append(" (").append(it).append("B)") }
            }
        }
    }
}

internal suspend fun applyWorkspaceEdit(
    workspace: VirtualWorkspaceAdapter,
    path: String,
    oldText: String,
    newText: String,
    replaceAll: Boolean,
    maxBytes: Long,
): ToolCallResult {
    val cap = maxBytes.coerceIn(1L, Int.MAX_VALUE.toLong()).toInt()
    val text = when (val res = workspace.read(path, offset = 0L, maxBytes = cap)) {
        is VfsReadResult.Found -> {
            if (res.bytesRead.toLong() < res.totalBytes) {
                return wsRejected("FILE_TOO_LARGE", "File exceeds maximum editable size.")
            }
            res.text
        }
        VfsReadResult.NotFound -> return wsRejected("PATH_NOT_FOUND", "File '$path' not found.")
        VfsReadResult.InvalidPath -> return wsRejected("PATH_INVALID", "Invalid file path '$path'.")
        VfsReadResult.ReadDenied -> return wsRejected("READ_DENIED", "Read denied for '$path'.")
        VfsReadResult.BinaryUnsupported -> return wsRejected("BINARY_FILE", "Binary files cannot be edited as text.")
        is VfsReadResult.Error -> return wsRejected(res.code, res.message)
    }
    val occurrences = countOccurrences(text, oldText)
    if (occurrences == 0) return wsRejected("TEXT_NOT_FOUND", "Target 'old_string' not found in '$path'.")
    if (!replaceAll && occurrences > 1) {
        return wsRejected("AMBIGUOUS_MATCH", "Found $occurrences occurrences of 'old_string'; pass replace_all=true or add context.")
    }
    val updated = if (replaceAll) text.replace(oldText, newText) else text.replaceFirst(oldText, newText)
    return formatWorkspaceWriteResult(
        path,
        workspace.write(path, updated, mode = VfsWriteMode.OVERWRITE, requirePriorRead = true),
        occurrences,
    )
}

internal fun formatWorkspaceWriteResult(path: String, res: VfsWriteResult, replacements: Int? = null): ToolCallResult =
    when (res) {
        is VfsWriteResult.Written -> wsOkJson(buildJsonObject {
            put("ok", true)
            put("path", path)
            put("bytes_written", res.bytes)
            res.revision?.let { put("revision", it) }
            replacements?.let { put("replacements", it) }
        })
        VfsWriteResult.NotFound -> wsRejected("PATH_NOT_FOUND", "Target path not found.")
        VfsWriteResult.InvalidPath -> wsRejected("PATH_INVALID", "Invalid file path.")
        VfsWriteResult.Conflict -> wsRejected("REVISION_CONFLICT", "File changed since last read; re-read before editing.")
        VfsWriteResult.WriteDenied -> wsRejected("WRITE_DENIED", "Path is read-only or write is not allowed.")
        VfsWriteResult.BinaryUnsupported -> wsRejected("BINARY_FILE", "Binary files cannot be edited as text.")
        is VfsWriteResult.Error -> wsRejected(res.code, res.message)
    }

private data class BoundedGrep(
    val array: JsonArray,
    val truncated: Boolean,
    val reason: String?,
    val modelText: String,
)

private fun boundGrepMatches(
    res: VfsSearchResult.Matches,
    contextLines: Int,
    maxChars: Int,
    maxPreviewChars: Int,
): BoundedGrep {
    var usedChars = 0
    var outputTruncated = false
    val compact = StringBuilder()
    var lastPath: String? = null
    var matchCount = 0
    val array = buildJsonArray {
        for (m in res.matches) {
            val preview = clipPreview(m.preview, maxPreviewChars)
            val before = if (contextLines > 0) m.contextBefore.map { clipPreview(it, maxPreviewChars) } else emptyList()
            val after = if (contextLines > 0) m.contextAfter.map { clipPreview(it, maxPreviewChars) } else emptyList()
            val entryCost = m.path.length + preview.length + before.sumOf { it.length } + after.sumOf { it.length } + 48
            if (usedChars > 0 && usedChars + entryCost > maxChars) { outputTruncated = true; break }
            usedChars += entryCost
            matchCount += 1
            lastPath = appendCompactGrepMatch(compact, lastPath, m.path, m.line, preview, before, after)
            add(buildGrepMatchJson(m.path, m.line, preview, contextLines, before, after))
        }
    }
    val truncated = outputTruncated || res.truncated
    val reason = when {
        outputTruncated -> "OUTPUT_BUDGET"
        res.truncated -> res.truncationReason ?: "SCAN_BUDGET"
        else -> null
    }
    if (matchCount == 0) compact.append("(no matches)")
    if (truncated) compact.append("\n[truncated (").append(reason).append("); narrow with path, include, or files_only=true]")
    return BoundedGrep(array, truncated, reason, compact.toString())
}

private fun appendCompactGrepMatch(
    compact: StringBuilder,
    lastPath: String?,
    path: String,
    line: Int,
    preview: String,
    before: List<String>,
    after: List<String>,
): String {
    if (path != lastPath) {
        if (lastPath != null) compact.append('\n')
        compact.append(path)
        if (line > 0 || preview.isNotEmpty()) compact.append(':')
    }
    if (line > 0 || preview.isNotEmpty()) {
        before.forEach { compact.append("\n  - ").append(it) }
        compact.append("\n  ").append(line).append(": ").append(preview)
        after.forEach { compact.append("\n  - ").append(it) }
    }
    return path
}

private fun buildGrepMatchJson(
    path: String,
    line: Int,
    preview: String,
    contextLines: Int,
    before: List<String>,
    after: List<String>,
): JsonObject = buildJsonObject {
    put("path", path); put("line", line); put("preview", preview)
    if (contextLines > 0) {
        put("context_before", buildJsonArray { before.forEach { add(JsonPrimitive(it)) } })
        put("context_after", buildJsonArray { after.forEach { add(JsonPrimitive(it)) } })
    }
}

private fun clipPreview(raw: String, maxChars: Int): String =
    if (raw.length <= maxChars) raw else raw.take(maxChars) + "..."

private fun countOccurrences(text: String, needle: String): Int {
    var count = 0
    var pos = 0
    while (true) {
        val found = text.indexOf(needle, pos)
        if (found < 0) return count
        count += 1
        pos = found + needle.length
    }
}

internal fun wsOkJson(obj: JsonObject, modelContent: String? = null): ToolCallResult =
    ToolCallResult(success = true, resultJson = obj.toString(), modelContent = modelContent)

internal fun wsRejected(code: String, message: String): ToolCallResult = ToolCallResult(
    success = false,
    resultJson = buildJsonObject { put("ok", false); put("code", code); put("message", message) }.toString(),
    outcomeKind = ToolOutcomeKind.DOMAIN_REJECTED,
)

internal fun JsonObject.wsStr(key: String): String? =
    (this[key] as? JsonPrimitive)?.contentOrNull?.trim()?.takeIf { it.isNotEmpty() }

internal fun JsonObject.wsRawStr(key: String): String? =
    (this[key] as? JsonPrimitive)?.contentOrNull

internal fun JsonObject.wsInt(key: String): Int? =
    (this[key] as? JsonPrimitive)?.intOrNull

internal fun JsonObject.wsBool(key: String): Boolean? =
    (this[key] as? JsonPrimitive)?.booleanOrNull

private val WS_READ_ONLY_ANNOTATIONS = ToolAnnotations(readOnlyHint = true, destructiveHint = false, idempotentHint = true)
private val WS_MUTATING_ANNOTATIONS = ToolAnnotations(readOnlyHint = false, destructiveHint = true)

internal val WORKSPACE_BASIC_DESCRIPTORS: List<ToolDescriptor> = listOf(
    ToolDescriptor(
        name = VirtualWorkspaceToolProvider.TOOL_LIST_DIR,
        description = "List workspace directory entries.",
        inputSchemaJson = """{"type":"object","properties":{"path":{"type":"string"}}}""",
        effectKind = "READ_ONLY",
        annotations = WS_READ_ONLY_ANNOTATIONS,
        parameterAliases = mapOf("dir" to "path", "directory" to "path"),
    ),
    ToolDescriptor(
        name = VirtualWorkspaceToolProvider.TOOL_READ_FILE,
        description = "Read a workspace file with line numbers (defaults to lines 1..2000, bounded at 50 KB and 2000 chars/line; pass start_line/end_line for targeted ranges).",
        inputSchemaJson = """{"type":"object","required":["path"],"properties":{"path":{"type":"string"},"start_line":{"type":"integer"},"end_line":{"type":"integer"},"limit":{"type":"integer"}}}""",
        effectKind = "READ_ONLY",
        annotations = WS_READ_ONLY_ANNOTATIONS,
        parameterAliases = mapOf("file_path" to "path", "offset" to "start_line"),
    ),
    ToolDescriptor(
        name = VirtualWorkspaceToolProvider.TOOL_GREP,
        description = "Search text or regex matches across workspace files.",
        inputSchemaJson = """{"type":"object","properties":{"pattern":{"type":"string"},"query":{"type":"string"},"path":{"type":"string"},"case_sensitive":{"type":"boolean"},"ignore_case":{"type":"boolean"},"include":{"type":"string"},"exclude":{"type":"string"},"context_lines":{"type":"integer"},"files_only":{"type":"boolean"},"limit":{"type":"integer"}}}""",
        effectKind = "READ_ONLY",
        annotations = WS_READ_ONLY_ANNOTATIONS,
        parameterAliases = mapOf("dir" to "path"),
    ),
    ToolDescriptor(
        name = VirtualWorkspaceToolProvider.TOOL_WRITE_FILE,
        description = "Write or append UTF-8 text to a writable workspace file.",
        inputSchemaJson = """{"type":"object","required":["path","content"],"properties":{"path":{"type":"string"},"content":{"type":"string"},"mode":{"type":"string","enum":["overwrite","append","create"]}}}""",
        effectKind = "MUTATING",
        annotations = WS_MUTATING_ANNOTATIONS,
        parameterAliases = mapOf("file_path" to "path", "text" to "content"),
    ),
    ToolDescriptor(
        name = VirtualWorkspaceToolProvider.TOOL_EDIT_FILE,
        description = "Replace exact text in a writable workspace file with optimistic revision verification.",
        inputSchemaJson = """{"type":"object","required":["path","old_string","new_string"],"properties":{"path":{"type":"string"},"old_string":{"type":"string"},"new_string":{"type":"string"},"replace_all":{"type":"boolean"}}}""",
        effectKind = "MUTATING",
        annotations = WS_MUTATING_ANNOTATIONS,
        parameterAliases = mapOf("file_path" to "path", "old_text" to "old_string", "new_text" to "new_string"),
    ),
)
