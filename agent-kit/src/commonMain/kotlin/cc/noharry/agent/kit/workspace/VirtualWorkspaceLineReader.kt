@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.workspace

import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.vfs.VfsReadResult
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

internal sealed interface StreamedWorkspaceRead {
    data class Success(
        val content: String,
        val endLine: Int,
        val totalLines: Int,
        val totalLinesExact: Boolean,
        val truncated: Boolean,
        val contentTruncated: Boolean,
        val lineTruncated: Boolean,
        val scanTruncated: Boolean,
        val revision: String?,
    ) : StreamedWorkspaceRead

    data class Error(val result: ToolCallResult) : StreamedWorkspaceRead
}

internal suspend fun streamWorkspaceFileLines(
    workspace: VirtualWorkspaceAdapter,
    path: String,
    startLine: Int,
    limit: Int,
    options: WorkspaceBasicToolOptions,
): StreamedWorkspaceRead {
    val collector = WorkspaceLineSliceCollector(startLine, limit, options.maxReadContentChars, options.maxReadLineChars)
    var offset = 0L
    var revision: String? = null
    var revisionCaptured = false
    var scanTruncated = false
    var stoppedEarly = false
    while (true) {
        when (val res = workspace.read(path, offset = offset, maxBytes = options.readChunkBytes)) {
            is VfsReadResult.Found -> {
                if (!revisionCaptured) {
                    revision = res.revision
                    revisionCaptured = true
                } else if (revision != res.revision) {
                    revision = null
                }
                if (res.text.isNotEmpty()) collector.appendChunk(res.text)
                offset += res.bytesRead.toLong()
                if (res.bytesRead <= 0 || offset >= res.totalBytes) break
                if (res.totalBytes > options.earlyStopLineCountThresholdBytes && collector.hasCompletedWindow()) {
                    stoppedEarly = true
                    break
                }
                if (offset >= options.maxReadScanBytes) {
                    scanTruncated = true
                    break
                }
            }
            VfsReadResult.NotFound -> return StreamedWorkspaceRead.Error(wsRejected("PATH_NOT_FOUND", "File '$path' not found."))
            VfsReadResult.InvalidPath -> return StreamedWorkspaceRead.Error(wsRejected("PATH_INVALID", "Invalid file path '$path'."))
            VfsReadResult.ReadDenied -> return StreamedWorkspaceRead.Error(wsRejected("READ_DENIED", "Read denied for '$path'."))
            VfsReadResult.BinaryUnsupported -> return StreamedWorkspaceRead.Error(wsRejected("BINARY_FILE", "Binary file cannot be read as UTF-8 text."))
            is VfsReadResult.Error -> return StreamedWorkspaceRead.Error(wsRejected(res.code, res.message))
        }
    }
    if (!stoppedEarly) collector.finishEof() else collector.flushPartialCurrentLine()
    return collector.toSuccess(revision, scanTruncated, stoppedEarly)
}

internal fun buildReadPayload(
    path: String,
    startLine: Int,
    streamed: StreamedWorkspaceRead.Success,
    extra: Map<String, JsonElement>,
): JsonObject = buildJsonObject {
    put("ok", true)
    put("path", path)
    put("start_line", startLine)
    put("end_line", streamed.endLine)
    put("total_lines", streamed.totalLines)
    put("total_lines_exact", streamed.totalLinesExact)
    put("truncated", streamed.truncated)
    if (streamed.contentTruncated) put("content_truncated", true)
    if (streamed.lineTruncated) put("line_truncated", true)
    if (streamed.scanTruncated) put("scan_truncated", true)
    streamed.revision?.let { put("revision", it) }
    put("content", streamed.content)
    val hasMoreLines = streamed.contentTruncated || streamed.scanTruncated || !streamed.totalLinesExact || streamed.endLine < streamed.totalLines
    if (hasMoreLines && streamed.endLine >= startLine) {
        put("hint", "File output truncated; pass start_line=${streamed.endLine + 1} to read further.")
    }
    extra.forEach { (k, v) -> put(k, v) }
}

internal fun renderCompactReadFile(
    path: String,
    startLine: Int,
    streamed: StreamedWorkspaceRead.Success,
    extra: Map<String, JsonElement>,
): String = buildString {
    append("# ").append(path).append(" [lines ").append(startLine).append('-').append(streamed.endLine)
    append('/').append(streamed.totalLines)
    if (!streamed.totalLinesExact) append('+')
    streamed.revision?.let { append(", rev=").append(it) }
    if (streamed.truncated) append(", truncated")
    append("]\n")
    append(streamed.content)
    val hasMoreLines = streamed.contentTruncated || streamed.scanTruncated || !streamed.totalLinesExact || streamed.endLine < streamed.totalLines
    if (hasMoreLines && streamed.endLine >= startLine) {
        if (streamed.content.isNotEmpty()) append('\n')
        append("[truncated; pass start_line=").append(streamed.endLine + 1).append(" to read further]")
    }
    for ((k, v) in extra) {
        append("\n[").append(k).append("]: ").append(v.toString())
    }
}

private class WorkspaceLineSliceCollector(
    private val startLine: Int,
    limit: Int,
    private val maxContentChars: Int,
    private val maxLineChars: Int = 2_000,
) {
    private val endLineExclusive = startLine.toLong() + limit.toLong()
    private val selected = mutableListOf<String>()
    private val currentLine = StringBuilder()
    private var currentLineNo = 1L
    private var hasCharsInLine = false
    private var currentLineTruncated = false
    private var anyLineTruncated = false
    private var selectedChars = 0
    private var contentTruncated = false
    private var totalLines = 0

    fun hasCompletedWindow(): Boolean = currentLineNo >= endLineExclusive || contentTruncated

    fun appendChunk(text: String) {
        var i = 0
        while (i < text.length) {
            val nl = text.indexOf('\n', i)
            if (nl < 0) {
                appendSegment(text, i, text.length)
                return
            }
            appendSegment(text, i, nl)
            finishLine()
            i = nl + 1
        }
    }

    fun finishEof() {
        if (hasCharsInLine) finishLine()
    }

    fun flushPartialCurrentLine() {
        if (hasCharsInLine && currentLineNo in startLine.toLong() until endLineExclusive && currentLine.isNotEmpty()) {
            finishLine()
        }
    }

    fun toSuccess(revision: String?, scanTruncated: Boolean, stoppedEarly: Boolean): StreamedWorkspaceRead.Success {
        val endLine = if (selected.isEmpty()) minOf(startLine - 1, totalLines) else startLine + selected.size - 1
        val totalLinesExact = !scanTruncated && !stoppedEarly
        val truncated = contentTruncated || anyLineTruncated || scanTruncated || stoppedEarly || endLine < totalLines
        return StreamedWorkspaceRead.Success(
            content = selected.joinToString("\n"),
            endLine = endLine,
            totalLines = totalLines,
            totalLinesExact = totalLinesExact,
            truncated = truncated,
            contentTruncated = contentTruncated,
            lineTruncated = anyLineTruncated,
            scanTruncated = scanTruncated,
            revision = revision,
        )
    }

    private fun appendSegment(text: String, start: Int, end: Int) {
        if (end <= start) return
        hasCharsInLine = true
        if (currentLineNo !in startLine.toLong() until endLineExclusive || contentTruncated || currentLineTruncated) return
        val remainingBudget = maxContentChars - selectedChars - currentLine.length
        if (remainingBudget <= 0) {
            contentTruncated = true
            return
        }
        val lineRoom = if (maxLineChars > 0) (maxLineChars - currentLine.length).coerceAtLeast(0) else Int.MAX_VALUE
        val effectiveRoom = minOf(remainingBudget, lineRoom)
        if (effectiveRoom <= 0) {
            currentLineTruncated = true
            return
        }
        var take = minOf(end - start, effectiveRoom)
        if (take > 1 && take < end - start && text[start + take - 1].isHighSurrogate()) take -= 1
        currentLine.append(text, start, start + take)
        if (take < end - start) {
            if (lineRoom <= remainingBudget) currentLineTruncated = true else contentTruncated = true
        }
    }

    private fun finishLine() {
        totalLines += 1
        if (currentLineNo in startLine.toLong() until endLineExclusive) {
            if (currentLine.isNotEmpty() && currentLine[currentLine.length - 1] == '\r') {
                currentLine.setLength(currentLine.length - 1)
            }
            if (currentLineTruncated) {
                anyLineTruncated = true
                currentLine.append("... (line truncated to ").append(maxLineChars).append(" chars)")
            }
            if (!contentTruncated || currentLine.isNotEmpty() || selected.isEmpty()) {
                val numbered = "$currentLineNo: $currentLine"
                selected += numbered
                selectedChars += numbered.length + 1
            }
        }
        currentLine.setLength(0)
        hasCharsInLine = false
        currentLineTruncated = false
        currentLineNo += 1L
    }
}
