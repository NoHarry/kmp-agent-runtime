package cc.noharry.agent.vfs.patch

/**
 * Pure-KMP Myers O((N+M)*D) diff and multi-hunk unified diff (`@@ -a,b +c,d @@`, 3 lines context)
 * engine for [TextEditPlanner.buildSimpleDiff]. Falls back safely to a bounded single-span diff
 * when edit distance exceeds [MAX_MYERS_D].
 */
internal object UnifiedDiffEngine {
    private const val DEFAULT_CONTEXT_LINES = 3
    private const val MAX_MYERS_D = 1024

    private enum class OpKind(val prefix: Char) { EQUAL(' '), DELETE('-'), INSERT('+') }
    private data class DiffOp(val kind: OpKind, val line: String)
    private data class IndexedOp(val kind: OpKind, val line: String, val oldLine: Int, val newLine: Int)

    fun buildUnifiedDiff(
        path: String,
        oldText: String?,
        newText: String,
        maxDiffPreviewChars: Int = 6_144,
        contextLines: Int = DEFAULT_CONTEXT_LINES,
    ): String {
        val (oldLines, newLines) = splitComparableLines(oldText, newText)
        val sb = StringBuilder()
        sb.append("--- ").append(if (oldText == null) "/dev/null" else "a/$path").append('\n')
        sb.append("+++ b/").append(path).append('\n')
        val ops = computeEditScript(oldLines, newLines)
        val indexed = indexOps(ops)
        val hunks = groupHunks(indexed, contextLines.coerceAtLeast(0))
        for (hunk in hunks) {
            appendHunk(sb, indexed, hunk.first, hunk.last, contextLines.coerceAtLeast(0))
            if (sb.length > maxDiffPreviewChars) break
        }
        return if (sb.length > maxDiffPreviewChars) {
            sb.substring(0, maxDiffPreviewChars) + "\n... [diff truncated]"
        } else {
            sb.toString().trimEnd('\n')
        }
    }

    private fun splitComparableLines(oldText: String?, newText: String): Pair<List<String>, List<String>> {
        val oldLines = splitLogicalLines(oldText)
        val newLines = splitLogicalLines(newText)
        if (oldText != null && oldText != newText && oldLines == newLines) {
            return oldText.lines() to newText.lines()
        }
        return oldLines to newLines
    }

    private fun splitLogicalLines(text: String?): List<String> {
        if (text == null || text.isEmpty()) return emptyList()
        val norm = text.replace("\r\n", "\n")
        val trimmed = if (norm.endsWith('\n')) norm.dropLast(1) else norm
        return trimmed.split('\n')
    }

    private fun computeEditScript(oldLines: List<String>, newLines: List<String>): List<DiffOp> {
        var prefix = 0
        while (prefix < oldLines.size && prefix < newLines.size && oldLines[prefix] == newLines[prefix]) prefix++
        var oldEnd = oldLines.size
        var newEnd = newLines.size
        while (oldEnd > prefix && newEnd > prefix && oldLines[oldEnd - 1] == newLines[newEnd - 1]) {
            oldEnd--
            newEnd--
        }
        val coreOld = oldLines.subList(prefix, oldEnd)
        val coreNew = newLines.subList(prefix, newEnd)
        val coreOps = myersCore(coreOld, coreNew)
        return buildList(prefix + coreOps.size + (oldLines.size - oldEnd)) {
            for (i in 0 until prefix) add(DiffOp(OpKind.EQUAL, oldLines[i]))
            addAll(coreOps)
            for (i in oldEnd until oldLines.size) add(DiffOp(OpKind.EQUAL, oldLines[i]))
        }
    }

    private fun myersCore(a: List<String>, b: List<String>): List<DiffOp> {
        val n = a.size
        val m = b.size
        if (n == 0) return b.map { DiffOp(OpKind.INSERT, it) }
        if (m == 0) return a.map { DiffOp(OpKind.DELETE, it) }
        val maxD = minOf(n + m, MAX_MYERS_D)
        val offset = maxD
        val v = IntArray(2 * maxD + 1)
        val trace = ArrayList<IntArray>()
        var x0 = 0
        while (x0 < n && x0 < m && a[x0] == b[x0]) x0++
        v[offset] = x0
        if (x0 >= n && x0 >= m) return a.map { DiffOp(OpKind.EQUAL, it) }
        for (d in 1..maxD) {
            trace.add(v.copyOfRange(offset - (d - 1), offset + d))
            if (advanceDiagonalStep(a, b, d, offset, v)) return backtrack(a, b, trace, d)
        }
        return buildList(n + m) {
            a.forEach { add(DiffOp(OpKind.DELETE, it)) }
            b.forEach { add(DiffOp(OpKind.INSERT, it)) }
        }
    }

    private fun advanceDiagonalStep(a: List<String>, b: List<String>, d: Int, offset: Int, v: IntArray): Boolean {
        val n = a.size
        val m = b.size
        var k = -d
        while (k <= d) {
            val down = k == -d || (k != d && v[offset + k - 1] < v[offset + k + 1])
            var x = if (down) v[offset + k + 1] else v[offset + k - 1] + 1
            var y = x - k
            while (x < n && y < m && a[x] == b[y]) {
                x++
                y++
            }
            v[offset + k] = x
            if (x >= n && y >= m) return true
            k += 2
        }
        return false
    }

    private fun backtrack(a: List<String>, b: List<String>, trace: List<IntArray>, finalD: Int): List<DiffOp> {
        val ops = ArrayList<DiffOp>(a.size + b.size)
        var x = a.size
        var y = b.size
        for (d in finalD downTo 1) {
            val prev = trace[d - 1]
            val prevOff = d - 1
            val k = x - y
            val down = k == -d || (k != d && prev[prevOff + k - 1] < prev[prevOff + k + 1])
            val prevK = if (down) k + 1 else k - 1
            val prevX = prev[prevOff + prevK]
            val prevY = prevX - prevK
            while (x > prevX && y > prevY) {
                ops.add(DiffOp(OpKind.EQUAL, a[x - 1]))
                x--
                y--
            }
            ops.add(if (x == prevX) DiffOp(OpKind.INSERT, b[prevY]) else DiffOp(OpKind.DELETE, a[prevX]))
            x = prevX
            y = prevY
        }
        while (x > 0 && y > 0) {
            ops.add(DiffOp(OpKind.EQUAL, a[x - 1]))
            x--
            y--
        }
        ops.reverse()
        return ops
    }

    private fun indexOps(ops: List<DiffOp>): List<IndexedOp> {
        val out = ArrayList<IndexedOp>(ops.size)
        var oldLine = 1
        var newLine = 1
        for (op in ops) {
            out.add(IndexedOp(op.kind, op.line, oldLine, newLine))
            when (op.kind) {
                OpKind.EQUAL -> { oldLine++; newLine++ }
                OpKind.DELETE -> oldLine++
                OpKind.INSERT -> newLine++
            }
        }
        return out
    }

    private fun groupHunks(ops: List<IndexedOp>, contextLines: Int): List<IntRange> {
        val runs = mutableListOf<IntRange>()
        var i = 0
        while (i < ops.size) {
            if (ops[i].kind == OpKind.EQUAL) { i++; continue }
            val start = i
            while (i < ops.size && ops[i].kind != OpKind.EQUAL) i++
            runs.add(start..(i - 1))
        }
        if (runs.isEmpty()) return emptyList()
        val merged = mutableListOf<IntRange>()
        var cur = runs.first()
        for (idx in 1 until runs.size) {
            val next = runs[idx]
            val equalGap = next.first - cur.last - 1
            if (equalGap <= contextLines * 2) {
                cur = cur.first..next.last
            } else {
                merged.add(cur)
                cur = next
            }
        }
        merged.add(cur)
        return merged
    }

    private fun appendHunk(
        sb: StringBuilder,
        ops: List<IndexedOp>,
        firstChange: Int,
        lastChange: Int,
        contextLines: Int,
    ) {
        val start = maxOf(0, firstChange - contextLines)
        val end = minOf(ops.lastIndex, lastChange + contextLines)
        var oldCount = 0
        var newCount = 0
        for (i in start..end) {
            when (ops[i].kind) {
                OpKind.EQUAL -> { oldCount++; newCount++ }
                OpKind.DELETE -> oldCount++
                OpKind.INSERT -> newCount++
            }
        }
        val firstOp = ops[start]
        val oldStart = if (oldCount == 0) (firstOp.oldLine - 1).coerceAtLeast(0) else firstOp.oldLine
        val newStart = if (newCount == 0) (firstOp.newLine - 1).coerceAtLeast(0) else firstOp.newLine
        sb.append("@@ -").append(oldStart).append(',').append(oldCount)
            .append(" +").append(newStart).append(',').append(newCount).append(" @@\n")
        for (i in start..end) {
            sb.append(ops[i].kind.prefix).append(ops[i].line).append('\n')
        }
    }
}
