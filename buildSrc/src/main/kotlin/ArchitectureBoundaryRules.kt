/**
 * Mechanical CI architecture gates enforcing strict four-layer isolation across the repository:
 * 1. Ring-1 (`agent-runtime`) main sources must never reference multi-agent/swarm/board/execution orchestration symbols.
 * 2. AppServer core (`package cc.noharry.agent.appserver.{core,rpc,plugin,config,delivery}` regardless of directory)
 *    must never depend on `kit.{swarm,subagent,board,execution}` or `appserver.multiagent`.
 * 3. Ring-2 (`agent-kit`) main sources must never parse raw Ring-1 `"v2.*"` kernel event wire strings
 *    (comments stripped; host-owned `"v2.host.*"` allowed; use `ExecutionJournal` / `TurnOutcomeReader`).
 */
object ArchitectureBoundaryRules {
    private val MAIN_SRC_SEGMENT = """(?:main|release|debug|[a-z][A-Za-z0-9]*Main)"""
    private val RING1_MAIN = Regex("""^agent-runtime/src/$MAIN_SRC_SEGMENT/.+\.(?:kt|java)$""")
    private val RING2_MAIN = Regex("""^agent-kit/src/$MAIN_SRC_SEGMENT/.+\.(?:kt|java)$""")
    private val APP_SERVER_CORE_PATH = Regex(
        """^agent-kit/src/$MAIN_SRC_SEGMENT/(?:kotlin|java)/cc/noharry/agent/appserver/(?:core|rpc|plugin|config|delivery)/.+$""",
    )
    private val APP_SERVER_CORE_PACKAGE = Regex(
        """(?m)^\s*package\s+cc\.noharry\.agent\.appserver\.(?:core|rpc|plugin|config|delivery)(?:\.[A-Za-z0-9_]+)*(?:\s|;|$)""",
    )

    private val FORBIDDEN_RING1_SYMBOLS = Regex(
        """\b(?:MultiAgent\w*|Swarm\w*|SubagentCoordinator|SubagentHost|SubagentToolProvider|SubagentSpec|SubagentHandle|BoardService|BoardMemberRecord|ChildExecutionService|AssignmentRecord|AssignmentSpec)\b""",
    )
    private val FORBIDDEN_APP_SERVER_CORE_REFS = Regex(
        """\bcc\s*\.\s*noharry\s*\.\s*agent\s*\.\s*(?:kit\s*\.\s*(?:swarm|subagent|board|execution)|appserver\s*\.\s*multiagent)\b""",
    )
    private val FORBIDDEN_KERNEL_V2_LITERAL = Regex(""""v2\.(?!host\.)""")
    private val ADJACENT_STRING_CONCAT = Regex(""""\s*\+\s*"""")

    fun problems(path: String, rawText: String, cleanText: String): List<String> {
        val out = mutableListOf<String>()
        if (RING1_MAIN.matches(path)) {
            FORBIDDEN_RING1_SYMBOLS.findAll(cleanText).forEach { m ->
                val line = lineNumberAt(cleanText, m.range.first)
                out += "$path:$line: Ring-1 (agent-runtime) must remain domain-agnostic and must not reference '${m.value}'"
            }
        }
        val isAppServerCore = RING2_MAIN.matches(path) &&
            (APP_SERVER_CORE_PATH.matches(path) || APP_SERVER_CORE_PACKAGE.containsMatchIn(cleanText))
        if (isAppServerCore) {
            FORBIDDEN_APP_SERVER_CORE_REFS.findAll(cleanText).forEach { m ->
                val line = lineNumberAt(cleanText, m.range.first)
                out += "$path:$line: AppServer core/rpc/plugin must not couple to multi-agent package '${m.value}'"
            }
        }
        if (RING2_MAIN.matches(path)) {
            val noComments = stripCommentsPreservingStrings(rawText)
            val folded = foldAdjacentStringConcats(noComments)
            FORBIDDEN_KERNEL_V2_LITERAL.findAll(folded.text).forEach { m ->
                val line = lineNumberAt(noComments, folded.sourceOffsets[m.range.first])
                out += "$path:$line: Ring-2/AppServer must not parse raw kernel event literal ${m.value}*; use ExecutionJournal/TurnOutcomeReader"
            }
        }
        return out
    }

    private data class FoldedSource(val text: String, val sourceOffsets: IntArray)

    /** Join adjacent literals across whitespace and comments, retaining original diagnostic offsets. */
    private fun foldAdjacentStringConcats(text: String): FoldedSource {
        val offsets = IntArray(text.length)
        val folded = StringBuilder(text.length)
        var cursor = 0
        fun copyUntil(end: Int) {
            while (cursor < end) {
                offsets[folded.length] = cursor
                folded.append(text[cursor++])
            }
        }
        for (join in ADJACENT_STRING_CONCAT.findAll(text)) {
            copyUntil(join.range.first)
            cursor = join.range.last + 1
        }
        copyUntil(text.length)
        return FoldedSource(folded.toString(), offsets)
    }

    internal fun stripCommentsPreservingStrings(text: String): String {
        val out = StringBuilder(text.length)
        var i = 0
        var blockDepth = 0
        while (i < text.length) {
            when {
                blockDepth > 0 -> when {
                    text.startsWith("/*", i) -> { blockDepth++; out.append("  "); i += 2 }
                    text.startsWith("*/", i) -> { blockDepth--; out.append("  "); i += 2 }
                    text[i] == '\n' -> { out.append('\n'); i++ }
                    else -> { out.append(' '); i++ }
                }
                text.startsWith("//", i) -> {
                    while (i < text.length && text[i] != '\n') { out.append(' '); i++ }
                }
                text.startsWith("/*", i) -> { blockDepth = 1; out.append("  "); i += 2 }
                text.startsWith("\"\"\"", i) -> {
                    out.append("\"\"\""); i += 3
                    while (i < text.length && !text.startsWith("\"\"\"", i)) { out.append(text[i]); i++ }
                    if (text.startsWith("\"\"\"", i)) { out.append("\"\"\""); i += 3 }
                }
                text[i] == '"' -> {
                    out.append(text[i++])
                    while (i < text.length) {
                        val ch = text[i++]; out.append(ch)
                        if (ch == '\\' && i < text.length) out.append(text[i++])
                        else if (ch == '"') break
                    }
                }
                else -> out.append(text[i++])
            }
        }
        return out.toString()
    }

    private fun lineNumberAt(text: String, offset: Int): Int =
        text.substring(0, offset.coerceAtMost(text.length)).count { it == '\n' } + 1
}
