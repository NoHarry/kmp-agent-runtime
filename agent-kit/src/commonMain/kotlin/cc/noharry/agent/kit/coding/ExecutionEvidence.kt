package cc.noharry.agent.kit.coding

import cc.noharry.agent.kit.internal.KitReentrantLock
import cc.noharry.agent.kit.internal.withLock
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi

/** Composite key preventing a reused tool callId across rounds from promoting a rejected write. */
@ExperimentalAgentRuntimeApi
data class ToolInvocationKey(val round: Int, val callId: String) {
    init {
        require(round >= 0) { "round must not be negative." }
        require(callId.isNotBlank()) { "callId must not be blank." }
    }
}

@ExperimentalAgentRuntimeApi
data class MutationRecord(val seq: Long, val key: ToolInvocationKey, val path: String, val toolName: String, val recordedAtEpochMillis: Long = 0L)

@ExperimentalAgentRuntimeApi
data class RejectedEditRecord(val key: ToolInvocationKey, val path: String, val toolName: String, val reason: String, val recordedAtEpochMillis: Long = 0L)

@ExperimentalAgentRuntimeApi
data class VerificationCheckRecord(
    val key: ToolInvocationKey, val command: String, val passed: Boolean, val exitCode: Int?,
    val countsAsVerification: Boolean, val verifiedMutationSeq: Long, val recordedAtEpochMillis: Long = 0L,
)

@ExperimentalAgentRuntimeApi
data class BackgroundProcessRecord(
    val processId: String, val command: String, val running: Boolean,
    val terminationVerified: Boolean = false, val exitCode: Int? = null, val startedAtMutationSeq: Long = 0L,
)

@ExperimentalAgentRuntimeApi
data class UnresolvedOperationRecord(val operationId: String, val toolName: String, val reason: String)

/** Immutable execution evidence snapshot preserved across verification and compaction. */
@ExperimentalAgentRuntimeApi
data class ExecutionEvidenceSnapshot(
    val mutationSeq: Long = 0L,
    val verifiedMutationSeq: Long = 0L,
    val verifiedMutations: List<MutationRecord> = emptyList(),
    val rejectedEdits: List<RejectedEditRecord> = emptyList(),
    val verificationChecks: List<VerificationCheckRecord> = emptyList(),
    val runningProcesses: List<BackgroundProcessRecord> = emptyList(),
    val unresolvedOperations: List<UnresolvedOperationRecord> = emptyList(),
    val lastCheckFailed: Boolean = false,
    val lastFailedExitCode: Int? = null,
    val unresolvedVerificationFailures: List<String> = emptyList(),
) {
    val needsVerification: Boolean get() = mutationSeq > verifiedMutationSeq
    val hasBlockingIssues: Boolean
        get() = runningProcesses.isNotEmpty() || unresolvedOperations.isNotEmpty() || lastCheckFailed || unresolvedVerificationFailures.isNotEmpty() || needsVerification

    fun unmetReasons(): List<String> = buildList {
        if (runningProcesses.isNotEmpty()) {
            add("background process(es) [${runningProcesses.take(4).joinToString(", ") { it.processId }}] are still running without verified termination")
        }
        if (unresolvedOperations.isNotEmpty()) {
            add("unresolved operation(s) [${unresolvedOperations.take(4).joinToString(", ") { "${it.toolName}:${it.operationId}" }}] remain pending")
        }
        if (unresolvedVerificationFailures.isNotEmpty()) {
            add("unresolved failing verification check(s) [${unresolvedVerificationFailures.take(3).joinToString(", ") { it.take(80) }}] remain failing")
        } else if (lastCheckFailed) {
            add("most recent verification command failed${lastFailedExitCode?.let { " (exit=$it)" }.orEmpty()}")
        }
        if (needsVerification) {
            add("workspace mutations (seq=$mutationSeq) lack a subsequent passing verification check (verified=$verifiedMutationSeq)")
        }
    }

    fun renderPromptSummary(maxItems: Int = 12): String = buildString {
        val modified = verifiedMutations.map { it.path }.distinct()
        if (modified.isNotEmpty()) appendLine("Verified modified files: ${modified.take(maxItems).joinToString(", ")}")
        if (rejectedEdits.isNotEmpty()) {
            val txt = rejectedEdits.takeLast(maxItems).joinToString(", ") { "${it.path} [r${it.key.round}/${it.key.callId}: ${it.reason}]" }
            appendLine("Rejected/failed edits: $txt")
        }
        if (verificationChecks.isNotEmpty()) {
            appendLine("Verification checks (mutationSeq=$mutationSeq, verifiedSeq=$verifiedMutationSeq):")
            verificationChecks.takeLast(maxItems).forEach { c ->
                val state = if (c.passed) "PASSED" else "FAILED"
                val exit = c.exitCode?.let { " exit=$it" }.orEmpty()
                val tag = if (c.countsAsVerification) "" else " [non-verifying]"
                appendLine("  - `$state$exit$tag` ${c.command.take(100)}")
            }
        }
        if (runningProcesses.isNotEmpty()) {
            appendLine("Running background processes: ${runningProcesses.joinToString(", ") { "${it.processId}(${it.command.take(60)})" }}")
        }
        if (unresolvedOperations.isNotEmpty()) {
            appendLine("Unresolved operations: ${unresolvedOperations.joinToString(", ") { "${it.operationId}:${it.toolName}" }}")
        }
    }.trim()
}

/**
 * Pure-KMP coding execution evidence ledger tracking verified mutations, rejected edits keyed by `(round, callId)`,
 * verification invalidation on subsequent writes, running background processes, and unresolved operations.
 */
@ExperimentalAgentRuntimeApi
class ExecutionEvidenceLedger {
    private val lock = KitReentrantLock()
    private var mutationSeq: Long = 0L
    private var verifiedMutationSeq: Long = 0L
    private var lastCheckFailed: Boolean = false
    private var lastFailedExitCode: Int? = null
    private val verifiedMutations = mutableListOf<MutationRecord>()
    private val rejectedByKey = LinkedHashMap<ToolInvocationKey, RejectedEditRecord>()
    private val verificationChecks = mutableListOf<VerificationCheckRecord>()
    private val runningProcesses = LinkedHashMap<String, BackgroundProcessRecord>()
    private val unresolvedOperations = LinkedHashMap<String, UnresolvedOperationRecord>()
    private val unresolvedFailures = LinkedHashMap<String, String>()
    private val unverifiedKillIds = linkedSetOf<String>()

    /** Records a mutation tool outcome; a reused `(round, callId)` cannot promote a rejected edit. */
    fun recordMutationAttempt(
        round: Int, callId: String, path: String, toolName: String,
        succeeded: Boolean, failureReason: String? = null, recordedAtEpochMillis: Long = 0L,
    ): Boolean = lock.withLock {
        val key = ToolInvocationKey(round, callId)
        val cleanPath = path.trim()
        if (!succeeded) {
            rejectedByKey[key] = RejectedEditRecord(key, cleanPath, toolName, failureReason?.takeIf { it.isNotBlank() } ?: "rejected", recordedAtEpochMillis)
            return@withLock false
        }
        if (key in rejectedByKey) return@withLock false
        if (VerificationScopeMatcher.isEphemeralOrScratchPath(cleanPath)) return@withLock true
        mutationSeq += 1L
        verifiedMutations += MutationRecord(mutationSeq, key, cleanPath, toolName, recordedAtEpochMillis)
        true
    }

    /** Records an external workspace mutation (e.g. shell write) invalidating prior verification. */
    fun recordShellWorkspaceMutation(
        round: Int, callId: String, paths: List<String>, toolName: String = "exec_command", recordedAtEpochMillis: Long = 0L,
    ) = lock.withLock {
        val effective = paths.map { it.trim() }.filter { it.isNotEmpty() && !VerificationScopeMatcher.isEphemeralOrScratchPath(it) }
        if (paths.isNotEmpty() && effective.isEmpty()) return@withLock
        val key = ToolInvocationKey(round, callId)
        mutationSeq += 1L
        if (effective.isEmpty()) {
            verifiedMutations += MutationRecord(mutationSeq, key, "<workspace>", toolName, recordedAtEpochMillis)
        } else {
            effective.forEach { verifiedMutations += MutationRecord(mutationSeq, key, it, toolName, recordedAtEpochMillis) }
        }
    }

    /** Records a shell verification check; read-only, non-verifying, and masked pipeline commands never clear pending mutations or trip `lastCheckFailed`. */
    fun recordVerificationCheck(
        round: Int, callId: String, command: String, passed: Boolean,
        exitCode: Int? = null, startedAtMutationSeq: Long = currentMutationSeq(), recordedAtEpochMillis: Long = 0L,
    ): VerificationCheckRecord = lock.withLock {
        val trusted = isTrustedVerificationCommand(command)
        val counts = trusted && startedAtMutationSeq >= mutationSeq
        val effectiveVerifiedSeq = if (passed && counts) {
            val clearedKeys = unresolvedFailures.entries
                .filter { (_, failingCmd) -> VerificationScopeMatcher.doesPassingCommandCoverFailure(command, failingCmd) }
                .map { it.key }
            clearedKeys.forEach(unresolvedFailures::remove)
            lastCheckFailed = unresolvedFailures.isNotEmpty()
            if (!lastCheckFailed) {
                lastFailedExitCode = null
                verifiedMutationSeq = maxOf(verifiedMutationSeq, mutationSeq)
            }
            verifiedMutationSeq
        } else {
            if (!passed && trusted) {
                if (VerificationScopeMatcher.isPersistentVerificationRunner(command)) {
                    unresolvedFailures[VerificationScopeMatcher.normalizeCommandKey(command)] = command.trim()
                }
                lastCheckFailed = true
                lastFailedExitCode = exitCode
            }
            verifiedMutationSeq
        }
        val record = VerificationCheckRecord(ToolInvocationKey(round, callId), command.trim(), passed, exitCode, counts, effectiveVerifiedSeq, recordedAtEpochMillis)
        verificationChecks += record
        record
    }

    fun recordProcessStarted(processId: String, command: String): BackgroundProcessRecord = lock.withLock {
        require(processId.isNotBlank()) { "processId must not be blank." }
        BackgroundProcessRecord(processId, command.trim(), running = true, startedAtMutationSeq = mutationSeq)
            .also { runningProcesses[processId] = it }
    }

    fun hasUnverifiedKill(processId: String): Boolean = lock.withLock {
        runningProcesses[processId]?.let { !it.terminationVerified && it.exitCode != null || (it.running && !it.terminationVerified && processId in unverifiedKillIds) } == true
    }

    /** Removes a process from running blockers ONLY when [terminationVerified] is true. */
    fun recordProcessTerminated(processId: String, exitCode: Int? = null, terminationVerified: Boolean): Boolean = lock.withLock {
        val existing = runningProcesses[processId]
        if (!terminationVerified) {
            unverifiedKillIds += processId
            runningProcesses[processId] = existing?.copy(running = true, terminationVerified = false, exitCode = exitCode)
                ?: BackgroundProcessRecord(processId, "<unknown>", running = true, terminationVerified = false, exitCode = exitCode)
            return@withLock false
        }
        unverifiedKillIds.remove(processId)
        runningProcesses.remove(processId)
        true
    }

    fun recordUnresolvedOperation(operationId: String, toolName: String, reason: String) = lock.withLock {
        require(operationId.isNotBlank()) { "operationId must not be blank." }
        unresolvedOperations[operationId] = UnresolvedOperationRecord(operationId, toolName, reason)
    }

    fun resolveOperation(operationId: String): Boolean = lock.withLock { unresolvedOperations.remove(operationId) != null }
    fun currentMutationSeq(): Long = lock.withLock { mutationSeq }
    internal fun activeProcess(processId: String): BackgroundProcessRecord? = lock.withLock { runningProcesses[processId] }

    fun snapshot(): ExecutionEvidenceSnapshot = lock.withLock {
        ExecutionEvidenceSnapshot(
            mutationSeq, verifiedMutationSeq, verifiedMutations.toList(), rejectedByKey.values.toList(),
            verificationChecks.toList(), runningProcesses.values.toList(), unresolvedOperations.values.toList(),
            lastCheckFailed, lastFailedExitCode, unresolvedFailures.values.toList(),
        )
    }
}

private enum class ShellFrame { SINGLE_QUOTE, DOUBLE_QUOTE, CMD_SUB, PAREN, BACKTICK }

private enum class SegmentRole { READONLY, MUTATING, VERIFYING }

internal fun hasMutatingShellSegment(rawCommand: String): Boolean {
    val cmd = rawCommand.replace("\\\r\n", " ").replace("\\\n", " ").trim()
    if (cmd.isEmpty()) return false
    val stripped = stripHeredocBodies(cmd) ?: return true
    if (stripped.startsWith("cat >") || stripped.startsWith("cat>") || hasTopLevelWriteRedirect(stripped)) return true
    val segments = splitTopLevelSegments(stripped, allowPipesAndOr = true) ?: return "<<" in stripped
    return segments.any { classifyVerificationSegment(it) == SegmentRole.MUTATING }
}

internal fun isTrustedVerificationCommand(rawCommand: String): Boolean {
    val cmd = rawCommand.replace("\\\r\n", " ").replace("\\\n", " ").trim()
    if (cmd.isEmpty() || cmd.startsWith("cat >") || cmd.startsWith("cat>")) return false
    val stripped = stripHeredocBodies(cmd) ?: return false
    if (VerificationScopeMatcher.isDryRunOrCollectOnly(stripped)) return false
    val segments = splitTopLevelSegments(stripped, allowPipesAndOr = false) ?: return false
    if (segments.isEmpty()) return false
    val roles = segments.map(::classifyVerificationSegment)
    val lastVerifyingIdx = roles.indexOfLast { it == SegmentRole.VERIFYING }
    if (lastVerifyingIdx < 0) return false
    return (lastVerifyingIdx + 1 until roles.size).none { roles[it] == SegmentRole.MUTATING }
}

private data class PendingHeredoc(val delimiter: String, val stripTabs: Boolean)

/** Strips stdin bodies of top-level `<<` / `<<-` heredocs while preserving header redirects/operators; returns null on unterminated heredoc. */
internal fun stripHeredocBodies(cmd: String): String? {
    if ("<<" !in cmd) return cmd
    val stack = ArrayDeque<ShellFrame>()
    val pending = ArrayDeque<PendingHeredoc>()
    val out = StringBuilder(cmd.length)
    var i = 0
    while (i < cmd.length) {
        if (stack.isNotEmpty()) {
            val nextIdx = advanceInsideFrame(cmd, i, stack)
            out.append(cmd, i, nextIdx)
            i = nextIdx
            continue
        }
        val ch = cmd[i]
        val next = cmd.getOrNull(i + 1)
        when {
            ch == '\\' && next != null -> { out.append(cmd, i, i + 2); i += 2 }
            ch == '\'' -> { stack.addLast(ShellFrame.SINGLE_QUOTE); out.append(ch); i += 1 }
            ch == '"' -> { stack.addLast(ShellFrame.DOUBLE_QUOTE); out.append(ch); i += 1 }
            ch == '`' -> { stack.addLast(ShellFrame.BACKTICK); out.append(ch); i += 1 }
            (ch == '$' || ch == '<' || ch == '>') && next == '(' -> { stack.addLast(ShellFrame.CMD_SUB); out.append(cmd, i, i + 2); i += 2 }
            ch == '<' && next == '<' -> {
                if (cmd.getOrNull(i + 2) == '<') { out.append("<<<"); i += 3 }
                else {
                    val parsed = parseHeredocHeader(cmd, i) ?: return null
                    out.append(cmd, i, parsed.second)
                    pending.addLast(parsed.first)
                    i = parsed.second
                }
            }
            ch == '\n' && pending.isNotEmpty() -> {
                out.append('\n')
                i = consumePendingHeredocs(cmd, i + 1, pending) ?: return null
            }
            else -> { out.append(ch); i += 1 }
        }
    }
    return if (pending.isEmpty()) out.toString() else null
}

private fun parseHeredocHeader(cmd: String, start: Int): Pair<PendingHeredoc, Int>? {
    var i = start + 2
    val stripTabs = cmd.getOrNull(i) == '-'
    if (stripTabs) i += 1
    while (i < cmd.length && (cmd[i] == ' ' || cmd[i] == '\t')) i += 1
    if (i >= cmd.length || cmd[i] == '\n') return null
    val delim = StringBuilder()
    var quote: Char? = null
    while (i < cmd.length) {
        val c = cmd[i]
        when {
            quote != null -> if (c == quote) quote = null else delim.append(c)
            c == '\'' || c == '"' -> quote = c
            c == '\\' && i + 1 < cmd.length -> { delim.append(cmd[i + 1]); i += 1 }
            c.isWhitespace() || c in ";|&><()" -> break
            else -> delim.append(c)
        }
        i += 1
    }
    if (quote != null || delim.isEmpty()) return null
    return PendingHeredoc(delim.toString(), stripTabs) to i
}

private fun consumePendingHeredocs(cmd: String, start: Int, pending: ArrayDeque<PendingHeredoc>): Int? {
    var pos = start
    while (pending.isNotEmpty()) {
        val hd = pending.removeFirst()
        var matched = false
        while (pos <= cmd.length) {
            val nl = cmd.indexOf('\n', pos)
            val lineEnd = if (nl < 0) cmd.length else nl
            val rawLine = cmd.substring(pos, lineEnd).trimEnd('\r')
            val candidate = if (hd.stripTabs) rawLine.trimStart('\t') else rawLine
            pos = if (nl < 0) cmd.length + 1 else nl + 1
            if (candidate == hd.delimiter) { matched = true; break }
            if (nl < 0) break
        }
        if (!matched) return null
    }
    return pos.coerceAtMost(cmd.length)
}

private fun classifyVerificationSegment(segment: String): SegmentRole {
    if (hasTopLevelWriteRedirect(segment)) return SegmentRole.MUTATING
    val words = unwrapCommandPrefix(splitTopLevelWords(segment))
    val token = words.firstOrNull()?.trim('"', '\'')?.substringAfterLast('/').orEmpty()
    if (token.isEmpty()) return SegmentRole.READONLY
    if (token in MUTATING_NON_VERIFY_COMMANDS) return SegmentRole.MUTATING
    if (token == "sed") {
        val inPlace = words.drop(1).any { w ->
            val clean = w.trim('"', '\'')
            clean == "-i" || clean.startsWith("-i") || clean == "--in-place" || clean.startsWith("--in-place=")
        }
        return if (inPlace) SegmentRole.MUTATING else SegmentRole.READONLY
    }
    if (token == "git") {
        val found = gitSubcommandWithIndex(words) ?: return SegmentRole.READONLY
        val (sub, subIdx) = found
        val isReadOnlyBranch = sub == "branch" && words.drop(subIdx + 1).none { it in GIT_BRANCH_MUTATING_FLAGS }
        return when {
            sub in GIT_READONLY_SUBCMDS && (sub != "branch" || isReadOnlyBranch) -> SegmentRole.READONLY
            else -> SegmentRole.MUTATING
        }
    }
    if (token == "find" && words.any { it == "-delete" || it == "-exec" || it == "-execdir" }) return SegmentRole.MUTATING
    if (token in READONLY_COMMANDS) return SegmentRole.READONLY
    if (token == "env" && words.size == 1) return SegmentRole.READONLY
    if (words.size == 2 && words[1] in VERSION_FLAGS) return SegmentRole.READONLY
    return SegmentRole.VERIFYING
}

private fun gitSubcommandWithIndex(words: List<String>): Pair<String, Int>? {
    var i = 1
    while (i < words.size) {
        val w = words[i].trim('"', '\'')
        when {
            w == "--" -> return null
            !w.startsWith("-") -> return w to i
            w in GIT_GLOBAL_VALUE_FLAGS -> i += 2
            else -> i += 1
        }
    }
    return null
}

private fun unwrapCommandPrefix(rawWords: List<String>): List<String> {
    var words = rawWords
    while (words.isNotEmpty()) {
        val w0 = words.first().trim('"', '\'')
        val base = w0.substringAfterLast('/')
        when {
            ENV_ASSIGNMENT_REGEX.matches(w0) -> words = words.drop(1)
            base == "env" && words.size > 1 -> words = dropWrapperFlags(words.drop(1), valueFlags = setOf("-u", "-C", "-S"))
            base == "sudo" && words.size > 1 -> words = dropWrapperFlags(words.drop(1), valueFlags = SUDO_VALUE_FLAGS)
            base == "nice" && words.size > 1 -> words = dropWrapperFlags(words.drop(1), valueFlags = setOf("-n"))
            base in setOf("nohup", "command", "time") && words.size > 1 -> words = dropWrapperFlags(words.drop(1), valueFlags = emptySet())
            base == "timeout" && words.size > 2 -> {
                val afterFlags = dropWrapperFlags(words.drop(1), valueFlags = setOf("-k", "-s", "--signal", "--kill-after"))
                words = if (afterFlags.size > 1) afterFlags.drop(1) else afterFlags
            }
            else -> return words
        }
    }
    return words
}

private fun dropWrapperFlags(words: List<String>, valueFlags: Set<String>): List<String> {
    var i = 0
    while (i < words.size) {
        val w = words[i]
        if (w == "--") return words.drop(i + 1)
        if (!w.startsWith("-")) return words.drop(i)
        i += if (w in valueFlags && i + 1 < words.size) 2 else 1
    }
    return emptyList()
}

private fun hasTopLevelWriteRedirect(segment: String): Boolean {
    val stack = ArrayDeque<ShellFrame>()
    var i = 0
    while (i < segment.length) {
        if (stack.isNotEmpty()) { i = advanceInsideFrame(segment, i, stack); continue }
        val ch = segment[i]
        val next = segment.getOrNull(i + 1)
        when {
            ch == '\\' -> i += if (next != null) 2 else 1
            ch == '\'' -> { stack.addLast(ShellFrame.SINGLE_QUOTE); i += 1 }
            ch == '"' -> { stack.addLast(ShellFrame.DOUBLE_QUOTE); i += 1 }
            ch == '`' -> { stack.addLast(ShellFrame.BACKTICK); i += 1 }
            (ch == '$' || ch == '<' || ch == '>') && next == '(' -> { stack.addLast(ShellFrame.CMD_SUB); i += 2 }
            ch == '>' -> {
                if (next == '&') { i += 2; continue }
                val targetStart = skipRedirectSpaces(segment, if (next == '>') i + 2 else i + 1)
                if (!segment.startsWith("/dev/null", targetStart)) return true
                i = targetStart + "/dev/null".length
            }
            else -> i += 1
        }
    }
    return false
}

private fun skipRedirectSpaces(text: String, from: Int): Int {
    var idx = from
    while (idx < text.length && text[idx].isWhitespace()) idx++
    return idx
}

/** Splits [cmd] on top-level separators; when [allowPipesAndOr] is false, top-level `|`, `||`, or `<<` returns `null`. */
private fun splitTopLevelSegments(cmd: String, allowPipesAndOr: Boolean): List<String>? {
    val stack = ArrayDeque<ShellFrame>()
    val segments = mutableListOf<String>()
    var segStart = 0
    var i = 0
    while (i < cmd.length) {
        if (stack.isNotEmpty()) { i = advanceInsideFrame(cmd, i, stack); continue }
        val ch = cmd[i]
        val next = cmd.getOrNull(i + 1)
        when {
            ch == '\\' -> i += if (next != null) 2 else 1
            ch == '#' && (i == segStart || cmd[i - 1].isWhitespace()) -> {
                addTrimmedSegment(segments, cmd, segStart, i)
                val nl = cmd.indexOf('\n', i)
                i = if (nl < 0) cmd.length else nl + 1; segStart = i
            }
            ch == '\'' -> { stack.addLast(ShellFrame.SINGLE_QUOTE); i += 1 }
            ch == '"' -> { stack.addLast(ShellFrame.DOUBLE_QUOTE); i += 1 }
            ch == '`' -> { stack.addLast(ShellFrame.BACKTICK); i += 1 }
            (ch == '$' || ch == '<' || ch == '>') && next == '(' -> { stack.addLast(ShellFrame.CMD_SUB); i += 2 }
            ch == '<' && next == '<' -> i += if (cmd.getOrNull(i + 2) == '<') 3 else 2
            ch == '|' -> {
                if (!allowPipesAndOr) return null
                addTrimmedSegment(segments, cmd, segStart, i)
                i += if (next == '|') 2 else 1; segStart = i
            }
            ch == '&' && next == '&' -> { addTrimmedSegment(segments, cmd, segStart, i); i += 2; segStart = i }
            ch == ';' || ch == '\n' -> { addTrimmedSegment(segments, cmd, segStart, i); i += 1; segStart = i }
            else -> i += 1
        }
    }
    if (stack.isNotEmpty()) return null
    addTrimmedSegment(segments, cmd, segStart, cmd.length)
    return segments
}

private fun advanceInsideFrame(cmd: String, i: Int, stack: ArrayDeque<ShellFrame>): Int {
    val ch = cmd[i]
    val next = cmd.getOrNull(i + 1)
    return when (stack.last()) {
        ShellFrame.SINGLE_QUOTE -> { if (ch == '\'') stack.removeLast(); i + 1 }
        ShellFrame.DOUBLE_QUOTE -> when {
            ch == '\\' && next != null -> i + 2
            ch == '"' -> { stack.removeLast(); i + 1 }
            ch == '$' && next == '(' -> { stack.addLast(ShellFrame.CMD_SUB); i + 2 }
            ch == '`' -> { stack.addLast(ShellFrame.BACKTICK); i + 1 }
            else -> i + 1
        }
        ShellFrame.BACKTICK -> when {
            ch == '\\' && next != null -> i + 2
            ch == '`' -> { stack.removeLast(); i + 1 }
            ch == '\'' -> { stack.addLast(ShellFrame.SINGLE_QUOTE); i + 1 }
            ch == '"' -> { stack.addLast(ShellFrame.DOUBLE_QUOTE); i + 1 }
            ch == '$' && next == '(' -> { stack.addLast(ShellFrame.CMD_SUB); i + 2 }
            else -> i + 1
        }
        ShellFrame.CMD_SUB, ShellFrame.PAREN -> when {
            ch == '\\' && next != null -> i + 2
            ch == '\'' -> { stack.addLast(ShellFrame.SINGLE_QUOTE); i + 1 }
            ch == '"' -> { stack.addLast(ShellFrame.DOUBLE_QUOTE); i + 1 }
            ch == '`' -> { stack.addLast(ShellFrame.BACKTICK); i + 1 }
            (ch == '$' || ch == '<' || ch == '>') && next == '(' -> { stack.addLast(ShellFrame.CMD_SUB); i + 2 }
            ch == '(' -> { stack.addLast(ShellFrame.PAREN); i + 1 }
            ch == ')' -> { stack.removeLast(); i + 1 }
            else -> i + 1
        }
    }
}

private fun splitTopLevelWords(segment: String): List<String> {
    val stack = ArrayDeque<ShellFrame>()
    val words = mutableListOf<String>()
    var start = -1
    var i = 0
    while (i < segment.length) {
        if (stack.isNotEmpty()) { i = advanceInsideFrame(segment, i, stack); continue }
        val ch = segment[i]
        val next = segment.getOrNull(i + 1)
        if (ch.isWhitespace()) {
            if (start >= 0) { words += segment.substring(start, i); start = -1 }
            i += 1; continue
        }
        if (start < 0) start = i
        i = when {
            ch == '\\' -> i + if (next != null) 2 else 1
            ch == '\'' -> { stack.addLast(ShellFrame.SINGLE_QUOTE); i + 1 }
            ch == '"' -> { stack.addLast(ShellFrame.DOUBLE_QUOTE); i + 1 }
            ch == '`' -> { stack.addLast(ShellFrame.BACKTICK); i + 1 }
            (ch == '$' || ch == '<' || ch == '>') && next == '(' -> { stack.addLast(ShellFrame.CMD_SUB); i + 2 }
            else -> i + 1
        }
    }
    if (start >= 0) words += segment.substring(start)
    return words
}

private fun addTrimmedSegment(out: MutableList<String>, text: String, start: Int, end: Int) {
    val trimmed = text.substring(start, end).trim()
    if (trimmed.isNotEmpty()) out += trimmed
}

private val ENV_ASSIGNMENT_REGEX = Regex("""^[A-Za-z_][A-Za-z0-9_]*=[\s\S]*""")
private val READONLY_COMMANDS = setOf("pwd", "ls", "dir", "cd", "whoami", "id", "date", "true", "which", "type", "printenv", "cat", "head", "tail", "wc", "stat", "file", "echo", "printf", "rg", "grep")
private val MUTATING_NON_VERIFY_COMMANDS = setOf("mkdir", "cp", "mv", "rm", "touch", "chmod", "ln", "tee", "patch", "truncate", "install", "dd")
private val GIT_READONLY_SUBCMDS = setOf(
    "status", "diff", "log", "show", "branch", "rev-parse", "ls-files", "describe", "grep",
    "shortlog", "blame", "cat-file", "ls-tree", "merge-base", "name-rev", "rev-list",
    "symbolic-ref", "for-each-ref", "check-ignore", "version", "help",
)
private val GIT_BRANCH_MUTATING_FLAGS = setOf("-d", "-D", "-m", "-M", "-c", "-C", "--delete", "--move", "--copy")
private val GIT_GLOBAL_VALUE_FLAGS = setOf("-C", "-c", "--git-dir", "--work-tree", "--namespace", "--super-prefix", "--config-env", "--exec-path")
private val SUDO_VALUE_FLAGS = setOf("-u", "-g", "-C", "-D", "-h", "-p", "-r", "-t", "-T", "-U")
private val VERSION_FLAGS = setOf("-v", "-V", "--version", "-version", "version")
