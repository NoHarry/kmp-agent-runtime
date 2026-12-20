package cc.noharry.agent.kit.coding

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
) {
    val needsVerification: Boolean get() = mutationSeq > verifiedMutationSeq
    val hasBlockingIssues: Boolean
        get() = runningProcesses.isNotEmpty() || unresolvedOperations.isNotEmpty() || lastCheckFailed || needsVerification

    fun unmetReasons(): List<String> = buildList {
        if (runningProcesses.isNotEmpty()) {
            add("background process(es) [${runningProcesses.take(4).joinToString(", ") { it.processId }}] are still running without verified termination")
        }
        if (unresolvedOperations.isNotEmpty()) {
            add("unresolved operation(s) [${unresolvedOperations.take(4).joinToString(", ") { "${it.toolName}:${it.operationId}" }}] remain pending")
        }
        if (lastCheckFailed) {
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
    private var mutationSeq: Long = 0L
    private var verifiedMutationSeq: Long = 0L
    private var lastCheckFailed: Boolean = false
    private var lastFailedExitCode: Int? = null
    private val verifiedMutations = mutableListOf<MutationRecord>()
    private val rejectedByKey = LinkedHashMap<ToolInvocationKey, RejectedEditRecord>()
    private val verificationChecks = mutableListOf<VerificationCheckRecord>()
    private val runningProcesses = LinkedHashMap<String, BackgroundProcessRecord>()
    private val unresolvedOperations = LinkedHashMap<String, UnresolvedOperationRecord>()

    /** Records a mutation tool outcome; a reused `(round, callId)` cannot promote a rejected edit. */
    fun recordMutationAttempt(
        round: Int, callId: String, path: String, toolName: String,
        succeeded: Boolean, failureReason: String? = null, recordedAtEpochMillis: Long = 0L,
    ): Boolean {
        val key = ToolInvocationKey(round, callId)
        val cleanPath = path.trim()
        if (!succeeded) {
            rejectedByKey[key] = RejectedEditRecord(key, cleanPath, toolName, failureReason?.takeIf { it.isNotBlank() } ?: "rejected", recordedAtEpochMillis)
            return false
        }
        if (key in rejectedByKey) return false
        if (isScratchPath(cleanPath)) return true
        mutationSeq += 1L
        verifiedMutations += MutationRecord(mutationSeq, key, cleanPath, toolName, recordedAtEpochMillis)
        return true
    }

    /** Records an external workspace mutation (e.g. shell write) invalidating prior verification. */
    fun recordShellWorkspaceMutation(
        round: Int, callId: String, paths: List<String>, toolName: String = "exec_command", recordedAtEpochMillis: Long = 0L,
    ) {
        val key = ToolInvocationKey(round, callId)
        mutationSeq += 1L
        val effective = paths.map { it.trim() }.filter { it.isNotEmpty() && !isScratchPath(it) }
        if (effective.isEmpty()) {
            verifiedMutations += MutationRecord(mutationSeq, key, "<workspace>", toolName, recordedAtEpochMillis)
        } else {
            effective.forEach { verifiedMutations += MutationRecord(mutationSeq, key, it, toolName, recordedAtEpochMillis) }
        }
    }

    /** Records a shell verification check; read-only, non-verifying, and masked pipeline commands never clear pending mutations or trip `lastCheckFailed`. */
    fun recordVerificationCheck(
        round: Int, callId: String, command: String, passed: Boolean,
        exitCode: Int? = null, startedAtMutationSeq: Long = mutationSeq, recordedAtEpochMillis: Long = 0L,
    ): VerificationCheckRecord {
        val trusted = isTrustedVerificationCommand(command)
        val counts = trusted && startedAtMutationSeq >= mutationSeq
        val effectiveVerifiedSeq = if (passed && counts) {
            lastCheckFailed = false; lastFailedExitCode = null
            verifiedMutationSeq = maxOf(verifiedMutationSeq, mutationSeq); verifiedMutationSeq
        } else {
            if (!passed && trusted) { lastCheckFailed = true; lastFailedExitCode = exitCode }
            verifiedMutationSeq
        }
        val record = VerificationCheckRecord(ToolInvocationKey(round, callId), command.trim(), passed, exitCode, counts, effectiveVerifiedSeq, recordedAtEpochMillis)
        verificationChecks += record
        return record
    }

    fun recordProcessStarted(processId: String, command: String): BackgroundProcessRecord {
        require(processId.isNotBlank()) { "processId must not be blank." }
        return BackgroundProcessRecord(processId, command.trim(), running = true, startedAtMutationSeq = mutationSeq)
            .also { runningProcesses[processId] = it }
    }

    fun hasUnverifiedKill(processId: String): Boolean =
        runningProcesses[processId]?.let { !it.terminationVerified && it.exitCode != null || (it.running && !it.terminationVerified && processId in unverifiedKillIds) } == true

    private val unverifiedKillIds = linkedSetOf<String>()

    /** Removes a process from running blockers ONLY when [terminationVerified] is true. */
    fun recordProcessTerminated(processId: String, exitCode: Int? = null, terminationVerified: Boolean): Boolean {
        val existing = runningProcesses[processId]
        if (!terminationVerified) {
            unverifiedKillIds += processId
            runningProcesses[processId] = existing?.copy(running = true, terminationVerified = false, exitCode = exitCode)
                ?: BackgroundProcessRecord(processId, "<unknown>", running = true, terminationVerified = false, exitCode = exitCode)
            return false
        }
        unverifiedKillIds.remove(processId)
        runningProcesses.remove(processId)
        return true
    }

    fun recordUnresolvedOperation(operationId: String, toolName: String, reason: String) {
        require(operationId.isNotBlank()) { "operationId must not be blank." }
        unresolvedOperations[operationId] = UnresolvedOperationRecord(operationId, toolName, reason)
    }

    fun resolveOperation(operationId: String): Boolean = unresolvedOperations.remove(operationId) != null
    fun currentMutationSeq(): Long = mutationSeq

    fun snapshot(): ExecutionEvidenceSnapshot = ExecutionEvidenceSnapshot(
        mutationSeq, verifiedMutationSeq, verifiedMutations.toList(), rejectedByKey.values.toList(),
        verificationChecks.toList(), runningProcesses.values.toList(), unresolvedOperations.values.toList(),
        lastCheckFailed, lastFailedExitCode,
    )
}

private enum class ShellFrame { SINGLE_QUOTE, DOUBLE_QUOTE, CMD_SUB, PAREN, BACKTICK }

private enum class SegmentRole { READONLY, MUTATING, VERIFYING }

internal fun hasMutatingShellSegment(rawCommand: String): Boolean {
    val cmd = rawCommand.replace("\\\r\n", " ").replace("\\\n", " ").trim()
    if (cmd.isEmpty()) return false
    if (cmd.startsWith("cat >") || cmd.startsWith("cat>") || hasTopLevelWriteRedirect(cmd)) return true
    val segments = splitTopLevelSegments(cmd, allowPipesAndOr = true) ?: return "<<" in cmd
    return segments.any { classifyVerificationSegment(it) == SegmentRole.MUTATING }
}

internal fun isTrustedVerificationCommand(rawCommand: String): Boolean {
    val cmd = rawCommand.replace("\\\r\n", " ").replace("\\\n", " ").trim()
    if (cmd.isEmpty() || cmd.startsWith("cat >") || cmd.startsWith("cat>")) return false
    val segments = splitTopLevelSegments(cmd, allowPipesAndOr = false) ?: return false
    if (segments.isEmpty()) return false
    val roles = segments.map(::classifyVerificationSegment)
    val lastVerifyingIdx = roles.indexOfLast { it == SegmentRole.VERIFYING }
    if (lastVerifyingIdx < 0) return false
    return (lastVerifyingIdx + 1 until roles.size).none { roles[it] == SegmentRole.MUTATING }
}

private fun classifyVerificationSegment(segment: String): SegmentRole {
    if (hasTopLevelWriteRedirect(segment)) return SegmentRole.MUTATING
    val words = unwrapCommandPrefix(splitTopLevelWords(segment))
    val token = words.firstOrNull()?.trim('"', '\'')?.substringAfterLast('/').orEmpty()
    if (token.isEmpty()) return SegmentRole.READONLY
    if (token in MUTATING_NON_VERIFY_COMMANDS) return SegmentRole.MUTATING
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
            ch == '<' && next == '<' -> if (allowPipesAndOr) i += 2 else return null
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

private fun isScratchPath(path: String): Boolean =
    path == "/scratch" || path.startsWith("/scratch/") || path == "scratch" || path.startsWith("scratch/")

private val ENV_ASSIGNMENT_REGEX = Regex("""^[A-Za-z_][A-Za-z0-9_]*=[\s\S]*""")
private val READONLY_COMMANDS = setOf("pwd", "ls", "dir", "cd", "whoami", "id", "date", "true", "which", "type", "printenv", "cat", "head", "tail", "wc", "stat", "file", "echo", "printf", "rg", "grep")
private val MUTATING_NON_VERIFY_COMMANDS = setOf("sed", "mkdir", "cp", "mv", "rm", "touch", "chmod", "ln", "tee", "patch", "truncate", "install", "dd")
private val GIT_READONLY_SUBCMDS = setOf(
    "status", "diff", "log", "show", "branch", "rev-parse", "ls-files", "describe", "grep",
    "shortlog", "blame", "cat-file", "ls-tree", "merge-base", "name-rev", "rev-list",
    "symbolic-ref", "for-each-ref", "check-ignore", "version", "help",
)
private val GIT_BRANCH_MUTATING_FLAGS = setOf("-d", "-D", "-m", "-M", "-c", "-C", "--delete", "--move", "--copy")
private val GIT_GLOBAL_VALUE_FLAGS = setOf("-C", "-c", "--git-dir", "--work-tree", "--namespace", "--super-prefix", "--config-env", "--exec-path")
private val SUDO_VALUE_FLAGS = setOf("-u", "-g", "-C", "-D", "-h", "-p", "-r", "-t", "-T", "-U")
private val VERSION_FLAGS = setOf("-v", "-V", "--version", "-version", "version")
