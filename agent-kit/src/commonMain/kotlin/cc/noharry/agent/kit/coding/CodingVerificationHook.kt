package cc.noharry.agent.kit.coding

import cc.noharry.agent.ItemStatus
import cc.noharry.agent.session.CompletionCheckContext
import cc.noharry.agent.session.CompletionDecision
import cc.noharry.agent.session.CompletionHook
import cc.noharry.agent.session.ToolOutcomeEvent
import cc.noharry.agent.session.ToolOutcomeListener
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import kotlin.math.roundToLong
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull

/** Policy governing verification challenges and end-of-budget verification time reserve. */
@ExperimentalAgentRuntimeApi
data class VerificationReservePolicy(
    val minReserveRatio: Double = 0.10,
    val minReserveMillis: Long = 45_000L,
    val maxChallengesPerTurn: Int = 1,
    val rejectAfterChallengeExhausted: Boolean = false,
) {
    init {
        require(minReserveRatio in 0.0..0.5) { "minReserveRatio must be in 0.0..0.5." }
        require(minReserveMillis >= 0L) { "minReserveMillis must not be negative." }
        require(maxChallengesPerTurn >= 0) { "maxChallengesPerTurn must not be negative." }
    }
}

/** Guidance telling the harness when to stop exploring and reserve time for final verification. */
@ExperimentalAgentRuntimeApi
data class VerificationBudgetAdvice(
    val inReserveWindow: Boolean,
    val shouldStopExploration: Boolean,
    val reserveMillis: Long,
    val remainingMillis: Long,
    val promptHint: String?,
)

/**
 * Turn-scoped Ring-2 [CompletionHook] and [ToolOutcomeListener] for coding tasks.
 *
 * Instantiate a fresh instance per turn via [forTurn] or [factory] (wired into
 * `TurnExecutionBinding.completionHookFactory`) so turns NEVER share mutable [ExecutionEvidenceLedger] state.
 */
@ExperimentalAgentRuntimeApi
class CodingVerificationHook(
    private val ledger: ExecutionEvidenceLedger = ExecutionEvidenceLedger(),
    private val policy: VerificationReservePolicy = VerificationReservePolicy(),
    private val totalBudgetMillis: Long? = null,
    private val maxRounds: Int? = null,
) : CompletionHook, ToolOutcomeListener {
    private var challengesIssued: Int = 0

    override suspend fun check(context: CompletionCheckContext): CompletionDecision {
        // Kernel precedence: never mask mandatory kernel obligations or expired deadlines.
        if (context.hasUnresolvedObligations) return CompletionDecision.Allow
        val remaining = context.remainingBudgetMillis
        if (remaining != null && remaining <= 0L) return CompletionDecision.Allow
        if (maxRounds != null && context.round >= maxRounds - 1) return CompletionDecision.Allow
        if (isExplicitNonSuccessOutcome(context)) return CompletionDecision.Allow

        val evidence = ledger.snapshot()
        val reasons = evidence.unmetReasons()
        if (reasons.isEmpty()) return CompletionDecision.Allow

        val summaryReason = reasons.joinToString("; ")
        if (challengesIssued >= policy.maxChallengesPerTurn) {
            return if (policy.rejectAfterChallengeExhausted) {
                CompletionDecision.Reject(summaryReason)
            } else {
                CompletionDecision.Allow
            }
        }
        challengesIssued += 1
        val reserveNote = remaining?.let { buildReserveSuffix(it, evidence) }.orEmpty()
        val promptHint = buildString {
            append("Before finishing, resolve the following verification requirement(s): ")
            append(summaryReason)
            append(". Run a targeted verification check or terminate running processes cleanly, ")
            append("or report a concrete blocker if verification cannot run.")
            if (reserveNote.isNotEmpty()) append(" ").append(reserveNote)
        }
        return CompletionDecision.Challenge(reason = summaryReason, promptHint = promptHint)
    }

    /** Records canonical Ring-1 tool outcomes into this turn's isolated [ExecutionEvidenceLedger]. */
    override suspend fun onToolOutcome(event: ToolOutcomeEvent) {
        val shortName = event.toolName.substringAfterLast("__").lowercase()
        val args = parseJsonObject(event.argumentsJson)
        val out = parseJsonObject(event.outputJson)
        if (event.operationId != null && event.errorCode == "TOOL_TIMEOUT") {
            ledger.recordUnresolvedOperation(event.operationId!!, event.toolName, "TOOL_TIMEOUT")
        }
        when {
            shortName in MUTATION_TOOLS -> recordFileMutation(event, shortName, args, out)
            shortName in SHELL_TOOLS -> recordShellOutcome(event, args, out)
            shortName in KILL_PROCESS_TOOLS -> recordProcessTermination(event, args, out, requireExplicit = true)
            shortName in POLL_PROCESS_TOOLS || shortName in STDIN_PROCESS_TOOLS -> recordProcessTermination(event, args, out, requireExplicit = false)
        }
    }

    /** Returns an immutable snapshot of the execution evidence accumulated for this turn. */
    fun evidenceSnapshot(): ExecutionEvidenceSnapshot = ledger.snapshot()

    override fun evaluateBudgetHint(remainingBudgetMillis: Long, round: Int): String? {
        if (round <= 0 || (maxRounds != null && round >= maxRounds - 1)) return null
        val advice = evaluateReserve(remainingBudgetMillis)
        if (advice.promptHint != null) return advice.promptHint
        if (!advice.inReserveWindow) return null
        return "Time budget reserve active (${remainingBudgetMillis / 1000L}s left, reserve=${advice.reserveMillis / 1000L}s): " +
            "stop broad exploration now, apply your best change or conclude with concrete findings, and run a fast verification pass."
    }

    /** Evaluates whether remaining turn time has entered the reserved verification window. */
    fun evaluateReserve(remainingBudgetMillis: Long): VerificationBudgetAdvice {
        val evidence = ledger.snapshot()
        val reserve = computeReserveMillis(totalBudgetMillis, policy)
        val inReserve = remainingBudgetMillis in 1L..reserve
        val stopExploration = inReserve && (evidence.hasBlockingIssues || evidence.verifiedMutations.isNotEmpty())
        val hint = if (stopExploration) {
            val unmet = evidence.unmetReasons().joinToString("; ").ifBlank { "confirm final state" }
            "Verification reserve active (${remainingBudgetMillis / 1000L}s left, reserve=${reserve / 1000L}s): " +
                "stop broad exploration now and run a focused verification pass ($unmet)."
        } else {
            null
        }
        return VerificationBudgetAdvice(inReserve, stopExploration, reserve, remainingBudgetMillis, hint)
    }

    fun resetForTurn() {
        challengesIssued = 0
    }

    private fun recordFileMutation(event: ToolOutcomeEvent, toolName: String, args: JsonObject?, out: JsonObject?) {
        val path = args?.str("path") ?: args?.str("file_path") ?: args?.str("target_file") ?: args?.str("filename") ?: "<unknown>"
        val ok = event.status == ItemStatus.COMPLETED && out?.bool("ok") != false
        val reason = event.errorCode ?: out?.str("code") ?: out?.str("message") ?: out?.str("error")
        ledger.recordMutationAttempt(event.round, event.callId, path, toolName, ok, reason, event.recordedAtEpochMillis)
    }

    private fun recordShellOutcome(event: ToolOutcomeEvent, args: JsonObject?, out: JsonObject?) {
        val command = args?.str("command") ?: args?.str("cmd") ?: ""
        val statusText = out?.str("status")?.lowercase()
        val processId = out?.str("session_id") ?: out?.str("process_id") ?: out?.str("pid")
        val explicitMutated = hasExplicitShellMutation(out)
        val unobservedMutating = event.errorCode != "APPROVAL_DENIED" && isUnobservedMutatingShell(command, out)
        if (statusText == "running" && processId != null) {
            if (explicitMutated || unobservedMutating) recordShellMutations(event, out)
            ledger.recordProcessStarted(processId, command.ifBlank { "<shell>" })
            return
        }
        if (explicitMutated) {
            recordShellMutations(event, out)
            return
        }
        if (unobservedMutating) {
            recordShellMutations(event, out)
        }
        if (command.isBlank()) return
        val exitCode = out?.int("exit_code") ?: out?.int("exitCode")
        val commandSucceeded = out?.bool("command_succeeded")
        val exitReliable = out?.bool("exit_status_reliable") != false
        val passed = event.status == ItemStatus.COMPLETED && out?.bool("ok") != false && commandSucceeded != false && (exitCode == null || exitCode == 0)
        if (passed && !exitReliable) return
        if (!passed && isInvalidVerificationInvocation(exitCode, out)) return
        ledger.recordVerificationCheck(event.round, event.callId, command, passed, exitCode, recordedAtEpochMillis = event.recordedAtEpochMillis)
    }

    private fun recordProcessTermination(event: ToolOutcomeEvent, args: JsonObject?, out: JsonObject?, requireExplicit: Boolean) {
        val explicitMutated = hasExplicitShellMutation(out)
        if (explicitMutated) recordShellMutations(event, out)
        val procId = args?.str("session_id") ?: args?.str("process_id") ?: out?.str("session_id") ?: out?.str("process_id") ?: return
        val errorCode = event.errorCode ?: out?.str("code")
        if (errorCode in NON_RUNNING_PROCESS_ERRORS) return
        val tracked = ledger.activeProcess(procId)
        val exitCode = out?.int("exit_code") ?: out?.int("exitCode")
        val verified = isProcessTerminationVerified(event.status, errorCode, out, exitCode, requireExplicit, ledger.hasUnverifiedKill(procId))
        if (requireExplicit || verified) ledger.recordProcessTerminated(procId, exitCode, terminationVerified = verified)
        if (!requireExplicit && verified && !explicitMutated && tracked != null && exitCode != null && tracked.command.isNotBlank()) {
            recordPolledProcessVerification(event, out, tracked, exitCode)
        }
    }

    private fun isProcessTerminationVerified(
        status: ItemStatus,
        errorCode: String?,
        out: JsonObject?,
        exitCode: Int?,
        requireExplicit: Boolean,
        priorUnverifiedKill: Boolean,
    ): Boolean {
        if (status != ItemStatus.COMPLETED || errorCode == "TERMINATION_UNVERIFIED") return false
        val statusText = out?.str("status")?.lowercase()
        val runningFlag = out?.bool("running")
        if (!requireExplicit && !priorUnverifiedKill && statusText == "exited" && runningFlag == false && exitCode != null) {
            return true
        }
        val explicitFlag = out?.bool("terminationVerified") ?: out?.bool("termination_verified")
        if (explicitFlag == false) return false
        if (priorUnverifiedKill) return explicitFlag == true
        return explicitFlag == true || out?.bool("terminated") == true || runningFlag == false || statusText in TERMINAL_PROCESS_STATES
    }

    private fun recordPolledProcessVerification(
        event: ToolOutcomeEvent,
        out: JsonObject?,
        tracked: BackgroundProcessRecord,
        exitCode: Int,
    ) {
        val exitReliable = out?.bool("exit_status_reliable") != false
        val passed = out?.bool("command_succeeded") != false && exitCode == 0
        if (!passed && isInvalidVerificationInvocation(exitCode, out)) return
        if (!passed || exitReliable) {
            ledger.recordVerificationCheck(
                round = event.round,
                callId = event.callId,
                command = tracked.command,
                passed = passed,
                exitCode = exitCode,
                startedAtMutationSeq = tracked.startedAtMutationSeq,
                recordedAtEpochMillis = event.recordedAtEpochMillis,
            )
        }
    }

    private fun isInvalidVerificationInvocation(exitCode: Int?, out: JsonObject?): Boolean {
        if (exitCode == 127) return true
        if (exitCode != 2 && exitCode != 4) return false
        val combined = buildString {
            out?.str("stderr")?.let { append(it).append('\n') }
            out?.str("stderr_tail")?.let { append(it).append('\n') }
            out?.str("stdout")?.let { append(it).append('\n') }
            out?.str("stdout_tail")?.let { append(it) }
        }.lowercase()
        if (combined.isBlank()) return false
        if (REAL_TEST_FAILURE_MARKERS.any { it in combined }) return false
        return if (exitCode == 4) {
            PYTEST_USAGE_MISSING_MARKERS.any { it in combined }
        } else {
            INVALID_TARGET_EXIT2_MARKERS.any { it in combined }
        }
    }

    private fun hasExplicitShellMutation(out: JsonObject?): Boolean {
        val sourceFlag = out?.bool("source_mutated") ?: out?.bool("sourceMutated")
        if (sourceFlag == false) return false
        val paths = out?.strList("mutatedPaths").orEmpty().ifEmpty { out?.strList("mutated_files").orEmpty() }
        if (paths.isNotEmpty()) return VerificationScopeMatcher.hasNonEphemeralPath(paths)
        val flag = out?.bool("workspace_mutated") ?: out?.bool("workspaceMutated")
        return sourceFlag == true || flag == true
    }

    private fun isUnobservedMutatingShell(command: String, out: JsonObject?): Boolean {
        val flag = out?.bool("workspace_mutated") ?: out?.bool("workspaceMutated")
        return flag == null && hasMutatingShellSegment(command)
    }

    private fun recordShellMutations(event: ToolOutcomeEvent, out: JsonObject?) {
        val mutatedPaths = out?.strList("mutatedPaths").orEmpty().ifEmpty { out?.strList("mutated_files").orEmpty() }
        ledger.recordShellWorkspaceMutation(event.round, event.callId, mutatedPaths, event.toolName, event.recordedAtEpochMillis)
    }

    private fun buildReserveSuffix(remainingMillis: Long, evidence: ExecutionEvidenceSnapshot): String {
        val reserve = computeReserveMillis(totalBudgetMillis, policy)
        if (remainingMillis > reserve) return ""
        return "Time budget is inside the verification reserve (${remainingMillis / 1000L}s remaining; " +
            "pendingMutations=${evidence.mutationSeq - evidence.verifiedMutationSeq}); keep the check minimal and fast."
    }

    private fun isExplicitNonSuccessOutcome(context: CompletionCheckContext): Boolean {
        val outcome = context.metadata["finishOutcome"]?.trim()?.lowercase() ?: return false
        return outcome == "partial" || outcome == "blocked" || outcome == "failed"
    }

    companion object {
        private val MUTATION_TOOLS = setOf("write_file", "edit_file", "patch_file", "apply_patch", "replace_in_file", "create_file", "delete_file")
        private val SHELL_TOOLS = setOf("exec_command", "run_command", "shell", "bash")
        private val KILL_PROCESS_TOOLS = setOf("kill_process", "terminate_process", "stop_process")
        private val POLL_PROCESS_TOOLS = setOf("poll_process", "wait_process")
        private val STDIN_PROCESS_TOOLS = setOf("write_stdin", "send_stdin")
        private val TERMINAL_PROCESS_STATES = setOf("exited", "terminated", "killed", "completed", "stopped")
        private val NON_RUNNING_PROCESS_ERRORS = setOf("APPROVAL_DENIED", "INVALID_ARGUMENT", "NOT_FOUND", "SESSION_NOT_FOUND")
        private val REAL_TEST_FAILURE_MARKERS = listOf(
            "assertionerror", "segmentation fault", "fatal error:", "test failed", "failures:", "failed (",
        )
        private val INVALID_TARGET_EXIT2_MARKERS = listOf(
            "no rule to make target", "can't cd to", "no such file or directory", "does not exist", "unknown option",
            "unrecognized option", "invalid option", "illegal option", "bad substitution", "syntax error",
        )
        private val PYTEST_USAGE_MISSING_MARKERS = listOf(
            "file or directory not found", "unrecognized arguments", "no such file or directory",
        )

        /** Creates a fresh, turn-isolated [CodingVerificationHook] backed by a dedicated [ExecutionEvidenceLedger]. */
        fun forTurn(
            policy: VerificationReservePolicy = VerificationReservePolicy(),
            totalBudgetMillis: Long? = null,
            maxRounds: Int? = null,
        ): CodingVerificationHook = CodingVerificationHook(
            ledger = ExecutionEvidenceLedger(),
            policy = policy,
            totalBudgetMillis = totalBudgetMillis,
            maxRounds = maxRounds,
        )

        /** Returns a per-turn `completionHookFactory` suitable for `TurnExecutionBinding.completionHookFactory`. */
        fun factory(
            policy: VerificationReservePolicy = VerificationReservePolicy(),
            totalBudgetMillis: Long? = null,
            maxRounds: Int? = null,
        ): () -> List<CompletionHook> = { listOf(forTurn(policy, totalBudgetMillis, maxRounds)) }

        fun computeReserveMillis(totalBudgetMillis: Long?, policy: VerificationReservePolicy): Long {
            val fromRatio = totalBudgetMillis?.let { (it * policy.minReserveRatio).roundToLong() } ?: 0L
            val desired = maxOf(fromRatio, policy.minReserveMillis)
            val cap = totalBudgetMillis?.let { (it / 2L).coerceAtLeast(1L) }
            return if (cap != null) minOf(desired, cap) else desired
        }

        private fun parseJsonObject(raw: String): JsonObject? =
            runCatching { Json.parseToJsonElement(raw) as? JsonObject }.getOrNull()

        private fun JsonObject.str(key: String): String? = (this[key] as? JsonPrimitive)?.contentOrNull?.takeIf { it.isNotBlank() }
        private fun JsonObject.int(key: String): Int? = (this[key] as? JsonPrimitive)?.intOrNull
        private fun JsonObject.bool(key: String): Boolean? = (this[key] as? JsonPrimitive)?.booleanOrNull
        private fun JsonObject.strList(key: String): List<String> =
            (this[key] as? JsonArray)?.mapNotNull { (it as? JsonPrimitive)?.contentOrNull }.orEmpty()
    }
}
