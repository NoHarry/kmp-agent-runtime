package cc.noharry.agent.kit.coding

import cc.noharry.agent.ItemStatus
import cc.noharry.agent.session.CompletionCheckContext
import cc.noharry.agent.session.CompletionDecision
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.ToolOutcomeEvent
import cc.noharry.agent.session.TurnId
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.double
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class CodingHarnessTest {
    @Test
    fun rejectedEditKeyedByRoundAndCallIdCannotPromoteOnSameKey() {
        val ledger = ExecutionEvidenceLedger()
        assertFalse(ledger.recordMutationAttempt(round = 1, callId = "c1", path = "src/App.kt", toolName = "edit_file", succeeded = false, failureReason = "patch mismatch"))
        // Same (round, callId) must never promote the failed write.
        assertFalse(ledger.recordMutationAttempt(round = 1, callId = "c1", path = "src/App.kt", toolName = "edit_file", succeeded = true))
        assertEquals(0L, ledger.snapshot().mutationSeq)
        assertEquals(1, ledger.snapshot().rejectedEdits.size)

        // Fresh round with same callId succeeds cleanly while preserving historical rejection.
        assertTrue(ledger.recordMutationAttempt(round = 2, callId = "c1", path = "src/App.kt", toolName = "edit_file", succeeded = true))
        val snap = ledger.snapshot()
        assertEquals(1L, snap.mutationSeq)
        assertEquals(1, snap.verifiedMutations.size)
        assertEquals(1, snap.rejectedEdits.size)
        assertTrue(snap.needsVerification)
    }

    @Test
    fun subsequentWriteInvalidatesVerificationAndNonVerifyingCommandsDoNotClear() {
        val ledger = ExecutionEvidenceLedger()
        ledger.recordMutationAttempt(1, "c1", "src/A.kt", "write_file", succeeded = true)
        assertFalse(ledger.recordVerificationCheck(1, "c2", "git status", passed = true, exitCode = 0).countsAsVerification)
        assertFalse(ledger.recordVerificationCheck(1, "c3", "pytest | tail -n 5", passed = true, exitCode = 0).countsAsVerification)
        assertFalse(ledger.recordVerificationCheck(1, "c4", "pytest || true", passed = true, exitCode = 0).countsAsVerification)
        assertTrue(ledger.snapshot().needsVerification)

        assertTrue(ledger.recordVerificationCheck(2, "c5", "pytest tests/", passed = true, exitCode = 0).countsAsVerification)
        assertFalse(ledger.snapshot().needsVerification)

        // Subsequent write invalidates previous verification.
        ledger.recordMutationAttempt(3, "c6", "src/B.kt", "edit_file", succeeded = true)
        assertTrue(ledger.snapshot().needsVerification)
    }

    @Test
    fun runningBackgroundProcessBlocksUntilVerifiedTermination() = runTest {
        val ledger = ExecutionEvidenceLedger()
        val hook = CodingVerificationHook(ledger, VerificationReservePolicy(maxChallengesPerTurn = 1, rejectAfterChallengeExhausted = true))
        ledger.recordProcessStarted("proc-1", "python3 server.py")
        assertFalse(ledger.recordProcessTerminated("proc-1", terminationVerified = false))

        val ctx = CompletionCheckContext(SessionId("s1"), TurnId("t1"), round = 1, proposedResponse = "Done", toolCallCount = 1, hasUnresolvedObligations = false, remainingBudgetMillis = 120_000L)
        assertIs<CompletionDecision.Challenge>(hook.check(ctx))
        assertIs<CompletionDecision.Reject>(hook.check(ctx))

        assertTrue(ledger.recordProcessTerminated("proc-1", exitCode = 0, terminationVerified = true))
        assertEquals(CompletionDecision.Allow, hook.check(ctx))
    }

    @Test
    fun verificationHookObeysKernelPrecedenceAndReserveWindow() = runTest {
        val ledger = ExecutionEvidenceLedger()
        ledger.recordMutationAttempt(1, "c1", "src/Main.kt", "edit_file", succeeded = true)
        val hook = CodingVerificationHook(ledger, totalBudgetMillis = 600_000L, maxRounds = 5)
        val base = CompletionCheckContext(SessionId("s1"), TurnId("t1"), round = 1, proposedResponse = "Done", toolCallCount = 1, hasUnresolvedObligations = false, remainingBudgetMillis = 50_000L)

        // Kernel unresolved obligations, expired deadlines, and final round always take precedence.
        assertEquals(CompletionDecision.Allow, hook.check(base.copy(hasUnresolvedObligations = true)))
        assertEquals(CompletionDecision.Allow, hook.check(base.copy(remainingBudgetMillis = 0L)))
        assertEquals(CompletionDecision.Allow, hook.check(base.copy(round = 4)))

        // 10% of 600s = 60s > 45s reserve -> 50s remaining is inside reserve window.
        val advice = hook.evaluateReserve(remainingBudgetMillis = 50_000L)
        assertTrue(advice.inReserveWindow)
        assertTrue(advice.shouldStopExploration)
        assertEquals(60_000L, advice.reserveMillis)
        assertNotNull(advice.promptHint)

        val challenge = assertIs<CompletionDecision.Challenge>(hook.check(base))
        assertTrue("reserve" in challenge.promptHint.lowercase())
    }

    @Test
    fun shellProcessTrackerAdaptsYieldBackoffAndDeduplicatesPagination() {
        val ledger = ExecutionEvidenceLedger()
        ledger.recordMutationAttempt(1, "w1", "src/Lib.kt", "write_file", succeeded = true)
        val tracker = ShellProcessTracker()
        assertEquals(30_000L, tracker.recommendedInitialYieldMs("./gradlew :agent-kit:jvmTest"))
        assertEquals(15_000L, tracker.recommendedInitialYieldMs("pytest -q"))
        assertEquals(3_000L, tracker.recommendedInitialYieldMs("ls -la"))

        val started = tracker.onProcessStarted("p1", "pytest -q", running = true, ledger = ledger)
        assertEquals(1_000L, started.recommendedWaitMs)
        assertEquals(setOf("p1"), tracker.activeRunningProcessIds())

        assertEquals(1_000L, tracker.onProcessPolled("p1", running = true, outputOffset = 0L, outputLength = 50, ledger = ledger).recommendedWaitMs)
        assertEquals(2_000L, tracker.onProcessPolled("p1", running = true, outputOffset = 50L, outputLength = 50, ledger = ledger).recommendedWaitMs)
        assertEquals(5_000L, tracker.onProcessPolled("p1", running = true, outputOffset = 100L, outputLength = 50, ledger = ledger).recommendedWaitMs)
        assertEquals(10_000L, tracker.onProcessPolled("p1", running = true, outputOffset = 150L, outputLength = 50, ledger = ledger).recommendedWaitMs)
        assertEquals(10_000L, tracker.onProcessPolled("p1", running = true, outputOffset = 200L, outputLength = 50, ledger = ledger).recommendedWaitMs)

        val done = tracker.onProcessPolled("p1", running = false, outputOffset = 250L, outputLength = 40, exitCode = 0, ledger = ledger)
        assertTrue(done.terminalTransition)
        assertFalse(ledger.snapshot().needsVerification)

        // Paginating already-completed output must never double-emit receipts.
        val repage = tracker.onProcessPolled("p1", running = false, outputOffset = 250L, outputLength = 40, exitCode = 0, workspaceMutated = true, ledger = ledger)
        assertFalse(repage.terminalTransition)
        assertTrue(repage.isDuplicatePage)
        assertEquals(1L, ledger.snapshot().mutationSeq)
    }

    @Test
    fun toolSchemaHintsCoercesLosslesslyAndReportsFieldHints() {
        val schema = """
            {
              "type": "object",
              "required": ["count", "enabled", "mode"],
              "additionalProperties": false,
              "properties": {
                "count": {"type": "integer"},
                "ratio": {"type": "number"},
                "enabled": {"type": "boolean"},
                "mode": {"type": "string", "enum": ["fast", "strict"]}
              }
            }
        """.trimIndent()

        val valid = assertIs<ToolSchemaCheckResult.Valid>(
            ToolSchemaHints.validateAndCoerce(schema, """{"count":"42","ratio":"1.5","enabled":"TRUE","mode":"fast"}"""),
        )
        val obj = Json.parseToJsonElement(valid.coercedArgumentsJson).jsonObject
        assertEquals(42L, obj["count"]!!.jsonPrimitive.long)
        assertEquals(1.5, obj["ratio"]!!.jsonPrimitive.double)
        assertTrue(obj["enabled"]!!.jsonPrimitive.boolean)
        assertEquals(3, valid.coercionsApplied.size)

        val invalid = assertIs<ToolSchemaCheckResult.Invalid>(
            ToolSchemaHints.validateAndCoerce(schema, """{"count":"42.5","enabled":"yes","mode":"turbo","raito":1}"""),
        )
        assertEquals("SCHEMA_VALIDATION_FAILED", invalid.code)
        assertTrue(invalid.hints.any { it.path == "$.count" })
        assertTrue(invalid.hints.any { it.path == "$.enabled" })
        assertTrue(invalid.hints.any { it.path == "$.mode" && "fast" in it.suggestion })
        assertTrue(invalid.hints.any { it.path == "$.raito" && "ratio" in it.suggestion })
    }

    @Test
    fun nonVerifyingProbeExitOneDoesNotTripLastCheckFailed() = runTest {
        val ledger = ExecutionEvidenceLedger()
        val tracker = ShellProcessTracker()
        val hook = CodingVerificationHook(ledger)
        ledger.recordMutationAttempt(1, "w1", "src/App.kt", "edit_file", succeeded = true)
        assertTrue(ledger.recordVerificationCheck(2, "v1", "pytest -q", passed = true, exitCode = 0).countsAsVerification)
        assertFalse(ledger.snapshot().hasBlockingIssues)

        // Read-only rg/grep exiting 1 (no matches) after passing pytest must NOT trip lastCheckFailed.
        tracker.onProcessStarted("probe-1", "rg missing_symbol src/", running = false, round = 3, callId = "p1", exitCode = 1, ledger = ledger)
        assertFalse(ledger.snapshot().lastCheckFailed)
        assertFalse(ledger.snapshot().needsVerification)
        val ctx = CompletionCheckContext(SessionId("s1"), TurnId("t1"), round = 3, proposedResponse = "Done", toolCallCount = 3, hasUnresolvedObligations = false)
        assertEquals(CompletionDecision.Allow, hook.check(ctx))
    }

    @Test
    fun toolSchemaHintsPreservesUnionTypesAndRejectsUnsafeDoubleIntegers() {
        val schema = """
            {
              "type": "object",
              "properties": {
                "id": {"type": ["string", "integer"]},
                "count": {"type": "integer"}
              }
            }
        """.trimIndent()
        val valid = assertIs<ToolSchemaCheckResult.Valid>(
            ToolSchemaHints.validateAndCoerce(schema, """{"id":"42","count":10.0}"""),
        )
        val obj = Json.parseToJsonElement(valid.coercedArgumentsJson).jsonObject
        assertTrue(obj["id"]!!.jsonPrimitive.isString)
        assertEquals("42", obj["id"]!!.jsonPrimitive.content)
        assertEquals(10L, obj["count"]!!.jsonPrimitive.long)
        assertEquals(1, valid.coercionsApplied.size)

        // 1e19 exceeds IEEE-754 exact safe integer range (±2^53) and must be rejected instead of saturating.
        val unsafe = assertIs<ToolSchemaCheckResult.Invalid>(
            ToolSchemaHints.validateAndCoerce(schema, """{"id":"42","count":1e19}"""),
        )
        assertTrue(unsafe.hints.any { it.path == "$.count" })
    }

    @Test
    fun trustedVerificationAllowsPipesInSubstitutionsAndQuotesButRejectsTopLevelMasks() {
        val trusted = listOf(
            """test ! -e index.html && echo "entries=$(find . -mindepth 1 | wc -l)"""",
            """test ! -e index.html && echo entries=$(find . -mindepth 1 | wc -l)""",
            """test "$(find . -mindepth 1 | wc -l)" -eq 0""",
            """[ ! -e index.html ] && echo "$(ls -A | wc -l)"""",
            """[[ ! -e index.html ]] && echo 'ok|done'""",
            """test ! -e index.html && echo "entries=`find . -mindepth 1 | wc -l`"""",
            """pytest -k "foo|bar"""",
            """node -e 'if (a || b) process.exit(0)'""",
            """COUNT=$(find . -mindepth 1 | wc -l) && test "${'$'}COUNT" -eq 0""",
            """diff <(find a | sort) <(find b | sort)""",
            """pytest tests/ # don't fail""",
        )
        for (cmd in trusted) {
            assertTrue(isTrustedVerificationCommand(cmd), "Expected trusted verification command: $cmd")
        }

        val untrusted = listOf(
            """pytest | tail -n 5""",
            """cmd | true""",
            """test ! -e index.html && pytest | tail -n 5""",
            """pytest || true""",
            """test ! -e index.html && (pytest || true)""",
            """echo "entries=$(find . -mindepth 1 | wc -l)"""",
            """ls && echo "entries=$(find . -mindepth 1 | wc -l)"""",
            """COUNT=$(find . -mindepth 1 | wc -l) && echo "${'$'}COUNT"""",
            """test ! -e index.html && cat <<EOF > a.txt""",
            """pytest && touch foo.txt""",
            """pytest && echo ok > result.txt""",
            """env cp a.txt b.txt""",
            """sudo touch foo.txt""",
            """nice rm -f foo.txt""",
            """find . -name '*.tmp' -delete""",
            """pytest "unclosed | true""",
            """# pytest tests/""",
        )
        for (cmd in untrusted) {
            assertFalse(isTrustedVerificationCommand(cmd), "Expected untrusted verification command: $cmd")
        }
        assertTrue(isTrustedVerificationCommand("""mkdir -p build && pytest tests/"""))
    }

    @Test
    fun trustedCompoundVerificationClearsLedgerDebt() {
        val ledger = ExecutionEvidenceLedger()
        ledger.recordMutationAttempt(1, "c1", "index.html", "delete_file", succeeded = true)
        val check = ledger.recordVerificationCheck(
            2, "c2", """test ! -e index.html && echo "entries=$(find . -mindepth 1 | wc -l)"""",
            passed = true, exitCode = 0,
        )
        assertTrue(check.countsAsVerification)
        assertFalse(ledger.snapshot().needsVerification)
    }

    @Test
    fun terminationUnverifiedAndWorkspaceMutatedFlagPreserveDebt() = runTest {
        val hook = CodingVerificationHook()
        val sid = SessionId("s-term")
        val tid = TurnId("t-term")
        hook.onToolOutcome(
            ToolOutcomeEvent(sid, tid, 1, "c1", "shell", "sh", "op1", """{"command":"sleep 99"}""", """{"status":"running","process_id":"p1"}""", ItemStatus.COMPLETED),
        )
        hook.onToolOutcome(
            ToolOutcomeEvent(
                sid, tid, 2, "c2", "kill_process", "sh", "op2", """{"process_id":"p1"}""",
                """{"code":"TERMINATION_UNVERIFIED","exited":true,"running":false,"status":"exited"}""",
                ItemStatus.FAILED, errorCode = "TERMINATION_UNVERIFIED",
            ),
        )
        // A plain poll reporting running=false without explicit termination_verified=true must NOT clear an unverified kill.
        hook.onToolOutcome(
            ToolOutcomeEvent(
                sid, tid, 3, "c3", "poll_process", "sh", "op3", """{"process_id":"p1"}""",
                """{"running":false,"status":"exited"}""", ItemStatus.COMPLETED,
            ),
        )
        assertTrue(hook.evidenceSnapshot().runningProcesses.isNotEmpty())
        hook.onToolOutcome(
            ToolOutcomeEvent(
                sid, tid, 4, "c4", "shell", "sh", "op4", """{"command":"pytest"}""",
                """{"ok":true,"exit_code":0,"workspace_mutated":true}""", ItemStatus.COMPLETED,
            ),
        )
        assertTrue(hook.evidenceSnapshot().needsVerification)
    }

    @Test
    fun unobservedMutatingShellRestoresVerificationDebtAfterCleanVerify() = runTest {
        val hook = CodingVerificationHook()
        val sid = SessionId("s-mut"); val tid = TurnId("t-mut")
        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 1, "c1", "write_file", "fs", "op1", """{"path":"a.txt"}""", """{"ok":true}""", ItemStatus.COMPLETED))
        assertTrue(hook.evidenceSnapshot().needsVerification)
        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 2, "c2", "shell", "sh", "op2", """{"command":"pytest"}""", """{"ok":true,"exit_code":0,"workspace_mutated":false}""", ItemStatus.COMPLETED))
        assertFalse(hook.evidenceSnapshot().needsVerification)
        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 3, "c3", "shell", "sh", "op3", """{"command":"cp a.txt b.txt || true"}""", """{"ok":true,"exit_code":0}""", ItemStatus.COMPLETED))
        assertTrue(hook.evidenceSnapshot().needsVerification)
        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 4, "c4", "shell", "sh", "op4", """{"command":"pytest"}""", """{"ok":true,"exit_code":0}""", ItemStatus.COMPLETED))
        assertFalse(hook.evidenceSnapshot().needsVerification)
        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 5, "c5", "shell", "sh", "op5", """{"command":"echo hi | tee c.txt"}""", """{"ok":true,"exit_code":0}""", ItemStatus.COMPLETED))
        assertTrue(hook.evidenceSnapshot().needsVerification)
    }

    @Test
    fun gitGlobalFlagsAndSudoBooleanFlagsPreserveVerificationDebt() = runTest {
        val sid = SessionId("s-flags"); val tid = TurnId("t-flags")
        val commands = listOf(
            "env cp a b", "git restore file", "git -C . restore file",
            "sudo -n cp a b", "git -C . status", "git switch topic", "git -C . switch topic", "git branch -D tmp",
        )
        for (cmd in commands) {
            val hook = CodingVerificationHook()
            hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 1, "m1", "write_file", "fs", "op1", """{"path":"a"}""", """{"ok":true}""", ItemStatus.COMPLETED))
            hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 2, "s1", "shell", "sh", "op2", """{"command":"$cmd"}""", """{"ok":true,"exit_code":0}""", ItemStatus.COMPLETED))
            assertTrue(hook.evidenceSnapshot().needsVerification, "Expected needsVerification=true for '$cmd'")
        }
        val cleanHook = CodingVerificationHook()
        cleanHook.onToolOutcome(ToolOutcomeEvent(sid, tid, 1, "m1", "write_file", "fs", "op1", """{"path":"a"}""", """{"ok":true}""", ItemStatus.COMPLETED))
        cleanHook.onToolOutcome(ToolOutcomeEvent(sid, tid, 2, "v1", "shell", "sh", "op2", """{"command":"pytest"}""", """{"ok":true,"exit_code":0}""", ItemStatus.COMPLETED))
        assertFalse(cleanHook.evidenceSnapshot().needsVerification)
        cleanHook.onToolOutcome(ToolOutcomeEvent(sid, tid, 3, "b1", "shell", "sh", "op3", """{"command":"git -C . branch --show-current"}""", """{"ok":true,"exit_code":0}""", ItemStatus.COMPLETED))
        cleanHook.onToolOutcome(ToolOutcomeEvent(sid, tid, 4, "b2", "shell", "sh", "op4", """{"command":"git -c core.pager=cat branch --list"}""", """{"ok":true,"exit_code":0}""", ItemStatus.COMPLETED))
        assertFalse(cleanHook.evidenceSnapshot().needsVerification)
        cleanHook.onToolOutcome(ToolOutcomeEvent(sid, tid, 5, "g1", "shell", "sh", "op5", """{"command":"git -C . switch topic"}""", """{"ok":true,"exit_code":0}""", ItemStatus.COMPLETED))
        assertTrue(cleanHook.evidenceSnapshot().needsVerification)
    }
}
