@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.coding

import cc.noharry.agent.ItemStatus
import cc.noharry.agent.kit.trajectory.MetricsExportV1
import cc.noharry.agent.kit.trajectory.TrajectoryProjector
import cc.noharry.agent.session.CompletionCheckContext
import cc.noharry.agent.session.CompletionDecision
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.ToolOutcomeEvent
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.store.AcquireResult
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.CreateTreeRequest
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.PendingEvent
import cc.noharry.agent.store.SessionChange
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.WriteAuthority
import cc.noharry.agent.vfs.VfsFileSystem
import cc.noharry.agent.vfs.VfsMemorySource
import cc.noharry.agent.vfs.VfsSearchResult
import cc.noharry.agent.vfs.VfsSourceResolver
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class CodingVerificationUpgradesTest {
    @Test
    fun ephemeralCacheMutationsAndSourceMutatedFalseDoNotInvalidatePassingVerification() = runTest {
        val hook = CodingVerificationHook()
        val sid = SessionId("s-cache")
        val tid = TurnId("t-cache")
        hook.onToolOutcome(outcome(sid, tid, 1, "m1", "edit_file", """{"path":"src/app.py"}""", """{"ok":true}"""))
        assertTrue(hook.evidenceSnapshot().needsVerification)

        val cacheOut = """{"ok":true,"exit_code":0,"workspace_mutated":true,"source_mutated":false,"mutated_files":[".pytest_cache/v/cache/nodeids","src/__pycache__/app.cpython-312.pyc"]}"""
        hook.onToolOutcome(outcome(sid, tid, 2, "v1", "exec_command", """{"command":"pytest tests/test_app.py"}""", cacheOut))
        assertFalse(hook.evidenceSnapshot().needsVerification)

        // Read-only sed (no -i) preserves clean verification; in-place sed -i restores mutation debt.
        hook.onToolOutcome(outcome(sid, tid, 3, "r1", "exec_command", """{"command":"sed -n '1,40p' src/app.py"}""", """{"ok":true,"exit_code":0}"""))
        assertFalse(hook.evidenceSnapshot().needsVerification)
        hook.onToolOutcome(outcome(sid, tid, 4, "m2", "exec_command", """{"command":"sed -i 's/foo/bar/g' src/app.py"}""", """{"ok":true,"exit_code":0}"""))
        assertTrue(hook.evidenceSnapshot().needsVerification)

        val mypyOut = """{"ok":true,"exit_code":0,"workspace_mutated":true,"mutated_files":[".mypy_cache/3.12/app.meta.json",".gradle/caches/tmp"]}"""
        hook.onToolOutcome(outcome(sid, tid, 5, "v2", "exec_command", """{"command":"pytest tests/test_app.py"}""", mypyOut))
        assertFalse(hook.evidenceSnapshot().needsVerification)
        val ctx = CompletionCheckContext(sid, tid, round = 5, proposedResponse = "Done", toolCallCount = 5, hasUnresolvedObligations = false)
        assertEquals(CompletionDecision.Allow, hook.check(ctx))
    }

    private fun outcome(
        sid: SessionId, tid: TurnId, round: Int, callId: String, tool: String, args: String, out: String,
    ) = ToolOutcomeEvent(sid, tid, round, callId, tool, "sh", "op-$callId", args, out, ItemStatus.COMPLETED)

    @Test
    fun failedVerificationIsNotClearedByExclusionFilterOrUnrelatedCommand() = runTest {
        val ledger = ExecutionEvidenceLedger()
        ledger.recordMutationAttempt(1, "m1", "src/solver.py", "edit_file", succeeded = true)

        // Initial verification fails.
        ledger.recordVerificationCheck(2, "v1", "pytest tests/test_solver.py", passed = false, exitCode = 1)
        assertTrue(ledger.snapshot().lastCheckFailed)
        assertEquals(listOf("pytest tests/test_solver.py"), ledger.snapshot().unresolvedVerificationFailures)

        // Narrowing out the failing test with -k "not ..." or --skip must NOT clear the failure.
        ledger.recordVerificationCheck(3, "v2", """pytest tests/test_solver.py -k "not test_edge"""", passed = true, exitCode = 0)
        assertTrue(ledger.snapshot().lastCheckFailed)
        assertEquals(1, ledger.snapshot().unresolvedVerificationFailures.size)

        ledger.recordVerificationCheck(4, "v3", "cargo test --skip slow_case", passed = true, exitCode = 0)
        assertTrue(ledger.snapshot().lastCheckFailed)

        // Unrelated command (e.g. a quick syntax check or different target) does not clear the failing test file.
        ledger.recordVerificationCheck(5, "v4", "pytest tests/test_other.py", passed = true, exitCode = 0)
        assertTrue(ledger.snapshot().lastCheckFailed)

        // Re-running the failing test target without exclusions clears the failure and verification debt.
        ledger.recordVerificationCheck(6, "v5", "pytest tests/test_solver.py", passed = true, exitCode = 0)
        assertFalse(ledger.snapshot().lastCheckFailed)
        assertTrue(ledger.snapshot().unresolvedVerificationFailures.isEmpty())
        assertFalse(ledger.snapshot().needsVerification)
    }

    @Test
    fun unrelatedSelectorsSubcommandsDryRunsAndNestedScratchPathsAreHandledStrictly() {
        val pairs = listOf(
            "pytest -k test_a" to "pytest -k test_b",
            "./gradlew test --tests A" to "./gradlew test --tests B",
            "cargo test -p foo" to "cargo test -p bar",
            "cargo test" to "cargo check",
            "pytest tests/test_a.py" to "pytest --collect-only",
        )
        for ((failCmd, passCmd) in pairs) {
            val ledger = ExecutionEvidenceLedger()
            ledger.recordMutationAttempt(1, "m1", "src/main/kotlin/com/example/scratch/Compiler.kt", "edit_file", succeeded = true)
            assertTrue(ledger.snapshot().needsVerification, "Nested scratch source file must count as real mutation")
            ledger.recordVerificationCheck(2, "v1", failCmd, passed = false, exitCode = 1)
            ledger.recordVerificationCheck(3, "v2", passCmd, passed = true, exitCode = 0)
            assertTrue(ledger.snapshot().lastCheckFailed, "'$passCmd' must NOT clear failure of '$failCmd'")
        }
        assertFalse(isTrustedVerificationCommand("pytest --collect-only"))
        assertFalse(VerificationScopeMatcher.isEphemeralOrScratchPath("src/main/kotlin/com/example/scratch/Compiler.kt"))
        assertTrue(VerificationScopeMatcher.isEphemeralOrScratchPath("scratch/tmp.py"))
        assertTrue(VerificationScopeMatcher.isEphemeralOrScratchPath(".bothy/scratch/notes.txt"))
    }

    @Test
    fun backgroundPollTerminationRecordsVerificationAndRespectsExitReliability() = runTest {
        val hook = CodingVerificationHook()
        val sid = SessionId("s-bg")
        val tid = TurnId("t-bg")
        hook.onToolOutcome(
            ToolOutcomeEvent(sid, tid, 1, "m1", "edit_file", "fs", "op1", """{"path":"src/lib.rs"}""", """{"ok":true}""", ItemStatus.COMPLETED),
        )

        // Masked pipeline reporting exit_status_reliable=false must NOT clear verification debt.
        hook.onToolOutcome(
            ToolOutcomeEvent(
                sid, tid, 2, "v0", "exec_command", "sh", "op2",
                """{"command":"cargo test"}""",
                """{"ok":true,"exit_code":0,"exit_status_reliable":false,"source_mutated":false}""",
                ItemStatus.COMPLETED,
            ),
        )
        assertTrue(hook.evidenceSnapshot().needsVerification)

        // Background test starts running, then finishes on poll_process with exit_code=0.
        hook.onToolOutcome(
            ToolOutcomeEvent(
                sid, tid, 3, "bg1", "exec_command", "sh", "op3",
                """{"command":"cargo test"}""",
                """{"ok":true,"status":"running","session_id":"proc-cargo"}""",
                ItemStatus.COMPLETED,
            ),
        )
        assertTrue(hook.evidenceSnapshot().runningProcesses.any { it.processId == "proc-cargo" })

        hook.onToolOutcome(
            ToolOutcomeEvent(
                sid, tid, 4, "bg2", "poll_process", "sh", "op4",
                """{"session_id":"proc-cargo"}""",
                """{"ok":true,"status":"exited","running":false,"exit_code":0,"source_mutated":false}""",
                ItemStatus.COMPLETED,
            ),
        )
        assertTrue(hook.evidenceSnapshot().runningProcesses.isEmpty())
        assertFalse(hook.evidenceSnapshot().needsVerification)
        assertFalse(hook.evidenceSnapshot().lastCheckFailed)
    }

    @Test
    fun naturalExitWithoutSubreaperClearsRunningWhileUnverifiedKillStillBlocks() = runTest {
        val hook = CodingVerificationHook.forTurn()
        val sid = SessionId("s-natural-exit")
        val tid = TurnId("t-natural-exit")
        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 1, "m1", "edit_file", "ws", "op1", """{"path":"runtime/shared_heap.c"}""", """{"ok":true}""", ItemStatus.COMPLETED))
        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 2, "b1", "exec_command", "sh", "op2", """{"command":"make -j8"}""", """{"ok":true,"status":"running","running":true,"session_id":"proc-13"}""", ItemStatus.COMPLETED))
        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 3, "b2", "poll_process", "sh", "op3", """{"session_id":"proc-13"}""", """{"ok":true,"status":"exited","running":false,"exit_code":0,"command_succeeded":true,"termination_verified":false,"source_mutated":false}""", ItemStatus.COMPLETED))
        assertTrue(hook.evidenceSnapshot().runningProcesses.isEmpty())
        assertFalse(hook.evidenceSnapshot().needsVerification)

        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 4, "bg1", "exec_command", "sh", "op4", """{"command":"sleep 300"}""", """{"ok":true,"status":"running","running":true,"session_id":"proc-bg"}""", ItemStatus.COMPLETED))
        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 5, "k1", "kill_process", "sh", "op5", """{"session_id":"proc-bg"}""", """{"ok":false,"code":"TERMINATION_UNVERIFIED","status":"termination_unverified","running":false,"termination_verified":false}""", ItemStatus.FAILED, errorCode = "TERMINATION_UNVERIFIED"))
        assertTrue(hook.evidenceSnapshot().runningProcesses.any { it.processId == "proc-bg" })
    }

    @Test
    fun invalidTestTargetInvocationDoesNotBlockSubsequentPassingChecks() = runTest {
        val hook = CodingVerificationHook.forTurn()
        val sid = SessionId("s-invalid-target")
        val tid = TurnId("t-invalid-target")
        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 1, "m1", "edit_file", "ws", "op1", """{"path":"runtime/shared_heap.c"}""", """{"ok":true}""", ItemStatus.COMPLETED))
        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 2, "bad1", "exec_command", "sh", "op2", """{"command":"make -C testsuite one DIR=tests/gc"}""", """{"ok":true,"status":"exited","running":false,"exit_code":2,"command_succeeded":false,"stderr":"make: *** No rule to make target 'tests/gc'. Stop."}""", ItemStatus.COMPLETED))
        assertTrue(hook.evidenceSnapshot().unresolvedVerificationFailures.isEmpty())

        hook.onToolOutcome(ToolOutcomeEvent(sid, tid, 3, "ok1", "exec_command", "sh", "op3", """{"command":"make -C testsuite one DIR=tests/gc-roots"}""", """{"ok":true,"status":"exited","running":false,"exit_code":0,"command_succeeded":true,"source_mutated":false}""", ItemStatus.COMPLETED))
        assertFalse(hook.evidenceSnapshot().needsVerification)
        assertTrue(hook.evidenceSnapshot().unmetReasons().isEmpty())
    }

    @Test
    fun heredocVerificationScriptsClearDebtAndKeepFileRedirectsMutating() = runTest {
        val hook = CodingVerificationHook.forTurn()
        val sid = SessionId("s-heredoc")
        val tid = TurnId("t-heredoc")
        hook.onToolOutcome(outcome(sid, tid, 1, "m1", "write_file", """{"path":"attack.py"}""", """{"ok":true}"""))
        assertTrue(hook.evidenceSnapshot().needsVerification)

        val verifyCmd = "python3 - <<'PY'\nif 2 > 1 and (1 | 2) == 3:\n    print('OK')\nPY"
        assertTrue(isTrustedVerificationCommand(verifyCmd))
        assertFalse(hasMutatingShellSegment(verifyCmd))
        hook.onToolOutcome(outcome(sid, tid, 2, "v1", "exec_command", """{"command":${Json.encodeToString(verifyCmd)}}""", """{"ok":true,"exit_code":0,"source_mutated":false}"""))
        assertFalse(hook.evidenceSnapshot().needsVerification)
        assertEquals(CompletionDecision.Allow, hook.check(CompletionCheckContext(sid, tid, 2, "Done", 2, false)))

        val mutCmd = "cat <<'EOF' > generated.txt\nhello\nEOF"
        assertFalse(isTrustedVerificationCommand(mutCmd))
        assertTrue(hasMutatingShellSegment(mutCmd))
    }

    @Test
    fun exploratoryAdHocFailureClearsOnPassingCheckWhileRunnerFailureStaysPinned() = runTest {
        val hook = CodingVerificationHook.forTurn()
        val sid = SessionId("s-adhoc")
        val tid = TurnId("t-adhoc")
        hook.onToolOutcome(outcome(sid, tid, 1, "bad-sh", "exec_command", """{"command":"set -euo pipefail\nopenssl version"}""", """{"ok":true,"exit_code":2,"stderr":"/bin/sh: 1: set: Illegal option -o pipefail"}"""))
        hook.onToolOutcome(outcome(sid, tid, 2, "bad-sql", "exec_command", """{"command":"sqlite3 app.db \"SELECT broken\""}""", """{"ok":true,"exit_code":1,"stderr":"Parse error"}"""))
        assertTrue(hook.evidenceSnapshot().unresolvedVerificationFailures.isEmpty())
        assertTrue(hook.evidenceSnapshot().lastCheckFailed)

        hook.onToolOutcome(outcome(sid, tid, 3, "m1", "write_file", """{"path":"solution.sql"}""", """{"ok":true}"""))
        hook.onToolOutcome(outcome(sid, tid, 4, "v1", "exec_command", """{"command":"sqlite3 app.db \"SELECT 1\""}""", """{"ok":true,"exit_code":0,"source_mutated":false}"""))
        assertFalse(hook.evidenceSnapshot().lastCheckFailed)
        assertFalse(hook.evidenceSnapshot().needsVerification)
        assertEquals(CompletionDecision.Allow, hook.check(CompletionCheckContext(sid, tid, 4, "Done", 4, false)))
    }

    @Test
    fun vfsSearchPreservesPartialMatchesOnScanAndMatchBudget() = runTest {
        val manifestJson = """
            {
              "schemaVersion": 1,
              "vfsContractVersion": "1.0.0",
              "workspaceRoot": "/",
              "mounts": [
                {"id":"base","source":"memory://base","target":"/","mode":"readWrite","priority":10}
              ]
            }
        """.trimIndent()
        val source = VfsMemorySource(
            mapOf(
                "a.txt" to "needle alpha\nneedle beta\n",
                "b.txt" to "needle gamma\n" + "x".repeat(400),
            ),
        )
        val vfs = VfsFileSystem.fromJson(manifestJson, VfsSourceResolver { source })

        val matchLimited = assertIs<VfsSearchResult.Matches>(vfs.search("/", "needle", maxMatches = 2, maxScanBytes = 10_000))
        assertEquals(2, matchLimited.matches.size)
        assertTrue(matchLimited.truncated)
        assertEquals("MATCH_LIMIT", matchLimited.truncationReason)

        val scanLimited = assertIs<VfsSearchResult.Matches>(vfs.search("/", "needle", maxMatches = 10, maxScanBytes = 64))
        assertTrue(scanLimited.matches.isNotEmpty())
        assertTrue(scanLimited.truncated)
        assertEquals("SCAN_BUDGET", scanLimited.truncationReason)
    }

    @Test
    fun trajectoryAndMetricsExportSplitNoticeKindsAndExpandedSchemaErrors() = runTest {
        val store = MemorySessionStore()
        val treeId = TreeId("tree-notices")
        val sessionId = SessionId("sess-notices")
        val streamId = StreamId.forSession(sessionId)
        val turnId = TurnId("t-n1")

        store.createTree(CreateTreeRequest(treeId, sessionId, createdAtEpochMillis = 1_000L))
        val lease = assertIs<AcquireResult.Acquired>(store.acquire(treeId)).lease
        val auth = WriteAuthority.TreeOwner(treeId, lease.epoch)
        val events = listOf(
            PendingEvent(streamId, "v2.turn.started", """{"turnId":"t-n1","spanId":"sp-1","inputText":"Fix bug"}""", turnId, "sp-1", 1_000L),
            PendingEvent(streamId, "v2.model.request", """{"turnId":"t-n1","round":1,"modelId":"m1"}""", turnId, "sp-1", 1_050L),
            PendingEvent(streamId, "v2.tool.started", """{"turnId":"t-n1","callId":"c1","tool":"exec_command","source":"BACKEND","argumentsJson":"{\"command\":\"ls\"}","aliasRemapped":1}""", turnId, "sp-1", 1_100L),
            PendingEvent(streamId, "v2.tool.result", """{"turnId":"t-n1","callId":"c1","tool":"exec_command","output":"{\"ok\":false,\"code\":\"INVALID_ARGUMENT\"}","status":"FAILED","errorCode":"INVALID_ARGUMENT"}""", turnId, "sp-1", 1_150L),
            PendingEvent(streamId, "v2.tool.started", """{"turnId":"t-n1","callId":"c2","tool":"apply_patch","source":"BACKEND","argumentsJson":"{}"}""", turnId, "sp-1", 1_200L),
            PendingEvent(streamId, "v2.tool.result", """{"turnId":"t-n1","callId":"c2","tool":"apply_patch","output":"{\"ok\":false,\"code\":\"PATCH_SYNTAX_ERROR\"}","status":"FAILED","errorCode":"PATCH_SYNTAX_ERROR"}""", turnId, "sp-1", 1_250L),
            PendingEvent(streamId, "v2.notice.recorded", """{"turnId":"t-n1","kind":"BUDGET_LOW","message":"Low budget"}""", turnId, "sp-1", 1_300L),
            PendingEvent(streamId, "v2.notice.recorded", """{"turnId":"t-n1","kind":"RETRY","message":"Verify before finishing"}""", turnId, "sp-1", 1_400L),
            PendingEvent(streamId, "v2.notice.recorded", """{"turnId":"t-n1","kind":"COMPACTION","message":"Compacted"}""", turnId, "sp-1", 1_500L),
            PendingEvent(streamId, "v2.turn.finished", """{"turnId":"t-n1","spanId":"sp-1","status":"COMPLETED","finalResponse":"Done","usage":{"in":500,"out":50}}""", turnId, "sp-1", 1_600L),
        )
        assertIs<CommitResult.Committed>(store.commit(treeId, SessionChange(OperationId("op-n1"), "d-n1", auth, events = events, committedAtEpochMillis = 1_600L)))

        val view = TrajectoryProjector().projectSession(store, treeId, sessionId)
        assertEquals(1, view.forensics.completionChallengeCount)
        assertEquals(1, view.forensics.budgetLowNoticeCount)
        assertEquals(1, view.forensics.noticeCountByKind["BUDGET_LOW"])
        assertEquals(1, view.forensics.noticeCountByKind["RETRY"])
        assertEquals(1, view.forensics.noticeCountByKind["COMPACTION"])

        val root = Json.parseToJsonElement(MetricsExportV1.exportSessionJson(store, treeId, sessionId)).jsonObject
        assertEquals(1, root["completionChallenges"]!!.jsonPrimitive.int)
        assertEquals(1, root["budgetLowNotices"]!!.jsonPrimitive.int)
        assertEquals(3, root["loopNotices"]!!.jsonPrimitive.int)
        val byKind = assertNotNull(root["noticeCountByKind"]).jsonObject
        assertEquals(1, byKind["BUDGET_LOW"]!!.jsonPrimitive.int)
        assertEquals(1, byKind["RETRY"]!!.jsonPrimitive.int)
        assertEquals(1, byKind["COMPACTION"]!!.jsonPrimitive.int)
        assertEquals(2, root["tools"]!!.jsonObject["schemaErrors"]!!.jsonPrimitive.int)
        assertEquals(1, root["tools"]!!.jsonObject["aliasRemapped"]!!.jsonPrimitive.int)
        lease.release()
    }
}
