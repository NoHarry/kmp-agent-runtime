import org.junit.Assert.assertTrue
import org.junit.Test

class ArchitectureBoundaryRulesTest {
    @Test
    fun blocksMultiAgentAndExecutionOrchestrationSymbolsInRing1MainSources() {
        for (symbol in listOf("SwarmCoordinator", "ChildExecutionService", "SubagentToolProvider", "BoardMemberRecord")) {
            val code = "package cc.noharry.agent.runtime\nclass Bad { val x = $symbol() }"
            val problems = ArchitectureBoundaryRules.problems(
                "agent-runtime/src/commonMain/kotlin/cc/noharry/agent/runtime/Bad.kt",
                code,
                SourceSanitizer.sanitize(code, isKotlin = true),
            )
            assertTrue("Expected Ring-1 violation for $symbol: $problems", problems.any { symbol in it })
        }
    }

    @Test
    fun blocksMultiAgentPackageRefsInAppServerCoreRegardlessOfDirectoryOrJavaSourceSet() {
        val misplacedCode = """
            package cc.noharry.agent.appserver.core
            import cc.noharry.agent.kit.swarm.SwarmCoordinator
            class Bad
        """.trimIndent()
        val misplacedProblems = ArchitectureBoundaryRules.problems(
            "agent-kit/src/main/kotlin/cc/noharry/agent/other/Misplaced.kt",
            misplacedCode,
            SourceSanitizer.sanitize(misplacedCode, isKotlin = true),
        )
        assertTrue("Expected package-based AppServer core violation: $misplacedProblems", misplacedProblems.any { "AppServer core/rpc/plugin" in it })

        val subPkgCode = """
            package cc.noharry.agent.appserver.core.internal
            import cc.noharry.agent.appserver.multiagent.MultiAgentPlugin
            class BadSubPkg
        """.trimIndent()
        val subPkgProblems = ArchitectureBoundaryRules.problems(
            "agent-kit/src/main/kotlin/cc/noharry/agent/other/SubPkg.kt",
            subPkgCode,
            SourceSanitizer.sanitize(subPkgCode, isKotlin = true),
        )
        assertTrue("Expected descendant core package violation: $subPkgProblems", subPkgProblems.any { "AppServer core/rpc/plugin" in it })

        val javaCode = """
            package cc.noharry.agent.appserver.core;
            import cc.noharry.agent.kit.execution.ChildExecutionService;
            class BadJava {}
        """.trimIndent()
        val javaProblems = ArchitectureBoundaryRules.problems(
            "agent-kit/src/jvmMain/java/cc/noharry/agent/appserver/core/BadJava.java",
            javaCode,
            SourceSanitizer.sanitize(javaCode, isKotlin = false),
        )
        assertTrue("Expected Java AppServer core violation: $javaProblems", javaProblems.any { "AppServer core/rpc/plugin" in it })
    }

    @Test
    fun multilineConcatenationPreservesOpeningAndSubsequentDiagnosticLines() {
        val path = "agent-kit/src/commonMain/kotlin/cc/noharry/agent/kit/Bad.kt"
        val code = """
            package cc.noharry.agent.kit
            val first = "v2" +
                ".turn.finished"
            val host = "v2." +
                "host.delivery"
            val second = "v" + /* split */
                "2" +
                ".turn.started"
            val last = "v2.turn.finished"
        """.trimIndent()
        val errors = ArchitectureBoundaryRules.problems(path, code, SourceSanitizer.sanitize(code, isKotlin = true))
        org.junit.Assert.assertEquals(listOf(2, 6, 9), errors.map { it.substringAfter("$path:").substringBefore(':').toInt() })
    }

    @Test
    fun blocksRawKernelV2PrefixAndConcatenationWhileAllowingCommentsAndHostEvents() {
        val prefixCode = """
            package cc.noharry.agent.kit.trajectory
            fun bad(t: String) = t.startsWith("v2.") || t == ("v2." + "turn.finished") || t == ("v2" + ".turn.finished")
        """.trimIndent()
        val prefixProblems = ArchitectureBoundaryRules.problems(
            "agent-kit/src/commonMain/kotlin/cc/noharry/agent/kit/trajectory/Bad.kt",
            prefixCode,
            SourceSanitizer.sanitize(prefixCode, isKotlin = true),
        )
        assertTrue("Expected bare v2. prefix & split concat violations: $prefixProblems", prefixProblems.size >= 3)

        val okCode = """
            package cc.noharry.agent.appserver.delivery
            // Historical note: replaces raw "v2.turn.finished" checks.
            /* Block comment mentioning "v2.subagent.settled" */
            const val EV = "v2.host.delivery_accepted"
        """.trimIndent()
        val okProblems = ArchitectureBoundaryRules.problems(
            "agent-kit/src/commonMain/kotlin/cc/noharry/agent/appserver/delivery/Ok.kt",
            okCode,
            SourceSanitizer.sanitize(okCode, isKotlin = true),
        )
        assertTrue("Comments and host-owned v2.host.* events must be allowed: $okProblems", okProblems.isEmpty())
    }
}
