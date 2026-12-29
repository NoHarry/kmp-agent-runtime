package cc.noharry.agent.kit.coding

/**
 * Pure-KMP, language-agnostic helpers for distinguishing ephemeral build/test cache artifacts from
 * real source mutations and preventing narrowed, unrelated, or dry-run commands from clearing prior failures.
 */
internal object VerificationScopeMatcher {
    private val EPHEMERAL_DIR_SEGMENTS = setOf(
        ".pytest_cache", ".mypy_cache", ".ruff_cache", ".hypothesis", "__pycache__",
        ".cache", ".tox", ".nox", "htmlcov", ".nyc_output", ".gradle", ".kotlin",
        ".turbo", ".parcel-cache", ".vite", ".eslintcache", ".tsbuildinfo",
    )

    private val EPHEMERAL_FILE_NAMES = setOf(".coverage", ".ds_store", "coverage.xml")
    private val EPHEMERAL_SUFFIXES = listOf(".pyc", ".pyo", ".class")
    private val DRY_RUN_FLAGS = setOf("--collect-only", "--co", "--no-run", "--list", "--dry-run")

    private val EXCLUSION_FLAG_TOKENS = setOf(
        "--exclude", "--skip", "--ignore", "--deselect", "--grep-invert", "--testpathignorepatterns", "--exclude-task",
    )
    private val EXCLUSION_INLINE_PREFIXES = listOf(
        "--exclude=", "--skip=", "--ignore=", "--deselect=", "--grep-invert=", "--testpathignorepatterns=",
    )
    private val FILTER_VALUE_FLAGS = setOf("-k", "-m", "--grep", "-t", "--filter", "--tests", "--test-name-pattern")
    private val SELECTOR_CANONICAL_KEYS = mapOf(
        "-k" to "expr", "-m" to "mark", "--grep" to "grep", "-t" to "name", "--filter" to "filter",
        "--tests" to "tests", "--test-name-pattern" to "name", "-p" to "pkg", "--package" to "pkg",
        "--bin" to "bin", "--test" to "test_target", "--example" to "example",
    )
    private val OTHER_VALUE_FLAGS = setOf("-c", "--config", "-o", "--rootdir", "--confcutdir", "-n", "--maxfail")
    private val WRAPPER_BINARIES = setOf("env", "sudo", "nohup", "time", "command", "uv", "poetry", "npx", "pnpm", "yarn", "bun", "npm")
    private val SUBCOMMAND_VERBS = setOf("test", "check", "verify", "clippy", "build", "lint", "fmt")
    private val PERSISTENT_RUNNER_FAMILIES = setOf(
        "pytest", "pytest-3", "unittest", "nosetests", "tox", "nox", "mypy", "pyright", "ruff", "flake8", "pylint",
        "gradle", "gradlew", "gradlew.bat", "mvn", "mvnw", "ant", "sbt", "mill", "javac", "kotlinc",
        "cargo", "rustc", "clippy", "go", "golangci-lint",
        "jest", "vitest", "mocha", "ava", "tap", "tsc", "eslint", "biome",
        "make", "gmake", "cmake", "ctest", "ninja", "meson", "bazel", "buck", "buck2", "scons",
        "gcc", "g++", "clang", "clang++", "zig", "swift", "dotnet", "rspec", "rake", "phpunit", "mix", "dune", "prove",
    )

    /** True for repeatable build/test/lint runners whose failures should stay pinned until covered by a matching pass. */
    fun isPersistentVerificationRunner(command: String): Boolean {
        val info = parseCommandScope(command)
        return info.family in PERSISTENT_RUNNER_FAMILIES || info.subcommand in SUBCOMMAND_VERBS
    }

    fun isEphemeralOrScratchPath(rawPath: String): Boolean {
        val normalized = rawPath.trim().replace('\\', '/').trimStart('/')
        if (normalized.isEmpty()) return true
        val lower = normalized.lowercase().removePrefix("./")
        if (lower == "scratch" || lower.startsWith("scratch/") || lower.startsWith(".bothy/scratch/")) return true
        val segments = lower.split('/').filter { it.isNotEmpty() }
        if (segments.any { it in EPHEMERAL_DIR_SEGMENTS }) return true
        if (lower.startsWith("node_modules/.cache/") || "/node_modules/.cache/" in lower) return true
        if (lower.startsWith(".next/cache/") || "/.next/cache/" in lower) return true
        if (lower.startsWith("target/debug/incremental/") || "/target/debug/incremental/" in lower) return true
        val fileName = segments.lastOrNull().orEmpty()
        if (fileName in EPHEMERAL_FILE_NAMES || fileName.startsWith(".coverage.")) return true
        return EPHEMERAL_SUFFIXES.any { fileName.endsWith(it) }
    }

    fun hasNonEphemeralPath(paths: List<String>): Boolean =
        paths.any { it.isNotBlank() && !isEphemeralOrScratchPath(it) }

    fun normalizeCommandKey(command: String): String =
        command.trim().replace(Regex("""\s+"""), " ")

    fun isDryRunOrCollectOnly(command: String): Boolean =
        tokenizeSimple(command).any { it.lowercase() in DRY_RUN_FLAGS }

    fun hasExclusionFilter(command: String): Boolean {
        val tokens = tokenizeSimple(command)
        var i = 0
        while (i < tokens.size) {
            val raw = tokens[i]
            val lower = raw.lowercase()
            if (lower in EXCLUSION_FLAG_TOKENS) return true
            if (EXCLUSION_INLINE_PREFIXES.any { lower.startsWith(it) }) return true
            if (lower == "-x" && i + 1 < tokens.size && tokens.any { "gradle" in it.lowercase() }) return true
            if (lower in FILTER_VALUE_FLAGS && i + 1 < tokens.size && containsNegationExpr(tokens[i + 1])) return true
            if (inlineSelectorMatch(raw)?.second?.let(::containsNegationExpr) == true) return true
            i += 1
        }
        return false
    }

    fun doesPassingCommandCoverFailure(passingCommand: String, failingCommand: String): Boolean {
        val passNorm = normalizeCommandKey(passingCommand)
        val failNorm = normalizeCommandKey(failingCommand)
        if (passNorm == failNorm) return !isDryRunOrCollectOnly(passingCommand)
        if (hasExclusionFilter(passingCommand) || isDryRunOrCollectOnly(passingCommand)) return false
        val passInfo = parseCommandScope(passingCommand)
        val failInfo = parseCommandScope(failingCommand)
        if (passInfo.family.isNotEmpty() && failInfo.family.isNotEmpty() && passInfo.family != failInfo.family) return false
        if (failInfo.subcommand.isNotEmpty() && passInfo.subcommand != failInfo.subcommand) return false
        if (!selectorsCover(passInfo.selectors, failInfo.selectors)) return false
        if (passInfo.targets.isEmpty()) return true
        if (failInfo.targets.isEmpty()) return false
        return failInfo.targets.all { failTarget -> passInfo.targets.any { passTarget -> targetCovers(passTarget, failTarget) } }
    }

    private data class CommandScope(
        val family: String,
        val subcommand: String,
        val targets: List<String>,
        val selectors: Map<String, Set<String>>,
    )

    private fun selectorsCover(pass: Map<String, Set<String>>, fail: Map<String, Set<String>>): Boolean {
        for ((key, passVals) in pass) {
            val failVals = fail[key] ?: return false
            if (!passVals.containsAll(failVals)) return false
        }
        return true
    }

    private fun parseCommandScope(command: String): CommandScope {
        val tokens = tokenizeSimple(command)
        val (family, startIdx) = extractFamily(tokens)
        val targets = mutableListOf<String>()
        val selectors = linkedMapOf<String, MutableSet<String>>()
        var subcommand = ""
        var i = startIdx
        while (i < tokens.size) {
            val raw = tokens[i]
            val lower = raw.lowercase()
            val inline = inlineSelectorMatch(raw)
            when {
                inline != null -> { selectors.getOrPut(inline.first) { linkedSetOf() } += inline.second; i += 1 }
                lower in SELECTOR_CANONICAL_KEYS && i + 1 < tokens.size -> {
                    selectors.getOrPut(SELECTOR_CANONICAL_KEYS.getValue(lower)) { linkedSetOf() } += tokens[i + 1].trim('"', '\'')
                    i += 2
                }
                lower in OTHER_VALUE_FLAGS -> i += 2
                raw.startsWith("-") -> i += 1
                subcommand.isEmpty() && targets.isEmpty() && lower in SUBCOMMAND_VERBS -> { subcommand = lower; i += 1 }
                else -> { targets += raw.trim('"', '\'').replace('\\', '/').trimEnd('/'); i += 1 }
            }
        }
        return CommandScope(family = family, subcommand = subcommand, targets = targets, selectors = selectors)
    }

    private fun extractFamily(tokens: List<String>): Pair<String, Int> {
        var i = 0
        while (i < tokens.size) {
            val base = tokens[i].trim('"', '\'').substringAfterLast('/').lowercase()
            if (base.contains('=')) { i += 1; continue }
            if (base in WRAPPER_BINARIES) {
                i += 1
                if (i < tokens.size && tokens[i].lowercase() in setOf("run", "exec")) i += 1
                continue
            }
            if ((base == "python" || base == "python3" || base.startsWith("python3.")) && i + 2 < tokens.size && tokens[i + 1] == "-m") {
                return tokens[i + 2].trim('"', '\'').lowercase() to (i + 3)
            }
            return base to (i + 1)
        }
        return "" to tokens.size
    }

    private fun inlineSelectorMatch(token: String): Pair<String, String>? {
        val eq = token.indexOf('=')
        if (eq <= 0) return null
        val key = SELECTOR_CANONICAL_KEYS[token.substring(0, eq).lowercase()] ?: return null
        return key to token.substring(eq + 1).trim('"', '\'')
    }

    private fun targetCovers(passTarget: String, failTarget: String): Boolean {
        val p = passTarget.removePrefix("./")
        val f = failTarget.removePrefix("./")
        if (p == "." || p == f) return true
        val fFile = f.substringBefore("::")
        return p == fFile || fFile.startsWith("$p/")
    }

    private fun containsNegationExpr(expr: String): Boolean {
        val cleaned = expr.trim('"', '\'').lowercase()
        return cleaned.startsWith("not ") || " not " in cleaned || cleaned.startsWith("!") || "!" in cleaned
    }

    private fun tokenizeSimple(command: String): List<String> {
        val out = mutableListOf<String>()
        val cur = StringBuilder()
        var quote: Char? = null
        var i = 0
        while (i < command.length) {
            val ch = command[i]
            when {
                quote != null -> {
                    if (ch == '\\' && quote == '"' && i + 1 < command.length) { cur.append(command[i + 1]); i += 2; continue }
                    if (ch == quote) quote = null else cur.append(ch)
                }
                ch == '\'' || ch == '"' -> quote = ch
                ch.isWhitespace() -> if (cur.isNotEmpty()) { out += cur.toString(); cur.setLength(0) }
                else -> cur.append(ch)
            }
            i += 1
        }
        if (cur.isNotEmpty()) out += cur.toString()
        return out
    }
}
