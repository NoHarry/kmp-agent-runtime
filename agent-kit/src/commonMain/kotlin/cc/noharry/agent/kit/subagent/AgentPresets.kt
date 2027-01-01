package cc.noharry.agent.kit.subagent

import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.spi.ToolAccess
import cc.noharry.agent.spi.ToolId
import kotlinx.serialization.Serializable

/** Strictly 3 built-in collaboration presets governing capabilities, isolation, and delegation. */
@ExperimentalAgentRuntimeApi
@Serializable
enum class AgentPreset {
    /** Read/search only, inherits workspace, cannot spawn child agents. */
    EXPLORER,

    /** Read/write/patch/shell, isolated workspace when writing in parallel, may spawn up to depth 2. */
    WORKER,

    /** Read + approved verification commands, isolated workspace when needed, cannot spawn child agents. */
    VERIFIER,
}

/** Workspace isolation requirement for a preset or profile (ordered from weakest to strongest). */
@ExperimentalAgentRuntimeApi
@Serializable
enum class WorkspaceIsolationMode(val strictness: Int) {
    INHERIT(0),
    ISOLATED_WHEN_NEEDED(1),
    ISOLATED_WHEN_PARALLEL(2),
    ISOLATED(3),
}

/** Effective, monotonically intersected policy for one subagent or swarm member. */
@ExperimentalAgentRuntimeApi
@Serializable
data class AgentProfilePolicy(
    val name: String,
    val basePreset: AgentPreset,
    val model: String? = null,
    val workspace: WorkspaceIsolationMode,
    val canSpawn: Boolean,
    val maxSpawnDepth: Int,
    val allowWrite: Boolean,
    val allowShell: Boolean,
    val allowedTools: Set<String> = emptySet(),
    val deniedTools: Set<String> = emptySet(),
    val instructions: String = "",
    val restrictToAllowedTools: Boolean = false,
) {
    init {
        require(name.isNotBlank()) { "Profile name must not be blank." }
        require(maxSpawnDepth in 0..MAX_SPAWN_DEPTH_HARD_CAP) {
            "maxSpawnDepth must be in 0..$MAX_SPAWN_DEPTH_HARD_CAP."
        }
        require(!canSpawn || maxSpawnDepth >= 1) { "canSpawn=true requires maxSpawnDepth >= 1." }
    }

    /** Returns true when either [allowedTools] or [deniedTools] contains a `*` wildcard pattern. */
    fun hasWildcardRules(): Boolean =
        allowedTools.any { '*' in it } || deniedTools.any { '*' in it }

    /**
     * Projects exact (non-wildcard) allow/deny rules into Ring-1's closed monotonic [ToolAccess] algebra.
     * Wildcard allowlists/denylists are enforced by [matchesTool] against separate `(providerId, descriptor)` identities.
     */
    fun toToolAccess(): ToolAccess {
        val base = when {
            !restrictToAllowedTools && allowedTools.isEmpty() -> ToolAccess.All
            allowedTools.isEmpty() -> ToolAccess.None
            allowedTools.any { '*' in it } -> ToolAccess.All
            else -> ToolAccess.of(allowedTools)
        }
        val exactDenied = deniedTools.filterTo(LinkedHashSet()) { '*' !in it }
        return base.minus(exactDenied)
    }

    /** Evaluates whether [toolName] is permitted by this policy's allow/deny rules (including wildcards). */
    fun isToolAllowed(toolName: String): Boolean {
        val norm = normalizeToolName(toolName)
        if (norm.isEmpty()) return false
        val sep = norm.indexOf("__")
        return if (sep > 0 && sep + 2 < norm.length) {
            matchesTool(norm.substring(0, sep), norm.substring(sep + 2))
        } else {
            matchesTool(null, norm)
        }
    }

    /** Evaluates whether exact provider-qualified [toolId] is permitted by this policy (including wildcards). */
    fun isToolAllowed(toolId: ToolId): Boolean = matchesTool(toolId.providerId, toolId.toolName)

    /** Evaluates exact separate `(providerId, descriptor)` matching against [allowedTools] and [deniedTools]. */
    fun matchesTool(providerId: String?, descriptor: String): Boolean {
        val desc = normalizeToolName(descriptor)
        if (desc.isEmpty()) return false
        val pid = providerId?.let(::normalizeToolName)?.takeIf(String::isNotEmpty)
        if (deniedTools.any { matchesPattern(normalizeToolName(it), pid, desc) }) return false
        if (!restrictToAllowedTools && allowedTools.isEmpty()) return true
        if (allowedTools.isEmpty()) return false
        return allowedTools.any { matchesPattern(normalizeToolName(it), pid, desc) }
    }

    /** Monotonically intersects this profile with a host ceiling (never widens capabilities). */
    fun intersectWith(ceiling: AgentHostProfileCeiling): AgentProfilePolicy {
        val nextAllowWrite = allowWrite && ceiling.allowWrite
        val nextAllowShell = allowShell && ceiling.allowShell
        val nextMaxDepth = minOf(maxSpawnDepth, ceiling.maxSpawnDepth.coerceIn(0, MAX_SPAWN_DEPTH_HARD_CAP))
        val nextCanSpawn = canSpawn && ceiling.allowSpawn && nextMaxDepth >= 1
        val nextWorkspace = if (ceiling.minWorkspaceIsolation.strictness > workspace.strictness) {
            ceiling.minWorkspaceIsolation
        } else {
            workspace
        }
        val extraDenied = buildSet {
            addAll(deniedTools)
            addAll(ceiling.deniedTools.map(::normalizeToolName))
            if (!nextAllowWrite) addAll(AgentPresets.WRITE_TOOLS)
            if (!nextAllowShell) addAll(AgentPresets.SHELL_TOOLS)
            if (!nextCanSpawn) addAll(AgentPresets.SPAWN_TOOLS)
        }
        val selfRestricted = restrictToAllowedTools || allowedTools.isNotEmpty()
        val ceilingRestricted = ceiling.restrictToAllowedTools || ceiling.allowedTools.isNotEmpty()
        val ceilingAllow = ceiling.allowedTools.mapTo(linkedSetOf(), ::normalizeToolName)
        val nextRestricted = selfRestricted || ceilingRestricted
        val nextAllowed = when {
            !nextRestricted -> emptySet()
            !selfRestricted -> subtractDeniedTools(ceilingAllow, extraDenied)
            !ceilingRestricted -> subtractDeniedTools(allowedTools, extraDenied)
            else -> subtractDeniedTools(intersectToolSets(allowedTools, ceilingAllow), extraDenied)
        }
        return copy(
            workspace = nextWorkspace,
            canSpawn = nextCanSpawn,
            maxSpawnDepth = if (nextCanSpawn) nextMaxDepth else 0,
            allowWrite = nextAllowWrite,
            allowShell = nextAllowShell,
            allowedTools = nextAllowed,
            deniedTools = extraDenied,
            restrictToAllowedTools = nextRestricted,
        )
    }

    companion object {
        const val MAX_SPAWN_DEPTH_HARD_CAP: Int = 2

        internal fun normalizeToolName(raw: String): String = raw.trim().lowercase()

        internal fun matchesPattern(pattern: String, providerId: String?, descriptor: String): Boolean {
            if (pattern.isEmpty()) return false
            val sep = pattern.indexOf("__")
            if (sep > 0) {
                val patProv = pattern.substring(0, sep)
                val patDesc = pattern.substring(sep + 2)
                return providerId != null && matchesWildcard(providerId, patProv) && matchesWildcard(descriptor, patDesc)
            }
            return matchesWildcard(descriptor, pattern)
        }

        private fun matchesWildcard(candidate: String, pattern: String): Boolean =
            pattern == "*" || pattern == candidate || (pattern.endsWith("*") && candidate.startsWith(pattern.dropLast(1)))

        internal fun isPatternSubsumedBy(candidate: String, parentPatterns: Set<String>): Boolean {
            val (cProv, cDesc) = splitPattern(normalizeToolName(candidate))
            return parentPatterns.any { raw ->
                val (pProv, pDesc) = splitPattern(normalizeToolName(raw))
                val provOk = pProv == null || (cProv != null && wildcardSubsumes(pProv, cProv))
                provOk && wildcardSubsumes(pDesc, cDesc)
            }
        }

        internal fun intersectToolSets(a: Set<String>, b: Set<String>): Set<String> = buildSet {
            for (ra in a) {
                val pa = normalizeToolName(ra); if (pa.isEmpty()) continue
                for (rb in b) {
                    val pb = normalizeToolName(rb); if (pb.isEmpty()) continue
                    intersectPatternPair(pa, pb)?.let(::add)
                }
            }
        }

        internal fun subtractDeniedTools(allowed: Set<String>, denied: Set<String>): Set<String> =
            allowed.filterNotTo(linkedSetOf()) { isPatternSubsumedBy(it, denied) }

        private fun splitPattern(pattern: String): Pair<String?, String> {
            val sep = pattern.indexOf("__")
            return if (sep > 0 && sep + 2 < pattern.length) pattern.substring(0, sep) to pattern.substring(sep + 2) else null to pattern
        }

        private fun wildcardSubsumes(broad: String, narrow: String): Boolean = when {
            broad == "*" || broad == narrow -> true
            !broad.endsWith("*") -> false
            else -> narrow.removeSuffix("*").startsWith(broad.dropLast(1))
        }

        private fun intersectPatternPair(a: String, b: String): String? {
            val (provA, descA) = splitPattern(a); val (provB, descB) = splitPattern(b)
            val prov = when {
                provA == null -> provB; provB == null -> provA
                else -> intersectWildcard(provA, provB) ?: return null
            }
            val desc = intersectWildcard(descA, descB) ?: return null
            return if (prov != null) "${prov}__$desc" else desc
        }

        private fun intersectWildcard(a: String, b: String): String? = when {
            wildcardSubsumes(b, a) -> a
            wildcardSubsumes(a, b) -> b
            else -> null
        }
    }
}

/** Host-enforced capability ceiling intersected last in `Built-in -> user -> project -> host`. */
@ExperimentalAgentRuntimeApi
data class AgentHostProfileCeiling(
    val allowWrite: Boolean = true,
    val allowShell: Boolean = true,
    val allowSpawn: Boolean = true,
    val maxSpawnDepth: Int = AgentProfilePolicy.MAX_SPAWN_DEPTH_HARD_CAP,
    val minWorkspaceIsolation: WorkspaceIsolationMode = WorkspaceIsolationMode.INHERIT,
    val allowedTools: Set<String> = emptySet(),
    val deniedTools: Set<String> = emptySet(),
    val restrictToAllowedTools: Boolean = false,
)

/** Canonical definitions for the 3 built-in [AgentPreset]s. */
@ExperimentalAgentRuntimeApi
object AgentPresets {
    internal val WRITE_TOOLS: Set<String> = setOf(
        "write_file", "edit_file", "apply_patch", "patch_file", "create_file", "delete_file", "replace_in_file",
    )
    internal val SHELL_TOOLS: Set<String> = setOf(
        "exec_command", "run_command", "shell", "bash", "write_stdin", "send_stdin", "kill_process", "poll_process",
    )
    internal val SPAWN_TOOLS: Set<String> = setOf("spawn_subagent", "swarm_add")
    internal val EXPLORER_ALLOWED_TOOLS: Set<String> = setOf(
        "list_dir", "glob", "read_file", "grep", "web_search", "web_fetch",
        "read_board", "post_message", "wait_for_updates", "report_and_park",
        "await_results", "swarm_status", "list_subagents",
    )

    fun parsePreset(raw: String?): AgentPreset? = when (raw?.trim()?.lowercase()) {
        null, "" -> null
        "explorer", "reader", "search" -> AgentPreset.EXPLORER
        "worker", "builder", "coder", "author" -> AgentPreset.WORKER
        "verifier", "reviewer", "tester" -> AgentPreset.VERIFIER
        else -> null
    }

    fun forPreset(preset: AgentPreset): AgentProfilePolicy = when (preset) {
        AgentPreset.EXPLORER -> AgentProfilePolicy(
            name = "explorer",
            basePreset = AgentPreset.EXPLORER,
            workspace = WorkspaceIsolationMode.INHERIT,
            canSpawn = false,
            maxSpawnDepth = 0,
            allowWrite = false,
            allowShell = false,
            allowedTools = EXPLORER_ALLOWED_TOOLS,
            deniedTools = WRITE_TOOLS + SHELL_TOOLS + SPAWN_TOOLS,
            instructions = "Explore and inspect files read-only; never mutate workspace files or run shell commands.",
            restrictToAllowedTools = true,
        )
        AgentPreset.WORKER -> AgentProfilePolicy(
            name = "worker",
            basePreset = AgentPreset.WORKER,
            workspace = WorkspaceIsolationMode.ISOLATED_WHEN_PARALLEL,
            canSpawn = true,
            maxSpawnDepth = AgentProfilePolicy.MAX_SPAWN_DEPTH_HARD_CAP,
            allowWrite = true,
            allowShell = true,
            allowedTools = emptySet(),
            deniedTools = emptySet(),
            instructions = "Implement assigned changes cleanly, verify results, and respect workspace and delegation bounds.",
        )
        AgentPreset.VERIFIER -> AgentProfilePolicy(
            name = "verifier",
            basePreset = AgentPreset.VERIFIER,
            workspace = WorkspaceIsolationMode.ISOLATED_WHEN_NEEDED,
            canSpawn = false,
            maxSpawnDepth = 0,
            allowWrite = false,
            allowShell = true,
            allowedTools = emptySet(),
            deniedTools = WRITE_TOOLS + SPAWN_TOOLS,
            instructions = "Independently verify changes using read tools and approved verification commands without editing source files.",
        )
    }
}
