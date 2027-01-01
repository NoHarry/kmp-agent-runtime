package cc.noharry.agent.spi

/** Provider-qualified tool identity avoiding ambiguity across providers exposing identical short names. */
@ExperimentalAgentRuntimeApi
data class ToolId(
    val providerId: String,
    val toolName: String,
) {
    init {
        require(providerId.isNotBlank()) { "ToolId providerId must not be blank." }
        require(toolName.isNotBlank()) { "ToolId toolName must not be blank." }
    }

    val normalizedProviderId: String get() = providerId.trim().lowercase()
    val normalizedToolName: String get() = toolName.trim().lowercase()
    val qualifiedName: String get() = "${providerId}__$toolName"
}

/** Structured tool selector preserving exact provider-qualified vs short-name matching semantics. */
@ExperimentalAgentRuntimeApi
sealed interface ToolSelector {
    fun matches(toolId: ToolId): Boolean
    fun matchesName(toolName: String): Boolean

    data class Exact(val id: ToolId) : ToolSelector {
        override fun matches(toolId: ToolId): Boolean =
            id.normalizedProviderId == toolId.normalizedProviderId &&
                id.normalizedToolName == toolId.normalizedToolName

        override fun matchesName(toolName: String): Boolean =
            toolName.trim().equals(id.qualifiedName, ignoreCase = true)
    }

    data class ByName(val name: String) : ToolSelector {
        val normalized: String = name.trim().lowercase()
        init { require(normalized.isNotEmpty()) { "ToolSelector.ByName must not be blank." } }

        override fun matches(toolId: ToolId): Boolean = toolId.normalizedToolName == normalized

        override fun matchesName(toolName: String): Boolean {
            val trimmed = toolName.trim().lowercase()
            return trimmed == normalized || trimmed.substringAfter("__", trimmed) == normalized
        }
    }

    companion object {
        fun parse(raw: String): ToolSelector {
            val trimmed = raw.trim()
            val sep = trimmed.indexOf("__")
            return if (sep > 0 && sep + 2 < trimmed.length) {
                Exact(ToolId(trimmed.substring(0, sep), trimmed.substring(sep + 2)))
            } else {
                ByName(trimmed)
            }
        }
    }
}

/**
 * Closed, monotonic boolean tool-access algebra enforced by Ring-1 and Ring-2 permission intersectors.
 *
 * Satisfies exact homomorphism for every [ToolId]:
 * - `a.intersect(b).allows(id) == (a.allows(id) && b.allows(id))`
 * - `a.minus(denied).allows(id) == (a.allows(id) && denied.none { it.matches(id) })`
 * - Disjoint intersections deterministically yield [None] and never degrade into [All].
 */
@ExperimentalAgentRuntimeApi
sealed interface ToolAccess {
    /** Unrestricted by allowlist or denylist. */
    data object All : ToolAccess

    /** Zero tools permitted regardless of approval policy or trust level. */
    data object None : ToolAccess

    /** All tools except those matched by [denied] (non-empty, defensively copied). */
    class AllExcept internal constructor(denied: Set<ToolSelector>) : ToolAccess {
        val denied: Set<ToolSelector> = denied.toSet()
        init { require(this.denied.isNotEmpty()) { "AllExcept requires non-empty denied selectors." } }
        override fun equals(other: Any?): Boolean = other is AllExcept && denied == other.denied
        override fun hashCode(): Int = denied.hashCode()
        override fun toString(): String = "AllExcept(denied=$denied)"
    }

    /** Only tools matched by [selectors] and not matched by [denied] (both defensively copied). */
    class Only internal constructor(
        selectors: Set<ToolSelector>,
        denied: Set<ToolSelector> = emptySet(),
    ) : ToolAccess {
        val selectors: Set<ToolSelector> = selectors.toSet()
        val denied: Set<ToolSelector> = denied.toSet()
        init { require(this.selectors.isNotEmpty()) { "ToolAccess.Only requires non-empty selectors; use ToolAccess.None." } }
        override fun equals(other: Any?): Boolean = other is Only && selectors == other.selectors && denied == other.denied
        override fun hashCode(): Int = selectors.hashCode() * 31 + denied.hashCode()
        override fun toString(): String = "Only(selectors=$selectors, denied=$denied)"
    }

    fun allows(toolId: ToolId): Boolean = when (this) {
        All -> true
        None -> false
        is AllExcept -> denied.none { it.matches(toolId) }
        is Only -> selectors.any { it.matches(toolId) } && denied.none { it.matches(toolId) }
    }

    fun allows(toolName: String): Boolean = when (this) {
        All -> true
        None -> false
        is AllExcept -> denied.none { it.matchesName(toolName) }
        is Only -> selectors.any { it.matchesName(toolName) } && denied.none { it.matchesName(toolName) }
    }

    fun intersect(other: ToolAccess): ToolAccess = when (this) {
        All -> other
        None -> None
        is AllExcept -> when (other) {
            All -> this
            None -> None
            is AllExcept -> AllExcept(normalizeDenied(denied + other.denied))
            is Only -> buildOnly(other.selectors, denied + other.denied)
        }
        is Only -> when (other) {
            All -> this
            None -> None
            is AllExcept -> buildOnly(selectors, denied + other.denied)
            is Only -> buildOnly(intersectSelectors(selectors, other.selectors), denied + other.denied)
        }
    }

    fun minusSelectors(deniedSelectors: Set<ToolSelector>): ToolAccess {
        if (deniedSelectors.isEmpty()) return this
        return when (this) {
            None -> None
            All -> AllExcept(normalizeDenied(deniedSelectors))
            is AllExcept -> AllExcept(normalizeDenied(denied + deniedSelectors))
            is Only -> buildOnly(selectors, denied + deniedSelectors)
        }
    }

    fun minus(deniedNames: Set<String>): ToolAccess =
        minusSelectors(deniedNames.mapNotNull { it.trim().takeIf(String::isNotEmpty)?.let(ToolSelector::parse) }.toSet())

    companion object {
        fun ofSelectors(selectors: Set<ToolSelector>): ToolAccess = buildOnly(selectors, emptySet())

        fun of(tools: Set<String>): ToolAccess =
            ofSelectors(tools.mapNotNull { it.trim().takeIf(String::isNotEmpty)?.let(ToolSelector::parse) }.toSet())

        fun fromNullableAllowlist(allowedTools: Set<String>?): ToolAccess =
            if (allowedTools == null) All else of(allowedTools)

        private fun normalizeDenied(raw: Set<ToolSelector>): Set<ToolSelector> {
            val byNames = raw.filterIsInstance<ToolSelector.ByName>().mapTo(hashSetOf()) { it.normalized }
            return raw.filterTo(linkedSetOf()) { sel ->
                when (sel) {
                    is ToolSelector.ByName -> true
                    is ToolSelector.Exact -> sel.id.normalizedToolName !in byNames
                }
            }
        }

        private fun intersectSelectors(left: Set<ToolSelector>, right: Set<ToolSelector>): Set<ToolSelector> {
            val out = linkedSetOf<ToolSelector>()
            for (l in left) {
                for (r in right) {
                    intersectPair(l, r)?.let(out::add)
                }
            }
            return out
        }

        private fun intersectPair(a: ToolSelector, b: ToolSelector): ToolSelector? = when {
            a is ToolSelector.Exact && b is ToolSelector.Exact -> if (a.matches(b.id)) a else null
            a is ToolSelector.ByName && b is ToolSelector.ByName -> if (a.normalized == b.normalized) a else null
            a is ToolSelector.Exact && b is ToolSelector.ByName -> if (b.matches(a.id)) a else null
            a is ToolSelector.ByName && b is ToolSelector.Exact -> if (a.matches(b.id)) b else null
            else -> null
        }

        private fun buildOnly(rawSelectors: Set<ToolSelector>, rawDenied: Set<ToolSelector>): ToolAccess {
            val deniedNorm = normalizeDenied(rawDenied)
            val deniedNames = deniedNorm.filterIsInstance<ToolSelector.ByName>().mapTo(hashSetOf()) { it.normalized }
            val surviving = rawSelectors.filterTo(linkedSetOf()) { sel ->
                when (sel) {
                    is ToolSelector.Exact -> deniedNorm.none { it.matches(sel.id) }
                    is ToolSelector.ByName -> sel.normalized !in deniedNames
                }
            }
            if (surviving.isEmpty()) return None
            val relevantDenied = deniedNorm.filterTo(linkedSetOf()) { d ->
                when (d) {
                    is ToolSelector.ByName -> surviving.any { it is ToolSelector.Exact && d.matches(it.id) || it is ToolSelector.ByName && it.normalized == d.normalized }
                    is ToolSelector.Exact -> surviving.any { it.matches(d.id) }
                }
            }
            return Only(surviving, relevantDenied)
        }
    }
}
