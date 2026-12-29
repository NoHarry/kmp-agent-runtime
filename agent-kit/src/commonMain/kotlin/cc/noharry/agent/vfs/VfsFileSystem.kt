package cc.noharry.agent.vfs

/** Resolves manifest source URIs to host-provided VFS sources. */
fun interface VfsSourceResolver {
    fun resolve(source: String): VfsSource?
}

/** Semantic-free virtual filesystem backed by a workspace manifest. */
expect class VfsFileSystem(
    manifest: VfsWorkspaceManifest,
    sourceResolver: VfsSourceResolver,
) {
    suspend fun list(path: String): VfsListResult

    suspend fun read(path: String, offset: Long, maxBytes: Int): VfsReadResult

    suspend fun stat(path: String): VfsStatResult

    suspend fun write(
        path: String,
        content: String,
        mode: VfsWriteMode,
        expectedRevision: String? = null,
    ): VfsWriteResult

    suspend fun search(
        path: String,
        pattern: String,
        maxMatches: Int,
        maxScanBytes: Long,
    ): VfsSearchResult

    suspend fun search(
        path: String,
        pattern: String,
        options: VfsSearchOptions,
        maxMatches: Int,
        maxScanBytes: Long,
    ): VfsSearchResult

    suspend fun deleteTree(path: String): Boolean

    fun mounts(): List<VfsMount>

    fun withOverlay(mounts: List<VfsMount>, sources: Map<String, VfsSource>): VfsFileSystem

    companion object {
        fun fromJson(jsonText: String, sourceResolver: VfsSourceResolver): VfsFileSystem
    }
}

internal class VfsFileSystemEngine(
    private val manifest: VfsWorkspaceManifest,
    private val sourceResolver: VfsSourceResolver,
) {
    private val mountTable = VfsMountTable(manifest.mounts)

    suspend fun list(path: String): VfsListResult {
        val normalized = VfsPathResolver.normalize(path) ?: return VfsListResult.InvalidPath
        val entries = linkedMapOf<String, VfsEntry>()
        var foundDirectory = false
        for (resolved in mountTable.resolveAll(normalized.value)) {
            when (val result = resolved.source()?.list(resolved.relativePath)) {
                is VfsListResult.Entries -> {
                    foundDirectory = true
                    result.entries.forEach { if (it.name !in entries) entries[it.name] = it }
                }
                is VfsListResult.Error -> return result
                VfsListResult.InvalidPath -> return result
                VfsListResult.NotFound,
                null,
                -> Unit
            }
        }
        childMountEntries(normalized).forEach { if (it.name !in entries) entries[it.name] = it }
        return if (foundDirectory || entries.isNotEmpty()) {
            VfsListResult.Entries(entries.values.sortedBy { it.name })
        } else {
            VfsListResult.NotFound
        }
    }

    suspend fun read(path: String, offset: Long, maxBytes: Int): VfsReadResult {
        val normalized = VfsPathResolver.normalize(path) ?: return VfsReadResult.InvalidPath
        var unresolvedSource = false
        for (resolved in mountTable.resolveAll(normalized.value)) {
            val source = resolved.source()
            if (source == null) {
                unresolvedSource = true
                continue
            }
            when (val result = source.read(resolved.relativePath, offset, maxBytes)) {
                VfsReadResult.NotFound -> Unit
                else -> return result
            }
        }
        return if (unresolvedSource) VfsReadResult.ReadDenied else VfsReadResult.NotFound
    }

    suspend fun stat(path: String): VfsStatResult {
        val normalized = VfsPathResolver.normalize(path) ?: return VfsStatResult.InvalidPath
        var unresolvedSource = false
        for (resolved in mountTable.resolveAll(normalized.value)) {
            val source = resolved.source()
            if (source == null) {
                unresolvedSource = true
                continue
            }
            when (val result = source.stat(resolved.relativePath)) {
                VfsStatResult.NotFound -> Unit
                else -> return result
            }
        }
        return if (unresolvedSource) VfsStatResult.ReadDenied else VfsStatResult.NotFound
    }

    suspend fun write(
        path: String,
        content: String,
        mode: VfsWriteMode,
        expectedRevision: String? = null,
    ): VfsWriteResult {
        val normalized = VfsPathResolver.normalize(path) ?: return VfsWriteResult.InvalidPath
        for (resolved in writableResolutions(normalized) ?: return VfsWriteResult.WriteDenied) {
            val source = resolved.source() ?: continue
            when (val result = source.write(resolved.relativePath, content, mode, expectedRevision)) {
                VfsWriteResult.NotFound -> Unit
                else -> return result
            }
        }
        return VfsWriteResult.WriteDenied
    }

    suspend fun search(
        path: String,
        pattern: String,
        maxMatches: Int,
        maxScanBytes: Long,
    ): VfsSearchResult = search(path, pattern, VfsSearchOptions(), maxMatches, maxScanBytes)

    suspend fun search(
        path: String,
        pattern: String,
        options: VfsSearchOptions,
        maxMatches: Int,
        maxScanBytes: Long,
    ): VfsSearchResult {
        val normalized = VfsPathResolver.normalize(path) ?: return VfsSearchResult.InvalidPath
        if (pattern.isEmpty() || maxMatches < 0) return VfsSearchResult.InvalidPattern
        if (maxMatches == 0) return VfsSearchResult.Matches(emptyList())
        val state = SearchMergeState(options.filesOnly, maxMatches, maxScanBytes)
        for (resolved in mountTable.resolveVisible(normalized.value)) {
            val source = resolved.source() ?: continue
            val shortCircuit = mergeMountSearch(state, resolved, source, pattern, options)
            if (shortCircuit != null) return shortCircuit
            if (state.stop) break
        }
        return state.toResult()
    }

    private class SearchMergeState(
        val filesOnly: Boolean,
        val maxMatches: Int,
        val maxScanBytes: Long,
    ) {
        val matches = linkedMapOf<String, VfsSearchMatch>()
        var foundPath = false
        var scannedBytes = 0L
        var truncated = false
        var truncationReason: String? = null
        var stop = false

        fun markTruncated(reason: String) {
            truncated = true
            truncationReason = truncationReason ?: reason
            stop = true
        }

        fun toResult(): VfsSearchResult = if (foundPath) {
            VfsSearchResult.Matches(matches.values.toList(), scannedBytes, truncated, truncationReason)
        } else {
            VfsSearchResult.NotFound
        }
    }

    private suspend fun mergeMountSearch(
        state: SearchMergeState,
        resolved: VfsResolvedMount,
        source: VfsSource,
        pattern: String,
        options: VfsSearchOptions,
    ): VfsSearchResult? {
        val remaining = state.maxMatches - state.matches.size
        if (remaining <= 0) { state.markTruncated("MATCH_LIMIT"); return null }
        val remainingScan = state.maxScanBytes - state.scannedBytes
        if (remainingScan < 0) {
            if (!state.foundPath) return VfsSearchResult.BudgetExceeded
            state.markTruncated("SCAN_BUDGET")
            return null
        }
        return when (val result = source.search(resolved.relativePath, pattern, options, remaining, remainingScan)) {
            is VfsSearchResult.Matches -> applyMatchesResult(state, resolved, result)
            VfsSearchResult.BudgetExceeded -> {
                if (state.foundPath && state.matches.isNotEmpty()) {
                    state.markTruncated("SCAN_BUDGET"); null
                } else VfsSearchResult.BudgetExceeded
            }
            VfsSearchResult.NotFound -> null
            else -> result
        }
    }

    private fun applyMatchesResult(
        state: SearchMergeState,
        resolved: VfsResolvedMount,
        result: VfsSearchResult.Matches,
    ): VfsSearchResult? {
        state.foundPath = true
        state.scannedBytes += result.scannedBytes
        if (result.truncated) {
            state.truncated = true
            state.truncationReason = state.truncationReason ?: result.truncationReason ?: "SCAN_BUDGET"
        }
        result.matches.map { it.withMountTarget(resolved.mount.target) }.forEach { match ->
            val key = if (state.filesOnly) match.path else "${match.path}:${match.line}"
            if (key !in state.matches) state.matches[key] = match
        }
        if (state.scannedBytes > state.maxScanBytes && !state.truncated) {
            return if (state.matches.isNotEmpty()) {
                VfsSearchResult.Matches(state.matches.values.toList(), state.scannedBytes, truncated = true, truncationReason = "SCAN_BUDGET")
            } else {
                VfsSearchResult.BudgetExceeded
            }
        }
        return null
    }

    suspend fun deleteTree(path: String): Boolean {
        val normalized = VfsPathResolver.normalize(path) ?: return false
        val resolved = writableResolutions(normalized)?.firstOrNull() ?: return false
        val source = resolved.source() ?: return false
        return source.deleteTree(resolved.relativePath)
    }

    fun mounts(): List<VfsMount> = mountTable.mounts()

    fun withOverlay(mounts: List<VfsMount>, sources: Map<String, VfsSource>): VfsFileSystem =
        VfsFileSystem(
            manifest = manifest.copy(mounts = manifest.mounts + mounts),
            sourceResolver = VfsSourceResolver { source ->
                sources[source] ?: sourceResolver.resolve(source)
            },
        )

    private fun VfsResolvedMount.source(): VfsSource? =
        sourceResolver.resolve(mount.source)

    private fun writableResolutions(path: VfsPath): List<VfsResolvedMount>? {
        val matches = mountTable.resolveAll(path.value)
        if (matches.isEmpty()) return emptyList()
        if (matches.first().mount.mode != VfsMountMode.READ_WRITE) return null
        return matches.filter { it.mount.mode == VfsMountMode.READ_WRITE }
    }

    private suspend fun childMountEntries(path: VfsPath): List<VfsEntry> =
        manifest.mounts.mapNotNull { mount -> childEntryFor(path, mount) }

    /** A mount just below [parent] is a directory when its source lists entries (/mcp), else a file (/AGENTS.md). */
    private suspend fun childEntryFor(parent: VfsPath, mount: VfsMount): VfsEntry? {
        val target = mount.target
        if (target.value == parent.value) return null
        val parentPrefix = if (parent.value == ROOT_PATH) ROOT_PATH else parent.value + ROOT_PATH
        if (!target.value.startsWith(parentPrefix)) return null
        val child = target.value.removePrefix(parentPrefix).trim('/').substringBefore('/')
        if (child.isBlank()) return null
        val deeper = target.value.removePrefix(parentPrefix).trim('/').contains('/')
        val type = if (deeper || sourceResolver.resolve(mount.source)?.list("") is VfsListResult.Entries) {
            VFS_ENTRY_DIR
        } else {
            VFS_ENTRY_FILE
        }
        return VfsEntry(child, type)
    }

    private fun VfsSearchMatch.withMountTarget(target: VfsPath): VfsSearchMatch {
        val prefix = if (target.value == ROOT_PATH) "" else target.value.trimEnd('/')
        val suffix = path.trim('/')
        val fullPath = when {
            prefix.isBlank() && suffix.isBlank() -> ROOT_PATH
            prefix.isBlank() -> "/$suffix"
            suffix.isBlank() -> prefix
            else -> "$prefix/$suffix"
        }
        return copy(path = fullPath)
    }
}

private const val ROOT_PATH = "/"
