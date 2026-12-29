@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.workspace

import cc.noharry.agent.kit.coding.ToolSchemaCheckResult
import cc.noharry.agent.kit.coding.ToolSchemaHints
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.vfs.VfsListResult
import cc.noharry.agent.vfs.VfsSearchOptions
import cc.noharry.agent.vfs.VfsWriteMode
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

/** Configuration tuning bounds for [VirtualWorkspaceToolProvider]. */
@ExperimentalAgentRuntimeApi
data class WorkspaceBasicToolOptions(
    val defaultReadLines: Int = 2_000,
    val maxReadLines: Int = 2_000,
    val readChunkBytes: Int = 256 * 1024,
    val maxReadContentChars: Int = 50 * 1024,
    val maxReadLineChars: Int = 2_000,
    val earlyStopLineCountThresholdBytes: Long = 1L * 1024L * 1024L,
    val maxReadScanBytes: Long = 16L * 1024L * 1024L,
    val defaultGrepLimit: Int = 100,
    val maxGrepLimit: Int = 500,
    val maxGrepScanBytes: Long = 32L * 1024L * 1024L,
    val maxGrepOutputChars: Int = 24 * 1024,
    val maxGrepPreviewChars: Int = 300,
    val defaultGrepCaseSensitive: Boolean = false,
    val maxEditFileBytes: Long = 1024L * 1024L,
)

/**
 * Pure-KMP Ring-2 workspace basic tools (`list_dir`, `read_file`, `grep`, `write_file`, `edit_file`)
 * backed by [VirtualWorkspaceAdapter], shared across Desktop/TUI, Android (including SAF), iOS, and JVM hosts.
 */
@ExperimentalAgentRuntimeApi
class VirtualWorkspaceToolProvider(
    private val adapterProvider: () -> VirtualWorkspaceAdapter,
    override val providerId: String = PROVIDER_ID,
    override val displayName: String = "Workspace",
    private val enabledToolsProvider: () -> Set<String> = { ALL_TOOL_NAMES },
    private val allowWrites: () -> Boolean = { true },
    private val options: WorkspaceBasicToolOptions = WorkspaceBasicToolOptions(),
    private val onAfterReadFile: (suspend (sessionId: String, path: String) -> Map<String, JsonElement>)? = null,
) : ToolProvider {
    override val providerConcurrency: ProviderConcurrencyDeclaration = ProviderConcurrencyDeclaration.threadSafe(4)

    override suspend fun listTools(): List<ToolDescriptor> {
        val enabled = enabledToolsProvider()
        val writable = allowWrites()
        return WORKSPACE_BASIC_DESCRIPTORS.filter { desc ->
            desc.name in enabled && (writable || desc.name !in MUTATING_TOOL_NAMES)
        }
    }

    override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
        val visible = listTools().firstOrNull { it.name == toolName }
            ?: return wsRejected("TOOL_DISABLED", "Workspace tool '$toolName' is not enabled.")
        val checked = ToolSchemaHints.validateAndCoerce(visible.inputSchemaJson, argumentsJson.ifBlank { "{}" })
        if (checked is ToolSchemaCheckResult.Invalid) return wsRejected(checked.code, checked.summary)
        val args = Json.parseToJsonElement((checked as ToolSchemaCheckResult.Valid).coercedArgumentsJson) as JsonObject
        val workspace = adapterProvider()
        return when (toolName) {
            TOOL_LIST_DIR -> handleListDir(workspace, args)
            TOOL_READ_FILE -> handleReadFile(workspace, args, context.sessionId)
            TOOL_GREP -> handleGrep(workspace, args)
            TOOL_WRITE_FILE -> handleWriteFile(workspace, args)
            TOOL_EDIT_FILE -> handleEditFile(workspace, args)
            else -> wsRejected("UNKNOWN_TOOL", "Unknown workspace tool '$toolName'.")
        }
    }

    private suspend fun handleListDir(workspace: VirtualWorkspaceAdapter, args: JsonObject): ToolCallResult =
        when (val res = workspace.list(args.wsStr("path"))) {
            is VfsListResult.Entries -> wsOkJson(
                obj = buildJsonObject {
                    put("ok", true)
                    put("entries", buildJsonArray {
                        res.entries.forEach { e ->
                            add(buildJsonObject {
                                put("name", e.name)
                                put("type", e.type)
                                e.sizeBytes?.let { put("size_bytes", it) }
                            })
                        }
                    })
                },
                modelContent = renderCompactListDir(args.wsStr("path"), res),
            )
            VfsListResult.NotFound -> wsRejected("PATH_NOT_FOUND", "Directory not found.")
            VfsListResult.InvalidPath -> wsRejected("PATH_INVALID", "Invalid directory path.")
            is VfsListResult.Error -> wsRejected(res.code, res.message)
        }

    private suspend fun handleReadFile(
        workspace: VirtualWorkspaceAdapter,
        args: JsonObject,
        sessionId: String,
    ): ToolCallResult {
        val path = args.wsStr("path") ?: return wsRejected("PATH_EMPTY", "Missing required 'path' parameter.")
        val startLine = (args.wsInt("start_line") ?: 1).coerceAtLeast(1)
        val explicitEndLine = args.wsInt("end_line")
        val rawLimit = args.wsInt("limit")
        if (explicitEndLine != null && explicitEndLine < startLine) {
            return wsRejected("INVALID_ARGUMENT", "end_line ($explicitEndLine) must be >= start_line ($startLine).")
        }
        val rangeLimit = explicitEndLine?.let { (it - startLine + 1).coerceAtLeast(1) }
        val limit = listOfNotNull(rangeLimit, rawLimit).minOrNull()?.coerceIn(1, options.maxReadLines)
            ?: options.defaultReadLines
        return when (val streamed = streamWorkspaceFileLines(workspace, path, startLine, limit, options)) {
            is StreamedWorkspaceRead.Error -> streamed.result
            is StreamedWorkspaceRead.Success -> {
                val extra = onAfterReadFile?.invoke(sessionId, path).orEmpty()
                wsOkJson(
                    obj = buildReadPayload(path, startLine, streamed, extra),
                    modelContent = renderCompactReadFile(path, startLine, streamed, extra),
                )
            }
        }
    }

    private suspend fun handleGrep(workspace: VirtualWorkspaceAdapter, args: JsonObject): ToolCallResult {
        val query = args.wsStr("pattern") ?: args.wsStr("query")
            ?: return wsRejected("INVALID_ARGUMENT", "Missing required 'pattern'.")
        val contextLines = (args.wsInt("context_lines") ?: 0).coerceIn(0, 10)
        val ignoreCase = args.wsBool("ignore_case")
            ?: args.wsBool("case_sensitive")?.let { !it }
            ?: !options.defaultGrepCaseSensitive
        val searchOptions = VfsSearchOptions(
            include = args.wsStr("include"),
            exclude = args.wsStr("exclude"),
            ignoreCase = ignoreCase,
            contextLines = contextLines,
            filesOnly = args.wsBool("files_only") ?: false,
        )
        val limit = (args.wsInt("limit") ?: options.defaultGrepLimit).coerceIn(1, options.maxGrepLimit)
        val res = workspace.search(args.wsStr("path"), query, searchOptions, limit, options.maxGrepScanBytes)
        return formatWorkspaceGrepResult(res, contextLines, options)
    }

    private suspend fun handleWriteFile(workspace: VirtualWorkspaceAdapter, args: JsonObject): ToolCallResult {
        if (!allowWrites()) return wsRejected("WRITE_DISABLED", "File writing is disabled.")
        val path = args.wsStr("path") ?: return wsRejected("PATH_EMPTY", "Missing required 'path' parameter.")
        val content = args.wsRawStr("content") ?: return wsRejected("CONTENT_MISSING", "Missing required 'content' parameter.")
        val mode = when (args.wsStr("mode")?.lowercase()) {
            null, "overwrite" -> VfsWriteMode.OVERWRITE
            "append" -> VfsWriteMode.APPEND
            "create" -> VfsWriteMode.CREATE
            else -> return wsRejected("INVALID_ARGUMENT", "mode must be overwrite, append, or create.")
        }
        return formatWorkspaceWriteResult(path, workspace.write(path, content, mode = mode, requirePriorRead = false))
    }

    private suspend fun handleEditFile(workspace: VirtualWorkspaceAdapter, args: JsonObject): ToolCallResult {
        if (!allowWrites()) return wsRejected("WRITE_DISABLED", "File editing is disabled.")
        val path = args.wsStr("path") ?: return wsRejected("PATH_EMPTY", "Missing required 'path' parameter.")
        val oldText = args.wsRawStr("old_string") ?: return wsRejected("INVALID_ARGUMENT", "Missing required 'old_string'.")
        val newText = args.wsRawStr("new_string") ?: return wsRejected("INVALID_ARGUMENT", "Missing required 'new_string'.")
        if (oldText.isEmpty()) return wsRejected("INVALID_ARGUMENT", "'old_string' must not be empty.")
        val replaceAll = args.wsBool("replace_all") ?: false
        return applyWorkspaceEdit(workspace, path, oldText, newText, replaceAll, options.maxEditFileBytes)
    }

    companion object {
        const val PROVIDER_ID: String = "workspace"
        const val TOOL_LIST_DIR: String = "list_dir"
        const val TOOL_READ_FILE: String = "read_file"
        const val TOOL_GREP: String = "grep"
        const val TOOL_WRITE_FILE: String = "write_file"
        const val TOOL_EDIT_FILE: String = "edit_file"

        val READ_ONLY_TOOL_NAMES: Set<String> = setOf(TOOL_LIST_DIR, TOOL_READ_FILE, TOOL_GREP)
        val MUTATING_TOOL_NAMES: Set<String> = setOf(TOOL_WRITE_FILE, TOOL_EDIT_FILE)
        val ALL_TOOL_NAMES: Set<String> = READ_ONLY_TOOL_NAMES + MUTATING_TOOL_NAMES
    }
}
