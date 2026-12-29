@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.workspace

import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.vfs.VfsFileSystem
import cc.noharry.agent.vfs.VfsMemorySource
import cc.noharry.agent.vfs.VfsMount
import cc.noharry.agent.vfs.VfsMountMode
import cc.noharry.agent.vfs.VfsPath
import cc.noharry.agent.vfs.VfsRoomResource
import cc.noharry.agent.vfs.VfsRoomResourceAdapter
import cc.noharry.agent.vfs.VfsRoomSource
import cc.noharry.agent.vfs.VfsRoomUpdateRow
import cc.noharry.agent.vfs.VfsSearchResult
import cc.noharry.agent.vfs.VfsWorkspaceManifest
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue

class VirtualWorkspaceToolProviderTest {
    private val ctx = ToolCallContext(sessionId = "s-ws", runId = "r-ws", requestId = "q-ws")

    private fun memoryWorkspace(files: Map<String, String>): VirtualWorkspaceAdapter {
        val manifest = VfsWorkspaceManifest(
            schemaVersion = 1,
            vfsContractVersion = "1.0",
            bundleVersion = null,
            workspaceRoot = VfsPath("/"),
            mounts = listOf(VfsMount("ws", "mem://ws", VfsPath("/workspace"), VfsMountMode.READ_WRITE, 10)),
        )
        val source = VfsMemorySource(files)
        return VirtualWorkspaceAdapter(VfsFileSystem(manifest) { source })
    }

    @Test
    fun listReadGrepWriteAndEditWorkEndToEnd() = runTest {
        val adapter = memoryWorkspace(
            mapOf(
                "/notes.txt" to (1..2_200).joinToString("\n") { "line-$it value" },
                "/sub/doc.md" to "alpha\nbeta needle\ngamma needle\n",
            ),
        )
        val provider = VirtualWorkspaceToolProvider(
            adapterProvider = { adapter },
            onAfterReadFile = { _, _ -> mapOf("extra_note" to JsonPrimitive("ok")) },
        )

        val listCall = provider.callTool("list_dir", """{"path":"/workspace"}""", ctx)
        val listed = Json.parseToJsonElement(listCall.resultJson).jsonObject
        assertTrue(listed["ok"]!!.jsonPrimitive.boolean)
        assertEquals(2, listed["entries"]!!.jsonArray.size)
        assertTrue(listCall.modelContent.orEmpty().contains("f notes.txt"))

        val readCall = provider.callTool("read_file", """{"path":"/workspace/notes.txt"}""", ctx)
        val readDefault = Json.parseToJsonElement(readCall.resultJson).jsonObject
        assertEquals(2_000, readDefault["end_line"]!!.jsonPrimitive.int)
        assertEquals(2_200, readDefault["total_lines"]!!.jsonPrimitive.int)
        assertTrue(readDefault["truncated"]!!.jsonPrimitive.boolean)
        assertEquals("ok", readDefault["extra_note"]!!.jsonPrimitive.content)
        assertTrue(readCall.modelContent.orEmpty().contains("# /workspace/notes.txt [lines 1-2000/2200"))
        assertTrue(readCall.modelContent.orEmpty().contains("[extra_note]: \"ok\""))

        val grepCall = provider.callTool("grep", """{"pattern":"needle","path":"/workspace"}""", ctx)
        assertEquals(2, Json.parseToJsonElement(grepCall.resultJson).jsonObject["matches"]!!.jsonArray.size)
        assertEquals(1, Regex("/workspace/sub/doc\\.md:").findAll(grepCall.modelContent.orEmpty()).count())

        val writeRes = Json.parseToJsonElement(provider.callTool("write_file", """{"path":"/workspace/new.txt","content":"hello world","mode":"create"}""", ctx).resultJson).jsonObject
        assertTrue(writeRes["ok"]!!.jsonPrimitive.boolean)
        val editRes = Json.parseToJsonElement(provider.callTool("edit_file", """{"path":"/workspace/new.txt","old_string":"world","new_string":"kmp"}""", ctx).resultJson).jsonObject
        assertEquals(1, editRes["replacements"]!!.jsonPrimitive.int)
        assertEquals("1: hello kmp", Json.parseToJsonElement(provider.callTool("read_file", """{"path":"/workspace/new.txt"}""", ctx).resultJson).jsonObject["content"]!!.jsonPrimitive.content)
    }

    @Test
    fun readFileClipsOverlongSingleLineWithoutExhaustingFileBudget() = runTest {
        val adapter = memoryWorkspace(
            mapOf("/minified.js" to "${"a".repeat(5_000)}\nsecond_line_ok\n"),
        )
        val provider = VirtualWorkspaceToolProvider(adapterProvider = { adapter })
        val res = provider.callTool("read_file", """{"path":"/workspace/minified.js"}""", ctx)
        val obj = Json.parseToJsonElement(res.resultJson).jsonObject
        assertTrue(obj["truncated"]!!.jsonPrimitive.boolean)
        assertTrue(obj["line_truncated"]!!.jsonPrimitive.boolean)
        assertFalse(obj.containsKey("content_truncated"))
        assertFalse(obj.containsKey("hint"))
        val content = obj["content"]!!.jsonPrimitive.content
        assertTrue(content.contains("... (line truncated to 2000 chars)"))
        assertTrue(content.contains("2: second_line_ok"))
        assertTrue(res.modelContent.orEmpty().contains("2: second_line_ok"))
    }

    @Test
    fun togglesReadOnlyModeAndStructuredBudgetTruncationWork() = runTest {
        val adapter = memoryWorkspace(mapOf("/a.txt" to "x".repeat(500)))
        var enabled = setOf("list_dir", "read_file", "grep", "write_file")
        var writable = false
        val provider = VirtualWorkspaceToolProvider(
            adapterProvider = { adapter },
            enabledToolsProvider = { enabled },
            allowWrites = { writable },
            options = WorkspaceBasicToolOptions(maxGrepScanBytes = 32L),
        )
        assertEquals(listOf("list_dir", "read_file", "grep"), provider.listTools().map { it.name })
        assertFalse(provider.callTool("write_file", """{"path":"/workspace/a.txt","content":"x"}""", ctx).success)

        val budgetCall = provider.callTool("grep", """{"pattern":"missing","path":"/workspace"}""", ctx)
        assertTrue(budgetCall.success)
        val budgetJson = Json.parseToJsonElement(budgetCall.resultJson).jsonObject
        assertTrue(budgetJson["truncated"]!!.jsonPrimitive.boolean)
        assertEquals("SCAN_BUDGET", budgetJson["truncation_reason"]!!.jsonPrimitive.content)

        writable = true
        enabled = setOf("read_file", "write_file")
        assertEquals(listOf("read_file", "write_file"), provider.listTools().map { it.name })
        assertFalse(provider.callTool("grep", """{"pattern":"hi"}""", ctx).success)
    }

    @Test
    fun roomSourcePreservesPartialMatchesOnBudgetAndMarksMatchLimit() = runTest {
        val room = VfsRoomSource(
            object : VfsRoomResourceAdapter {
                override fun schemaJson(): String = "{}"
                override fun resources(): List<VfsRoomResource> = listOf(
                    VfsRoomResource("a", "a.json"),
                    VfsRoomResource("b", "b.json"),
                )
                override fun readResource(resource: String): String? = when (resource) {
                    "a" -> "needle-1\nneedle-2\n"
                    "b" -> "x".repeat(200) + "\nneedle-3\n"
                    else -> null
                }
                override fun updateRow(payload: VfsRoomUpdateRow): Boolean = false
            },
        )
        val partialBudget = assertIs<VfsSearchResult.Matches>(room.search("", "needle", maxMatches = 10, maxScanBytes = 40L))
        assertEquals(2, partialBudget.matches.size)
        assertTrue(partialBudget.truncated)
        assertEquals("SCAN_BUDGET", partialBudget.truncationReason)

        val matchLimit = assertIs<VfsSearchResult.Matches>(room.search("", "needle", maxMatches = 1, maxScanBytes = 10_000L))
        assertEquals(1, matchLimit.matches.size)
        assertTrue(matchLimit.truncated)
        assertEquals("MATCH_LIMIT", matchLimit.truncationReason)
    }
}
