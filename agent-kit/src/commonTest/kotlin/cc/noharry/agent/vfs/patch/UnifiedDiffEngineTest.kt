@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.vfs.patch

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class UnifiedDiffEngineTest {
    @Test
    fun scatteredEditsProduceSeparateMultiHunkUnifiedDiffWithThreeLinesContext() {
        val oldLines = (1..40).map { "line-$it" }
        val newLines = oldLines.toMutableList().apply {
            this[4] = "line-5-updated"
            this[34] = "line-35-updated"
        }
        val diff = TextEditPlanner.buildSimpleDiff("demo.kt", oldLines.joinToString("\n") + "\n", newLines.joinToString("\n") + "\n")
        val hunkHeaders = diff.lines().filter { it.startsWith("@@ ") }
        assertEquals(2, hunkHeaders.size, "Expected 2 disjoint hunks, got:\n$diff")
        assertEquals("@@ -2,7 +2,7 @@", hunkHeaders[0])
        assertEquals("@@ -32,7 +32,7 @@", hunkHeaders[1])
        assertTrue("-line-5" in diff && "+line-5-updated" in diff)
        assertTrue("-line-35" in diff && "+line-35-updated" in diff)
        assertFalse("line-20" in diff, "Untouched middle lines must not appear in scattered diff")
    }

    @Test
    fun nearbyEditsWithinSixEqualLinesMergeIntoSingleHunk() {
        val oldLines = (1..20).map { "row-$it" }
        val newLines = oldLines.toMutableList().apply {
            this[3] = "row-4-mod"
            this[9] = "row-10-mod"
        }
        val diff = TextEditPlanner.buildSimpleDiff("near.kt", oldLines.joinToString("\n"), newLines.joinToString("\n"))
        val hunkHeaders = diff.lines().filter { it.startsWith("@@ ") }
        assertEquals(1, hunkHeaders.size, "Edits separated by 5 equal lines (<= 6) must merge into 1 hunk:\n$diff")
        assertEquals("@@ -1,13 +1,13 @@", hunkHeaders[0])
    }

    @Test
    fun handlesNewFileDeletionAndTruncationCleanly() {
        val addDiff = TextEditPlanner.buildSimpleDiff("added.txt", null, "alpha\nbeta\n")
        assertTrue(addDiff.startsWith("--- /dev/null\n+++ b/added.txt\n@@ -0,0 +1,2 @@\n+alpha\n+beta"))

        val delDiff = TextEditPlanner.buildSimpleDiff("gone.txt", "alpha\nbeta\n", "")
        assertTrue(delDiff.startsWith("--- a/gone.txt\n+++ b/gone.txt\n@@ -1,2 +0,0 @@\n-alpha\n-beta"))

        val hugeOld = (1..200).joinToString("\n") { "old-line-$it-padding-text" }
        val hugeNew = (1..200).joinToString("\n") { if (it % 10 == 0) "new-line-$it-padding-text" else "old-line-$it-padding-text" }
        val truncated = TextEditPlanner.buildSimpleDiff("huge.txt", hugeOld, hugeNew, maxDiffPreviewChars = 200)
        assertTrue(truncated.endsWith("... [diff truncated]"))
    }
}
