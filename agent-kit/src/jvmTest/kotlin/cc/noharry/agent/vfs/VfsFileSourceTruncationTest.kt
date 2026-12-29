package cc.noharry.agent.vfs

import kotlinx.coroutines.runBlocking
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

class VfsFileSourceTruncationTest {
    @get:Rule
    val tempFolder = TemporaryFolder()

    @Test
    fun preservesPartialMatchesOnScanBudgetAndMarksMatchLimit() = runBlocking {
        val root = tempFolder.newFolder("vfs-trunc")
        root.resolve("01_small.txt").writeText("hit one\nhit two\n")
        root.resolve("02_large.txt").writeText("a".repeat(2_000) + "\nhit three\n")
        val source = VfsFileSource(root)

        val budgetRes = assertIs<VfsSearchResult.Matches>(source.search("", "hit", maxMatches = 10, maxScanBytes = 100L))
        assertEquals(2, budgetRes.matches.size)
        assertTrue(budgetRes.truncated)
        assertEquals("SCAN_BUDGET", budgetRes.truncationReason)

        val zeroMatchBudget = source.search("", "nonexistent", maxMatches = 10, maxScanBytes = 100L)
        assertEquals(VfsSearchResult.BudgetExceeded, zeroMatchBudget)

        val singleFileLimit = assertIs<VfsSearchResult.Matches>(
            source.search("01_small.txt", "hit", maxMatches = 1, maxScanBytes = 10_000L),
        )
        assertEquals(1, singleFileLimit.matches.size)
        assertTrue(singleFileLimit.truncated)
        assertEquals("MATCH_LIMIT", singleFileLimit.truncationReason)
    }
}
