package cc.noharry.agent.vfs.saf

import java.io.ByteArrayInputStream
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class SafVfsSearchPartialTest {
    @Test
    fun scanSafTextStreamMarksMatchLimitAndPreservesPartialMatchesOnBudget() {
        val text = "needle one\nneedle two\n" + "z".repeat(400) + "\nneedle three\n"
        val limitScan = scanSafTextStream(
            input = ByteArrayInputStream(text.toByteArray(Charsets.UTF_8)),
            path = "notes.txt",
            pattern = "needle",
            maxMatches = 1,
            maxScanBytes = 4_096L,
        )
        assertEquals(1, limitScan.matches.size)
        assertTrue(limitScan.matchLimitReached)
        assertFalse(limitScan.budgetExceeded)

        val budgetScan = scanSafTextStream(
            input = ByteArrayInputStream(text.toByteArray(Charsets.UTF_8)),
            path = "notes.txt",
            pattern = "needle",
            maxMatches = 10,
            maxScanBytes = 64L,
        )
        assertEquals(2, budgetScan.matches.size)
        assertTrue(budgetScan.budgetExceeded)
    }
}
