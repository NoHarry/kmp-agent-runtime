package cc.noharry.agent.store.file

import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.test.platform.app.InstrumentationRegistry
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.store.AcquireResult
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.CreateTreeRequest
import cc.noharry.agent.store.CreateTreeResult
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.PendingEvent
import cc.noharry.agent.store.SessionChange
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.WriteAuthority
import cc.noharry.agent.store.file.engine.FlogSessionStore
import java.io.File
import java.io.RandomAccessFile
import kotlinx.coroutines.runBlocking
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith

@RunWith(AndroidJUnit4::class)
class AndroidFlogDurabilityDeviceTest {
    @Test
    fun barrierSyncPersistsAcrossReopenAndRecoversTornTailOnAndroidStorage() = runBlocking {
        val base = InstrumentationRegistry.getInstrumentation().targetContext.filesDir
        val root = File(base, "flog-device-test-${System.nanoTime()}").apply { mkdirs() }
        val treeId = TreeId("android-flog-tree"); val sessionId = SessionId("android-flog-tree")
        val stream = StreamId.forSession(sessionId); val now = System.currentTimeMillis()
        val ev1 = PendingEvent(stream, "session.created", """{"scene":"android"}""", null, null, now)
        val ev2 = PendingEvent(stream, "turn.started", """{"inputText":"hello android"}""", TurnId("t-1"), "sp-1", now + 1)
        try {
            val store1 = FlogSessionStore(root.absolutePath)
            assertTrue(store1.createTree(CreateTreeRequest(treeId, sessionId, title = "Android Durability", createdAtEpochMillis = now)) is CreateTreeResult.Created)
            val lease1 = (store1.acquire(treeId, "android-test-1") as AcquireResult.Acquired).lease
            val change1 = SessionChange(OperationId("op-turn-1"), "digest-1", WriteAuthority.TreeOwner(treeId, lease1.epoch), DurabilityMode.BARRIER_SYNC, events = listOf(ev1, ev2), committedAtEpochMillis = now + 1)
            assertTrue(store1.commit(treeId, change1) is CommitResult.Committed)
            lease1.release(); store1.close()

            val flogFile = root.walkTopDown().first { it.isFile && it.name.endsWith(".flog") && it.name != "events.flog" }
            RandomAccessFile(flogFile, "rw").use { raf ->
                raf.seek(raf.length()); raf.write(byteArrayOf(0x46, 0x4C, 0x4F, 0x47, 0x01, 0x02, 0x03)); raf.fd.sync()
            }

            val store2 = FlogSessionStore(root.absolutePath)
            val lease2 = (store2.acquire(treeId, "android-test-2") as AcquireResult.Acquired).lease
            assertEquals(listOf("session.created", "turn.started"), store2.loadEvents(treeId, stream).map { it.type })
            val dup = store2.commit(treeId, change1.copy(authority = WriteAuthority.TreeOwner(treeId, lease2.epoch)))
            assertTrue(dup is CommitResult.Duplicate)
            lease2.release(); store2.close()
        } finally { root.deleteRecursively() }
    }
}
