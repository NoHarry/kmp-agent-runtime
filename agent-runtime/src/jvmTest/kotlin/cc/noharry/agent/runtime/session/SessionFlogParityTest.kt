@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.session

import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.CreateChildRequest
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionContribution
import cc.noharry.agent.session.ExtensionDurability
import cc.noharry.agent.session.ExtensionEventRecord
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.WorkMutation
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.SessionStore
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.file.engine.FlogSessionStore
import cc.noharry.agent.store.file.platform.FlogConfig
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest

/** Proves identical V2 session, extension, child-tree, and durable work semantics on `MemorySessionStore` and on-disk `FlogSessionStore`. */
class SessionFlogParityTest {
    private val noopModel = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { emit(ModelEvent.Completed) }
    }

    @Test
    fun sessionExtensionAndChildWorkRestartParityOnMemoryStore() = runTest {
        val store = MemorySessionStore()
        verifyEndToEndRestartScenario(openStore = { store }, closeStore = { })
        store.close()
    }

    @Test
    fun sessionExtensionAndChildWorkRestartParityOnDiskFlogStore() = runTest {
        val dir = Files.createTempDirectory("v2-session-flog-parity").toFile()
        try {
            verifyEndToEndRestartScenario(
                openStore = { FlogSessionStore(dir.absolutePath, FlogConfig(defaultDurability = DurabilityMode.BARRIER_SYNC)) },
                closeStore = { it.close() },
            )
        } finally {
            dir.deleteRecursively()
        }
    }

    private suspend fun verifyEndToEndRestartScenario(
        openStore: () -> SessionStore,
        closeStore: suspend (SessionStore) -> Unit,
    ) {
        val clock = longArrayOf(10_000L)
        val (rootId, deliveryId) = seedBeforeRestart(openStore, closeStore, clock)
        verifyAfterRestartAndTombstone(openStore, closeStore, clock, rootId, deliveryId)
    }

    private suspend fun seedBeforeRestart(
        openStore: () -> SessionStore,
        closeStore: suspend (SessionStore) -> Unit,
        clock: LongArray,
    ): Pair<SessionId, DeliveryId> {
        val s1 = openStore()
        val rt1 = DefaultAgentRuntime(s1, RuntimeConfig(modelClient = noopModel, nowMillis = { ++clock[0] }))
        val root = rt1.createSession(SessionOptions(sessionId = SessionId("s-parity"), alias = "car-main", title = "Car"))
        val treeId = TreeId(root.id.value)
        assertIs<CommitResult.Committed>(
            rt1.contributeExtension(
                root.id,
                ExtensionContribution(
                    operationId = "ext-1", streamId = root.id.value, durability = ExtensionDurability.BARRIER,
                    events = listOf(ExtensionEventRecord("board", "posted", """{"k":"v"}""")),
                ),
            ),
        )
        val child1 = rt1.sessionTree.createChild(CreateChildRequest(OperationId("call-1"), root.id, SessionOptions(title = "check tires"))).node
        val deliveryId = DeliveryId("del:${child1.sessionId.value}:a1")
        val ext = rt1.scopedExtensions(setOf("exec"))
        val stream = ExtensionStream("exec.delivery")
        assertIs<CommitResult.Committed>(
            ext.commit(
                treeId,
                ExtensionBatch(
                    operationId = OperationId("settle-1"),
                    durability = ExtensionDurability.BARRIER,
                    events = listOf(ExtensionWrite(stream, "exec", "settled", """{"output":"34 psi"}""")),
                    work = listOf(WorkMutation.Enqueue(deliveryId, stream, "result", """{"output":"34 psi"}""")),
                ),
            ),
        )
        assertIs<CommitResult.Committed>(
            ext.commit(
                treeId,
                ExtensionBatch(OperationId("claim-1"), work = listOf(WorkMutation.Claim(deliveryId, "tok-1", "wait-1"))),
            ),
        )
        rt1.shutdown()
        closeStore(s1)
        return root.id to deliveryId
    }

    private suspend fun verifyAfterRestartAndTombstone(
        openStore: () -> SessionStore,
        closeStore: suspend (SessionStore) -> Unit,
        clock: LongArray,
        rootId: SessionId,
        deliveryId: DeliveryId,
    ) {
        val treeId = TreeId(rootId.value)
        val s2 = openStore()
        val rt2 = DefaultAgentRuntime(s2, RuntimeConfig(modelClient = noopModel, nowMillis = { ++clock[0] }))
        val ext2 = rt2.scopedExtensions(setOf("exec"))
        val stream = ExtensionStream("exec.delivery")

        assertEquals("Car", rt2.openByAlias("car-main").snapshot().summary.title)
        assertEquals(listOf(deliveryId), ext2.pendingWork(treeId, stream).map { it.deliveryId })
        assertIs<CommitResult.Committed>(
            ext2.commit(
                treeId,
                ExtensionBatch(OperationId("claim-2"), work = listOf(WorkMutation.Claim(deliveryId, "tok-2", "wait-2", takeover = true, expectedPreviousToken = "tok-1"))),
            ),
        )
        assertIs<CommitResult.Committed>(
            ext2.commit(
                treeId,
                ExtensionBatch(OperationId("ack-1"), work = listOf(WorkMutation.Complete(deliveryId, "tok-2"))),
            ),
        )
        assertTrue(ext2.pendingWork(treeId, stream).isEmpty())

        val child2 = rt2.sessionTree.createChild(CreateChildRequest(OperationId("call-2"), rootId, SessionOptions(title = "check oil"))).node
        assertEquals(2, rt2.sessionTree.listChildren(rootId).items.size)
        assertEquals(rootId, child2.parentId)
        assertTrue(rt2.deleteSession(rootId))
        rt2.shutdown()
        closeStore(s2)

        val s3 = openStore()
        val rt3 = DefaultAgentRuntime(s3, RuntimeConfig(modelClient = noopModel, nowMillis = { ++clock[0] }))
        assertFailsWith<NoSuchElementException> { rt3.openSession(rootId) }
        rt3.shutdown()
        closeStore(s3)
    }
}
