@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime

import cc.noharry.agent.TurnStatus
import cc.noharry.agent.session.CompletionOrigin
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnLookup
import cc.noharry.agent.session.WorkMutation
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.AcquireResult
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.CreateTreeRequest
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.PendingEvent
import cc.noharry.agent.store.SessionChange
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.WorkChange
import cc.noharry.agent.store.WorkStatus
import cc.noharry.agent.store.WriteAuthority
import cc.noharry.agent.store.file.codec.CommitPayload
import cc.noharry.agent.store.file.codec.FlogFrameCodec
import cc.noharry.agent.store.file.codec.FlogHashing
import cc.noharry.agent.store.file.codec.FlogPayloadCodec
import cc.noharry.agent.store.file.codec.FlogWireFormat
import cc.noharry.agent.store.file.codec.FrameDecodeResult
import cc.noharry.agent.store.file.codec.PubDecodeResult
import cc.noharry.agent.store.file.engine.FlogSessionStore
import java.io.File
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.test.runTest

/** Real `.flog` disk reopen, 1.0.2 historical WAL replay compatibility, and Flog concurrency tests. */
class Ring1FlogHardeningTest {

    @Test
    fun flogReplaysLegacy102NullTokenCompleteAndUnknownOriginWithoutResurrectingWork() = runTest {
        val dir = Files.createTempDirectory("flog-v102-compat").toFile()
        try {
            val treeId = TreeId("s-legacy")
            val sid = SessionId("s-legacy")
            val delivery = DeliveryId("legacy-work-1")
            val epoch = seedLegacy102Tree(dir, treeId, sid, delivery)
            appendLegacyNullTokenCompleteFrame(dir, treeId, epoch, delivery)
            assertLegacy102Reopen(dir, treeId, sid)
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun flogPersistsStrictClaimExclusivityAndConsumedWorkAcrossReopen() = runTest {
        val dir = Files.createTempDirectory("flog-work-reopen").toFile()
        try {
            val stream = ExtensionStream("deliveries")
            val did = DeliveryId("d-reopen")
            val treeId = seedClaimedAndConsumedWork(dir, stream, did)
            val store2 = FlogSessionStore(dir.absolutePath)
            val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = noopModel()))
            try {
                val ext2 = rt2.scopedExtensions(setOf("deliveries"))
                assertTrue(ext2.pendingWork(treeId, stream).isEmpty())
                val consumed = ext2.listWork(treeId, stream, setOf(WorkStatus.CONSUMED))
                assertEquals(1, consumed.size)
                assertEquals(did, consumed.single().deliveryId)
            } finally {
                rt2.shutdown()
                store2.close()
            }
        } finally {
            dir.deleteRecursively()
        }
    }

    private suspend fun seedLegacy102Tree(dir: File, treeId: TreeId, sid: SessionId, delivery: DeliveryId): Long {
        val store1 = FlogSessionStore(dir.absolutePath)
        store1.createTree(CreateTreeRequest(treeId, sid, createdAtEpochMillis = 10L))
        val lease = assertIs<AcquireResult.Acquired>(store1.acquire(treeId)).lease
        val auth = WriteAuthority.TreeOwner(treeId, lease.epoch)
        val finishedJson = """{"turnId":"req-legacy","spanId":"sp1","status":"COMPLETED","finalResponse":"Parked on swarm board"}"""
        assertIs<CommitResult.Committed>(
            store1.commit(
                treeId,
                SessionChange(
                    OperationId("l1"), "d1", auth,
                    work = listOf(
                        WorkChange.Enqueue(delivery, StreamId("ext:legacy"), "report", "{}", 10L),
                        WorkChange.Claim(delivery, "owner1", "worker1", 11L),
                    ),
                    events = listOf(
                        PendingEvent(StreamId.forSession(sid), "v2.session.created", "{}", null, null, 10L),
                        PendingEvent(StreamId.forSession(sid), "v2.turn.started", """{"turnId":"req-legacy","spanId":"sp1","inputText":"hi"}""", TurnId("req-legacy"), "sp1", 12L),
                        PendingEvent(StreamId.forSession(sid), "v2.turn.finished", finishedJson, TurnId("req-legacy"), "sp1", 13L),
                    ),
                    committedAtEpochMillis = 13L,
                ),
            ),
        )
        val epoch = lease.epoch
        lease.release()
        store1.close()
        return epoch
    }

    private fun appendLegacyNullTokenCompleteFrame(dir: File, treeId: TreeId, epoch: Long, delivery: DeliveryId) {
        val flogFile = dir.walkTopDown().first { it.isFile && it.name.endsWith(".flog") }
        val raw = flogFile.readBytes()
        var pos = 0; var lastOffset = 0L; var lastRev = 0L
        while (pos < raw.size) {
            val dec = (FlogFrameCodec.decodeFrame(raw, pos, pos.toLong()) as? FrameDecodeResult.Ok)?.frame ?: break
            lastOffset = pos.toLong(); lastRev = dec.header.treeRevision; pos += dec.header.frameLen
            if (pos + FlogWireFormat.PUB_MARKER_BYTES <= raw.size &&
                FlogFrameCodec.decodePubMarker(raw, pos, lastRev, dec.header.headerChecksum, dec.trailer.payloadChecksum) is PubDecodeResult.Valid
            ) pos += FlogWireFormat.PUB_MARKER_BYTES
        }
        val payload = CommitPayload(
            committedAtEpochMillis = 20L, lastSummaryOffset = -1L,
            operationId = OperationId("legacy-complete-null-token"), inputDigest = "d-legacy-complete",
            authorityKind = FlogWireFormat.AUTHORITY_TREE_OWNER, heads = emptyList(), events = emptyList(),
            eventDirectory = emptyList(), objectManifests = emptyList(),
            workChanges = listOf(WorkChange.Complete(delivery, claimToken = null, recordedAtEpochMillis = 20L)),
            summaryPatch = null,
        )
        val encoded = FlogPayloadCodec.encodeCommitPayload(payload)
        val frame = FlogFrameCodec.encodeFrame(
            frameKind = FlogWireFormat.FRAME_KIND_COMMIT, flags = FlogWireFormat.FLAG_BARRIER,
            treeIdHash = FlogHashing.treeIdHash16(treeId), treeRevision = lastRev + 1L,
            ownerEpoch = epoch, prevFrameOffset = lastOffset, payload = encoded.bytes, frameOffset = pos.toLong(),
        )
        val pub = FlogFrameCodec.encodePubMarker(frame.header.treeRevision, frame.header.headerChecksum, frame.payloadChecksum)
        flogFile.writeBytes(raw.copyOf(pos) + frame.bytes + pub)
    }

    private suspend fun assertLegacy102Reopen(dir: File, treeId: TreeId, sid: SessionId) {
        val store2 = FlogSessionStore(dir.absolutePath)
        val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = noopModel()))
        try {
            assertTrue(store2.listPendingWork(treeId).isEmpty())
            assertEquals(1, store2.listWork(treeId, null, setOf(WorkStatus.COMPLETED)).size)
            val outcome = assertIs<TurnLookup.Finished>(rt2.turnOutcomes.inspectTurn(sid, TurnId("req-legacy"))).outcome
            assertEquals(TurnStatus.COMPLETED, outcome.status)
            assertEquals(CompletionOrigin.LEGACY_UNKNOWN, outcome.origin)
        } finally {
            rt2.shutdown()
            store2.close()
        }
    }

    private suspend fun seedClaimedAndConsumedWork(dir: File, stream: ExtensionStream, did: DeliveryId): TreeId {
        val store1 = FlogSessionStore(dir.absolutePath)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = noopModel()))
        try {
            val root = rt1.createSession()
            val treeId = rt1.sessionTree.inspect(root.id).treeId
            val ext1 = rt1.scopedExtensions(setOf("deliveries"))
            assertIs<CommitResult.Committed>(ext1.commit(treeId, ExtensionBatch(OperationId("e1"), work = listOf(WorkMutation.Enqueue(did, stream, "k", "{}")))))
            assertIs<CommitResult.Committed>(ext1.commit(treeId, ExtensionBatch(OperationId("c1"), work = listOf(WorkMutation.Claim(did, "tok-1", "w1")))))
            assertIs<CommitResult.Conflict>(ext1.commit(treeId, ExtensionBatch(OperationId("c2"), work = listOf(WorkMutation.Claim(did, "tok-2", "w2")))))
            assertIs<CommitResult.Committed>(ext1.commit(treeId, ExtensionBatch(OperationId("con"), work = listOf(WorkMutation.Consume(did, "tok-1")))))
            return treeId
        } finally {
            rt1.shutdown()
            store1.close()
        }
    }

    private fun noopModel(): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(4)
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { emit(ModelEvent.Completed) }
    }
}
