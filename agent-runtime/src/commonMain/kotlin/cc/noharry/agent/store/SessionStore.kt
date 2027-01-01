@file:UseSerializers(SessionIdSerializer::class, TurnIdSerializer::class)

package cc.noharry.agent.store

import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnId
import kotlinx.serialization.Serializable
import kotlinx.serialization.UseSerializers

/** Parameters for creating a new session tree and its root session summary. */
data class CreateTreeRequest(
    val treeId: TreeId,
    val rootSessionId: SessionId,
    val alias: String? = null,
    val workspaceId: String? = null,
    val title: String? = null,
    val userTitleSet: Boolean = false,
    val pinned: Boolean = false,
    val createdAtEpochMillis: Long = 0L,
) {
    init {
        require(alias == null || alias.isNotBlank()) { "alias must not be blank." }
        require(workspaceId == null || workspaceId.isNotBlank()) { "workspaceId must not be blank." }
    }
}

sealed interface CreateTreeResult {
    data class Created(val summary: SessionSummaryRecord) : CreateTreeResult
    data class AlreadyExists(val treeId: TreeId) : CreateTreeResult
    data class Tombstoned(val treeId: TreeId) : CreateTreeResult
    data class Conflict(val reason: String) : CreateTreeResult
}

/** Active-only exclusive ownership lease over a session tree, fenced by monotonic [epoch]. */
interface TreeLease {
    val treeId: TreeId
    val epoch: Long
    suspend fun release()
}

sealed interface AcquireResult {
    data class Acquired(val lease: TreeLease) : AcquireResult
    data class Busy(val holderHint: String? = null) : AcquireResult
    data object Deleted : AcquireResult
    data class Corrupt(val reason: String) : AcquireResult
}

/** Durable idempotency receipt persisted atomically alongside a committed [SessionChange]. */
@Serializable
data class OperationReceipt(
    val operationId: OperationId,
    val inputDigest: String,
    val treeId: TreeId,
    val treeRevision: Long,
    val assignedSeqs: Map<StreamId, Long>,
    val publishedObjects: List<ObjectRef> = emptyList(),
    val committedAtEpochMillis: Long,
)

/** One atomic storage transaction applied to a tree or host stream. */
data class SessionChange(
    val operationId: OperationId,
    val inputDigest: String,
    val authority: WriteAuthority,
    val durability: DurabilityMode = DurabilityMode.BARRIER_SYNC,
    val expectedHeads: Map<StreamId, Long> = emptyMap(),
    val events: List<PendingEvent> = emptyList(),
    val objects: List<PendingObject> = emptyList(),
    val work: List<WorkChange> = emptyList(),
    val summaryPatch: SummaryPatch? = null,
    val committedAtEpochMillis: Long = 0L,
    /** Transient in-process namespace scope enforced atomically inside store work planning (never serialized). */
    val allowedWorkNamespaces: Set<String>? = null,
) {
    init { require(inputDigest.isNotBlank()) { "inputDigest must not be blank." } }
}

sealed interface CommitResult {
    data class Committed(
        val treeRevision: Long,
        val assignedSeqs: Map<StreamId, Long>,
        val receipt: OperationReceipt,
    ) : CommitResult
    data class Duplicate(val receipt: OperationReceipt) : CommitResult
    data class Conflict(val reason: String) : CommitResult
    data class StaleEpoch(val currentEpoch: Long) : CommitResult
    data object StoreBusy : CommitResult
    data class Corrupt(val reason: String) : CommitResult
}

sealed interface StageChunkResult {
    data class Staged(val objectId: ObjectId, val chunkIndex: Int, val byteCount: Int) : StageChunkResult
    data class StaleEpoch(val currentEpoch: Long) : StageChunkResult
    data class Conflict(val reason: String) : StageChunkResult
    data class Corrupt(val reason: String) : StageChunkResult
}

sealed interface DeleteTreeResult {
    data class Deleted(val treeId: TreeId) : DeleteTreeResult
    data object NotFound : DeleteTreeResult
    data class StaleEpoch(val currentEpoch: Long) : DeleteTreeResult
    data class Busy(val holderHint: String? = null) : DeleteTreeResult
}

/**
 * Storage-neutral persistence SPI for single-owner session trees, host streams, work queues, and stream-scoped objects.
 * Listing and read operations never acquire a [TreeLease].
 */
interface SessionStore {
    suspend fun createTree(request: CreateTreeRequest): CreateTreeResult
    suspend fun acquire(treeId: TreeId, holderHint: String? = null): AcquireResult
    suspend fun loadEvents(
        treeId: TreeId,
        streamId: StreamId,
        afterSeq: Long = 0L,
        turnId: TurnId? = null,
        limit: Int? = null,
    ): List<StoredEvent>
    suspend fun readEvent(treeId: TreeId, streamId: StreamId, seq: Long): StoredEvent?
    suspend fun listSessions(query: SessionQuery = SessionQuery()): SessionPage
    suspend fun getSummary(sessionId: SessionId, includeDeleted: Boolean = false): SessionSummaryRecord?
    suspend fun commit(treeId: TreeId, change: SessionChange): CommitResult
    suspend fun receipt(treeId: TreeId, operationId: OperationId): OperationReceipt?
    suspend fun stageObjectChunk(
        treeId: TreeId,
        authority: WriteAuthority,
        streamId: StreamId,
        objectId: ObjectId,
        chunkIndex: Int,
        data: ByteArray,
    ): StageChunkResult
    suspend fun readObject(treeId: TreeId, streamId: StreamId, objectId: ObjectId): ByteArray?
    suspend fun listPendingWork(treeId: TreeId, targetStreamId: StreamId? = null): List<WorkItem>
    suspend fun listWork(
        treeId: TreeId,
        targetStreamId: StreamId? = null,
        statuses: Set<WorkStatus> = setOf(WorkStatus.PENDING, WorkStatus.CLAIMED),
    ): List<WorkItem> = listPendingWork(treeId, targetStreamId).filter { it.status in statuses }
    suspend fun deleteTree(
        treeId: TreeId,
        authority: WriteAuthority? = null,
        deletedAtEpochMillis: Long = 0L,
    ): DeleteTreeResult
    suspend fun close()
}
