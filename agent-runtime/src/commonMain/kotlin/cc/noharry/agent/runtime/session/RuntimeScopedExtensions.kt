@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.session

import cc.noharry.agent.session.DurableWork
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.ExtensionDurability
import cc.noharry.agent.session.ExtensionPage
import cc.noharry.agent.session.ExtensionRecord
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.ScopedExtensions
import cc.noharry.agent.session.WorkMutation
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.PendingEvent
import cc.noharry.agent.store.StoredEvent
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.WorkChange
import cc.noharry.agent.store.WorkStatus
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.mapNotNull

/**
 * Namespace-scoped Ring-1 implementation of [ScopedExtensions] over [TreeCoordinator].
 *
 * Enforces physical stream disjointness (`ext:<name>`), explicit namespace authority across events,
 * streams, expectedHeads, work mutations, and namespaced operation IDs.
 */
internal class RuntimeScopedExtensions(
    private val coordinator: TreeCoordinator,
    private val allowedNamespaces: Set<String>,
    private val rootAuthority: Boolean = false,
) : ScopedExtensions {
    private val store get() = coordinator.store
    private val redactor get() = coordinator.redactor
    private val scopeKey: String = if (rootAuthority) "root" else allowedNamespaces.sorted().joinToString(",")

    init {
        require(rootAuthority || allowedNamespaces.isNotEmpty()) {
            "ScopedExtensions requires at least one explicit allowed namespace."
        }
        allowedNamespaces.forEach { ns ->
            require(ns.isNotBlank() && '.' !in ns && ':' !in ns && !ns.startsWith("v2")) {
                "Invalid allowed namespace '$ns'."
            }
        }
    }

    override suspend fun commit(treeId: TreeId, batch: ExtensionBatch): CommitResult {
        validateBatchAuthority(batch)
        return coordinator.withTree(treeId) { pin ->
            validateWorkOwnership(treeId, batch.work)?.let { return@withTree CommitResult.Conflict(it) }
            val now = coordinator.nowMillis()
            coordinator.commit(treeId, buildCommitRequest(batch, now, pin.epoch))
        }
    }

    override suspend fun read(treeId: TreeId, stream: ExtensionStream, afterSeq: Long, limit: Int): ExtensionPage {
        require(afterSeq >= 0L) { "afterSeq must not be negative." }
        requireStreamAllowed(stream)
        val capped = limit.coerceIn(1, MAX_PAGE_LIMIT)
        val raw = store.loadEvents(treeId, physicalStream(stream), afterSeq = afterSeq, limit = capped + 1)
        val hasMore = raw.size > capped
        val slice = if (hasMore) raw.take(capped) else raw
        val records = slice.mapNotNull { toExtensionRecord(stream, it) }
        return ExtensionPage(records, slice.lastOrNull()?.seq ?: afterSeq, hasMore)
    }

    override fun observe(treeId: TreeId, stream: ExtensionStream, afterSeq: Long): Flow<ExtensionRecord> {
        require(afterSeq >= 0L) { "afterSeq must not be negative." }
        requireStreamAllowed(stream)
        return coordinator.observeStream(treeId, physicalStream(stream), afterSeq)
            .mapNotNull { toExtensionRecord(stream, it) }
    }

    override suspend fun pendingWork(treeId: TreeId, targetStream: ExtensionStream?): List<DurableWork> =
        listWork(treeId, targetStream, setOf(WorkStatus.PENDING, WorkStatus.CLAIMED))

    override suspend fun listWork(
        treeId: TreeId,
        targetStream: ExtensionStream?,
        statuses: Set<WorkStatus>,
    ): List<DurableWork> {
        targetStream?.let(::requireStreamAllowed)
        val filter = targetStream?.let(::physicalStream)
        return store.listWork(treeId, filter, statuses).mapNotNull { item ->
            val stream = logicalStreamOf(item.targetStreamId) ?: return@mapNotNull null
            if (!isStreamAllowed(stream)) return@mapNotNull null
            DurableWork(
                deliveryId = item.deliveryId, targetStream = stream, kind = item.kind,
                payloadJson = item.payloadJson, status = item.status, claimToken = item.claimToken,
                claimedBy = item.claimedBy, createdAtEpochMillis = item.createdAtEpochMillis,
                updatedAtEpochMillis = item.updatedAtEpochMillis,
            )
        }
    }

    internal fun validateBatchAuthority(batch: ExtensionBatch) {
        batch.expectedHeads.keys.forEach(::requireStreamAllowed)
        for (ev in batch.events) {
            requireNamespaceAllowed(ev.namespace)
            requireStreamAllowed(ev.stream)
        }
        for (w in batch.work) {
            if (w is WorkMutation.Enqueue) requireStreamAllowed(w.targetStream)
        }
    }

    internal suspend fun validateWorkOwnership(treeId: TreeId, mutations: List<WorkMutation>): String? {
        if (rootAuthority) return null
        val enqueuedStreams = mutations.filterIsInstance<WorkMutation.Enqueue>().associate { it.deliveryId to it.targetStream }
        val nonEnqueues = mutations.filter { it !is WorkMutation.Enqueue }
        if (nonEnqueues.isEmpty()) return null
        val allExisting = store.listWork(treeId, null, ALL_WORK_STATUSES).associateBy { it.deliveryId }
        for (m in nonEnqueues) {
            val enqStream = enqueuedStreams[m.deliveryId]
            if (enqStream != null) {
                if (!isStreamAllowed(enqStream)) {
                    return "Work '${m.deliveryId.value}' belongs to stream '${enqStream.name}' outside scope '$scopeKey'."
                }
                continue
            }
            val existing = allExisting[m.deliveryId]
                ?: return "Work '${m.deliveryId.value}' does not exist in scope '$scopeKey'."
            val logical = logicalStreamOf(existing.targetStreamId)
            if (logical == null || !isStreamAllowed(logical)) {
                return "Work '${m.deliveryId.value}' belongs to stream '${existing.targetStreamId.value}' outside scope '$scopeKey'."
            }
        }
        return null
    }

    internal fun toPendingEvents(writes: List<ExtensionWrite>, now: Long): List<PendingEvent> =
        writes.map { w ->
            SessionEventCodec.encode(
                physicalStream(w.stream),
                KernelEvent.Extension(w.namespace, w.eventType, w.payloadJson),
                w.turnId, w.spanId, now, redactor,
            )
        }

    internal fun toWorkChanges(mutations: List<WorkMutation>, now: Long): List<WorkChange> =
        mutations.map { m ->
            when (m) {
                is WorkMutation.Enqueue -> WorkChange.Enqueue(
                    m.deliveryId, physicalStream(m.targetStream), m.kind,
                    redactor.redactJson(m.payloadJson, maskCredentialPatterns = false), now,
                )
                is WorkMutation.Claim -> WorkChange.Claim(
                    m.deliveryId, m.claimToken, m.claimedBy, now,
                    allowTakeover = m.takeover, expectedPreviousToken = m.expectedPreviousToken,
                )
                is WorkMutation.Consume -> WorkChange.Consume(m.deliveryId, m.claimToken, now)
                is WorkMutation.Complete -> WorkChange.Complete(m.deliveryId, m.claimToken, now)
                is WorkMutation.Cancel -> WorkChange.Cancel(m.deliveryId, m.reason, now)
            }
        }

    internal fun physicalExpectedHeads(expectedHeads: Map<ExtensionStream, Long>): Map<StreamId, Long> =
        expectedHeads.entries.associate { (k, v) -> physicalStream(k) to v }

    internal fun durabilityOf(durability: ExtensionDurability): DurabilityMode = when (durability) {
        ExtensionDurability.BUFFERED -> DurabilityMode.NO_SYNC
        ExtensionDurability.BARRIER -> DurabilityMode.BARRIER_SYNC
        ExtensionDurability.STRICT -> DurabilityMode.STRICT_SYNC
    }

    private fun buildCommitRequest(batch: ExtensionBatch, now: Long, epoch: Long): TreeCommitRequest =
        TreeCommitRequest(
            operationId = OperationId("ext:$scopeKey:${batch.operationId.value}"),
            inputDigest = canonicalBatchDigest(batch, includeOperationId = true),
            durability = durabilityOf(batch.durability),
            events = toPendingEvents(batch.events, now),
            work = toWorkChanges(batch.work, now),
            expectedHeads = physicalExpectedHeads(batch.expectedHeads),
            epoch = epoch,
            allowedWorkNamespaces = if (rootAuthority) null else allowedNamespaces,
        )

    private fun requireNamespaceAllowed(ns: String) {
        if (!rootAuthority && ns !in allowedNamespaces) {
            throw IllegalArgumentException("Extension namespace '$ns' is outside allowed scope $allowedNamespaces.")
        }
    }

    private fun requireStreamAllowed(stream: ExtensionStream) {
        if (!isStreamAllowed(stream)) {
            throw IllegalArgumentException("Extension stream '${stream.name}' is outside allowed scope $allowedNamespaces.")
        }
    }

    private fun isStreamAllowed(stream: ExtensionStream): Boolean =
        rootAuthority || stream.name in allowedNamespaces || stream.namespacePrefix in allowedNamespaces

    private fun toExtensionRecord(stream: ExtensionStream, ev: StoredEvent): ExtensionRecord? {
        if (!ev.type.startsWith(EventTypes.EXTENSION_PREFIX)) return null
        val rest = ev.type.removePrefix(EventTypes.EXTENSION_PREFIX)
        val dot = rest.indexOf('.')
        if (dot !in 1 until rest.lastIndex) return null
        val ns = rest.substring(0, dot)
        if (!rootAuthority && ns !in allowedNamespaces) return null
        return ExtensionRecord(
            stream = stream, seq = ev.seq, namespace = ns, eventType = rest.substring(dot + 1),
            payloadJson = ev.payloadJson, turnId = ev.turnId, spanId = ev.spanId,
            recordedAtEpochMillis = ev.recordedAtEpochMillis,
        )
    }

    companion object {
        internal const val EXT_STREAM_PREFIX: String = "ext:"
        internal const val MAX_PAGE_LIMIT: Int = 1_000
        private val ALL_WORK_STATUSES = WorkStatus.entries.toSet()

        internal fun physicalStream(stream: ExtensionStream): StreamId = StreamId("$EXT_STREAM_PREFIX${stream.name}")

        internal fun logicalStreamOf(streamId: StreamId): ExtensionStream? {
            if (!streamId.value.startsWith(EXT_STREAM_PREFIX)) return null
            val raw = streamId.value.removePrefix(EXT_STREAM_PREFIX)
            return runCatching { ExtensionStream(raw) }.getOrNull()
        }

        internal fun canonicalBatchDigest(batch: ExtensionBatch, includeOperationId: Boolean): String {
            val h = CanonicalHasher("ext-v1")
            if (includeOperationId) h.field("op", batch.operationId.value)
            h.field("dur", batch.durability.name)
            h.count("heads", batch.expectedHeads.size)
            batch.expectedHeads.entries.sortedBy { it.key.name }.forEach { (s, seq) ->
                h.field("hs", s.name); h.field("hv", seq.toString())
            }
            h.count("events", batch.events.size)
            batch.events.forEach { e ->
                h.field("es", e.stream.name); h.field("ens", e.namespace); h.field("et", e.eventType)
                h.field("ep", e.payloadJson); h.optField("etid", e.turnId?.value); h.optField("esid", e.spanId)
            }
            h.count("work", batch.work.size)
            batch.work.forEach { w -> mixWorkMutation(h, w) }
            return h.finish("ext")
        }

        private fun mixWorkMutation(h: CanonicalHasher, w: WorkMutation) {
            h.field("wid", w.deliveryId.value)
            when (w) {
                is WorkMutation.Enqueue -> {
                    h.field("wk", "enq"); h.field("ws", w.targetStream.name)
                    h.field("wkind", w.kind); h.field("wp", w.payloadJson)
                }
                is WorkMutation.Claim -> {
                    h.field("wk", "clm"); h.field("wt", w.claimToken); h.field("wb", w.claimedBy)
                    h.field("wto", w.takeover.toString()); h.optField("wprev", w.expectedPreviousToken)
                }
                is WorkMutation.Consume -> { h.field("wk", "con"); h.field("wt", w.claimToken) }
                is WorkMutation.Complete -> { h.field("wk", "cmp"); h.optField("wt", w.claimToken) }
                is WorkMutation.Cancel -> { h.field("wk", "can"); h.optField("wr", w.reason) }
            }
        }
    }
}

/** Deterministic canonical length-and-tag-prefixed hasher preventing unlabeled null/field collisions. */
internal class CanonicalHasher(versionTag: String) {
    private var h1 = 0xcbf29ce484222325uL
    private var h2 = 0x84222325cbf29ce4uL

    init { raw(versionTag) }

    fun field(tag: String, value: String) { raw(tag); raw("=1:"); raw(value.length.toString()); raw(":"); raw(value) }
    fun optField(tag: String, value: String?) { if (value == null) { raw(tag); raw("=0") } else field(tag, value) }
    fun count(tag: String, n: Int) { raw(tag); raw("#"); raw(n.toString()) }

    fun finish(prefix: String): String =
        "$prefix:${h1.toString(16).padStart(16, '0')}${h2.toString(16).padStart(16, '0')}"

    private fun raw(s: String) {
        for (c in s) {
            h1 = (h1 xor c.code.toULong()) * 0x100000001b3uL
            h2 = (h2 * 0x100000001b3uL) xor c.code.toULong()
        }
        h1 = (h1 xor 0x1fuL) * 0x100000001b3uL
    }
}
