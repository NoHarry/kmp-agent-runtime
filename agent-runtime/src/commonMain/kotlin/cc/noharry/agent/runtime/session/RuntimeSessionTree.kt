@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.session

import cc.noharry.agent.session.AgentSession
import cc.noharry.agent.session.ChildCreation
import cc.noharry.agent.session.ChildIdentity
import cc.noharry.agent.session.ChildPage
import cc.noharry.agent.session.CloseResult
import cc.noharry.agent.session.CreateChildRequest
import cc.noharry.agent.session.ExecutionLimits
import cc.noharry.agent.session.ExtensionBatch
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionLifecycle
import cc.noharry.agent.session.SessionNode
import cc.noharry.agent.session.SessionTree
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.NewSessionSummary
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.SessionQuery as StoreSessionQuery
import cc.noharry.agent.store.SessionSummaryRecord
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.SummaryPatch
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext

/** Domain-agnostic Ring-1 implementation of [SessionTree] with linearizable lifecycle barriers. */
internal class RuntimeSessionTree(
    private val coordinator: TreeCoordinator,
    private val directory: SessionDirectory,
    private val extensions: RuntimeScopedExtensions,
    private val lifecycle: TreeLifecycleCoordinator,
    private val limits: ExecutionLimits,
    private val sessionFactory: (SessionId, TreeId) -> AgentSession,
    private val interruptSession: suspend (SessionId, String) -> Unit,
) : SessionTree {
    private val store get() = coordinator.store
    private val redactor get() = coordinator.redactor

    override suspend fun inspect(sessionId: SessionId): SessionNode {
        directory.requireUserSessionId(sessionId)
        val record = store.getSummary(sessionId, includeDeleted = true)
            ?: throw NoSuchElementException("Session '${sessionId.value}' does not exist.")
        return toSessionNode(record)
    }

    override suspend fun createChild(request: CreateChildRequest): ChildCreation {
        request.options.sessionId?.let(directory::requireUserSessionId)
        request.options.alias?.let(directory::requireUserAlias)
        val parent = directory.resolveSummaryRecord(request.parentId)
        val childDepth = directory.depthOf(request.parentId) + 1
        require(childDepth <= limits.maxDepth) {
            "Child depth $childDepth exceeds configured maxDepth=${limits.maxDepth}."
        }
        val childId = request.options.sessionId ?: deterministicChildId(request.parentId, request.operationId)
        val identity = ChildIdentity(childId, parent.treeId, request.parentId, childDepth)
        val batch = request.contribution?.build(identity)
        batch?.let(extensions::validateBatchAuthority)
        return lifecycle.withTreeLock(parent.treeId) {
            commitChildCreationLocked(parent, request, identity, batch)
        }
    }

    override suspend fun listChildren(
        parentId: SessionId,
        includeClosed: Boolean,
        cursor: String?,
        limit: Int,
    ): ChildPage {
        directory.resolveSummaryRecord(parentId)
        val page = store.listSessions(
            StoreSessionQuery(
                parentSessionId = parentId, includeSubagents = true, includeDeleted = false,
                cursor = cursor, limit = limit.coerceIn(1, RuntimeScopedExtensions.MAX_PAGE_LIMIT),
            ),
        )
        val nodes = page.items.map { toSessionNode(it) }.let { list ->
            if (includeClosed) list else list.filter { it.lifecycle == SessionLifecycle.ACTIVE }
        }
        return ChildPage(nodes, page.nextCursor)
    }

    override suspend fun closeSubtree(rootId: SessionId, reason: String): CloseResult {
        val root = directory.resolveSummaryRecord(rootId)
        val (closedIds, allSubtreeIds) = lifecycle.withTreeLock(root.treeId) {
            val subtree = collectSubtree(root.treeId, rootId)
            val closed = commitSubtreeClosureLocked(root.treeId, rootId, subtree, reason)
            closed to subtree.map { it.sessionId }
        }
        // Interrupt and drain any turns admitted prior to closure strictly outside the lifecycle lock.
        withContext(NonCancellable) {
            for (sid in allSubtreeIds.asReversed()) interruptSession(sid, reason)
        }
        return CloseResult(closedIds, alreadyClosed = closedIds.isEmpty())
    }

    internal suspend fun collectSubtree(treeId: TreeId, rootId: SessionId): List<SessionSummaryRecord> {
        val byParent = linkedMapOf<SessionId?, MutableList<SessionSummaryRecord>>()
        val byId = linkedMapOf<SessionId, SessionSummaryRecord>()
        var cursor: String? = null
        do {
            val page = store.listSessions(StoreSessionQuery(treeId = treeId, includeSubagents = true, cursor = cursor, limit = 200))
            if (page.partial) throw IllegalStateException("Session catalog is partial; cannot safely enumerate subtree '${rootId.value}'.")
            for (rec in page.items) {
                byId[rec.sessionId] = rec
                byParent.getOrPut(rec.parentSessionId) { mutableListOf() }.add(rec)
            }
            cursor = page.nextCursor
        } while (cursor != null)
        return bfsSubtree(rootId, byId, byParent)
    }

    private fun bfsSubtree(
        rootId: SessionId,
        byId: Map<SessionId, SessionSummaryRecord>,
        byParent: Map<SessionId?, List<SessionSummaryRecord>>,
    ): List<SessionSummaryRecord> {
        val result = mutableListOf<SessionSummaryRecord>()
        val queue = ArrayDeque<SessionId>()
        val visited = hashSetOf<SessionId>()
        if (rootId in byId) { queue.addLast(rootId); visited += rootId }
        while (queue.isNotEmpty()) {
            val cur = queue.removeFirst()
            byId[cur]?.let(result::add)
            for (child in byParent[cur].orEmpty()) {
                if (visited.add(child.sessionId)) queue.addLast(child.sessionId)
            }
        }
        return result
    }

    private suspend fun commitChildCreationLocked(
        parent: SessionSummaryRecord,
        request: CreateChildRequest,
        identity: ChildIdentity,
        batch: ExtensionBatch?,
    ): ChildCreation = coordinator.withTree(parent.treeId) { pin ->
        if (lifecycle.isAncestorOrSelfClosed(parent.treeId, request.parentId)) {
            throw IllegalStateException("Cannot create child under closed session or subtree '${request.parentId.value}'.")
        }
        val now = coordinator.nowMillis()
        val req = buildCreateChildCommit(parent, request, identity, batch, now, pin.epoch)
        val duplicate = when (val res = coordinator.commit(parent.treeId, req)) {
            is CommitResult.Committed -> false
            is CommitResult.Duplicate -> true
            is CommitResult.Conflict -> throw IllegalStateException("createChild conflict (${identity.sessionId.value}): ${res.reason}")
            else -> throw IllegalStateException("createChild failed (${identity.sessionId.value}): $res")
        }
        ChildCreation(inspect(identity.sessionId), sessionFactory(identity.sessionId, parent.treeId), duplicate = duplicate)
    }

    private fun buildCreateChildCommit(
        parent: SessionSummaryRecord,
        request: CreateChildRequest,
        identity: ChildIdentity,
        batch: ExtensionBatch?,
        now: Long,
        epoch: Long,
    ): TreeCommitRequest {
        val opts = request.options
        val workspace = opts.workspaceId ?: parent.workspaceId
        val genesis = KernelEvent.SessionCreated(
            parentSessionId = identity.parentId, title = opts.title, workspaceId = workspace, scene = opts.scene,
            approvalPolicy = opts.approvalPolicy, instructions = opts.instructions?.let(redactor::redactModelPayload),
            model = opts.model,
        )
        val childEv = SessionEventCodec.encode(StreamId.forSession(identity.sessionId), genesis, recordedAtEpochMillis = now, redactor = redactor)
        val extEvents = batch?.let { extensions.toPendingEvents(it.events, now) }.orEmpty()
        val work = batch?.let { extensions.toWorkChanges(it.work, now) }.orEmpty()
        val expectedHeads = batch?.let { extensions.physicalExpectedHeads(it.expectedHeads) }.orEmpty()
        val patch = SummaryPatch(
            sessionId = identity.parentId, updatedAtEpochMillis = now,
            createdSessions = listOf(
                NewSessionSummary(
                    sessionId = identity.sessionId, parentSessionId = identity.parentId, alias = opts.alias,
                    workspaceId = workspace, title = opts.title?.let(redactor::redactModelPayload),
                    userTitleSet = opts.title != null, createdAtEpochMillis = now,
                ),
            ),
        )
        return TreeCommitRequest(
            operationId = OperationId("k:create-child:${request.parentId.value}:${request.operationId.value}"),
            inputDigest = childCreationDigest(request, identity, batch),
            durability = DurabilityMode.BARRIER_SYNC, events = listOf(childEv) + extEvents,
            work = work, summaryPatch = patch, expectedHeads = expectedHeads, epoch = epoch,
        )
    }

    private suspend fun commitSubtreeClosureLocked(
        treeId: TreeId,
        rootId: SessionId,
        subtree: List<SessionSummaryRecord>,
        reason: String,
    ): List<SessionId> = coordinator.withTree(treeId) { pin ->
        val openNodes = subtree.filter { !lifecycle.isSessionClosed(treeId, it.sessionId) }.sortedBy { it.sessionId.value }
        if (openNodes.isEmpty()) return@withTree emptyList()
        val now = coordinator.nowMillis()
        val redactedReason = redactor.redactModelPayload(reason)
        val events = openNodes.map { rec ->
            SessionEventCodec.encode(
                StreamId.forSession(rec.sessionId), KernelEvent.SessionClosed(redactedReason),
                recordedAtEpochMillis = now, redactor = redactor,
            )
        }
        val digest = CanonicalHasher("close-v1").apply {
            field("root", rootId.value); count("n", openNodes.size)
            openNodes.forEach { field("sid", it.sessionId.value) }
        }.finish("cls")
        val opId = OperationId("k:close-subtree:${rootId.value}:${digest.removePrefix("cls:")}")
        val res = coordinator.commit(treeId, TreeCommitRequest(opId, digest, DurabilityMode.BARRIER_SYNC, events = events, epoch = pin.epoch))
        if (res !is CommitResult.Committed && res !is CommitResult.Duplicate) {
            throw IllegalStateException("closeSubtree failed for '${rootId.value}': $res")
        }
        openNodes.map { it.sessionId }
    }

    private suspend fun toSessionNode(rec: SessionSummaryRecord): SessionNode {
        val state = when {
            rec.deleted -> SessionLifecycle.DELETED
            lifecycle.isSessionClosed(rec.treeId, rec.sessionId) -> SessionLifecycle.CLOSED
            else -> SessionLifecycle.ACTIVE
        }
        return SessionNode(
            sessionId = rec.sessionId, treeId = rec.treeId, parentId = rec.parentSessionId,
            depth = directory.depthOf(rec.sessionId), workspaceId = rec.workspaceId,
            title = rec.title?.let(redactor::redactHostView), lifecycle = state,
            createdAtEpochMillis = rec.createdAtEpochMillis, updatedAtEpochMillis = rec.updatedAtEpochMillis,
        )
    }

    companion object {
        internal fun deterministicChildId(parentId: SessionId, operationId: OperationId): SessionId {
            val hex = CanonicalHasher("cid-v1").apply {
                field("parent", parentId.value); field("op", operationId.value)
            }.finish("c").removePrefix("c:").take(16)
            return SessionId("c-$hex")
        }

        private fun childCreationDigest(request: CreateChildRequest, id: ChildIdentity, batch: ExtensionBatch?): String {
            val h = CanonicalHasher("child-v1")
            h.field("op", request.operationId.value); h.field("parent", request.parentId.value); h.field("child", id.sessionId.value)
            h.optField("alias", request.options.alias); h.optField("ws", request.options.workspaceId)
            h.optField("title", request.options.title); h.optField("scene", request.options.scene)
            h.optField("instr", request.options.instructions); h.optField("ap", request.options.approvalPolicy?.name)
            h.optField("mp", request.options.model?.providerId); h.optField("mm", request.options.model?.modelId)
            h.optField("mv", request.options.model?.variant)
            val resets = request.options.reset.map { it.name }.sorted()
            h.count("reset", resets.size); resets.forEach { h.field("r", it) }
            h.optField("batch", batch?.let { RuntimeScopedExtensions.canonicalBatchDigest(it, includeOperationId = false) })
            return h.finish("child")
        }
    }
}
