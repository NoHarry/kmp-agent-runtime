@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.session

import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.TreeId

/** Durable lifecycle state of a node inside a Ring-1 [SessionTree]. */
@ExperimentalAgentRuntimeApi
enum class SessionLifecycle { ACTIVE, CLOSED, DELETED }

/** Immutable point-in-time structural view of one session node in a tree. */
@ExperimentalAgentRuntimeApi
data class SessionNode(
    val sessionId: SessionId,
    val treeId: TreeId,
    val parentId: SessionId?,
    val depth: Int,
    val workspaceId: String? = null,
    val title: String? = null,
    val lifecycle: SessionLifecycle = SessionLifecycle.ACTIVE,
    val createdAtEpochMillis: Long = 0L,
    val updatedAtEpochMillis: Long = 0L,
) {
    init { require(depth >= 0) { "SessionNode depth must not be negative." } }
}

/** Opaque kernel-allocated identity passed to [ChildContribution] during atomic child creation. */
@ExperimentalAgentRuntimeApi
data class ChildIdentity(
    val sessionId: SessionId,
    val treeId: TreeId,
    val parentId: SessionId,
    val depth: Int,
) {
    init { require(depth >= 1) { "ChildIdentity depth must be >= 1." } }
}

/**
 * Pure, non-suspending builder allowing Ring-2 orchestrators to attach domain extension events and
 * durable work items inside the exact same Ring-1 `TreeCommit` that creates the child session.
 */
@ExperimentalAgentRuntimeApi
fun interface ChildContribution {
    fun build(child: ChildIdentity): ExtensionBatch
}

/** Idempotent request to atomically create a durable child session under [parentId]. */
@ExperimentalAgentRuntimeApi
data class CreateChildRequest(
    val operationId: OperationId,
    val parentId: SessionId,
    val options: SessionOptions = SessionOptions(),
    val contribution: ChildContribution? = null,
)

/** Outcome of an atomic [SessionTree.createChild] call. */
@ExperimentalAgentRuntimeApi
data class ChildCreation(
    val node: SessionNode,
    val session: AgentSession,
    val duplicate: Boolean = false,
)

/** Paginated list of direct child [SessionNode]s under a parent session. */
@ExperimentalAgentRuntimeApi
data class ChildPage(
    val items: List<SessionNode>,
    val nextCursor: String? = null,
)

/** Durable closure receipt returned by [SessionTree.closeSubtree]. */
@ExperimentalAgentRuntimeApi
data class CloseResult(
    val closedSessionIds: List<SessionId>,
    val alreadyClosed: Boolean = false,
)

/**
 * Domain-agnostic Ring-1 session tree primitive.
 *
 * Manages opaque parent/child identities, atomic child+extension creation, pagination, and durable
 * subtree closure without understanding Subagent, Swarm, Assignment, or Board concepts.
 */
@ExperimentalAgentRuntimeApi
interface SessionTree {
    suspend fun inspect(sessionId: SessionId): SessionNode

    suspend fun createChild(request: CreateChildRequest): ChildCreation

    suspend fun listChildren(
        parentId: SessionId,
        includeClosed: Boolean = true,
        cursor: String? = null,
        limit: Int = SessionQuery.DEFAULT_LIMIT,
    ): ChildPage

    suspend fun closeSubtree(
        rootId: SessionId,
        reason: String = "Closed",
    ): CloseResult
}
