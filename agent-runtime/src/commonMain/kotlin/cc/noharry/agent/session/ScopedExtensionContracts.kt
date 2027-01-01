@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.session

import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.WorkStatus
import kotlinx.coroutines.flow.Flow

/** Validated logical extension stream name (physically isolated under the `ext:` stream prefix). */
@ExperimentalAgentRuntimeApi
data class ExtensionStream(val name: String) {
    init {
        require(name.isNotBlank()) { "ExtensionStream name must not be blank." }
        require(!name.contains(':')) { "ExtensionStream '$name' must not contain ':'." }
        require(name != "session" && !name.startsWith("v2")) {
            "ExtensionStream '$name' uses a reserved kernel stream name."
        }
    }

    internal val namespacePrefix: String get() = name.substringBefore('.')
}

/** One namespaced Ring-2 event written inside an [ExtensionBatch]. */
@ExperimentalAgentRuntimeApi
data class ExtensionWrite(
    val stream: ExtensionStream,
    val namespace: String,
    val eventType: String,
    val payloadJson: String,
    val turnId: TurnId? = null,
    val spanId: String? = null,
) {
    init {
        require(namespace.isNotBlank() && '.' !in namespace && !namespace.startsWith("v2")) {
            "Invalid extension namespace '$namespace'."
        }
        require(eventType.isNotBlank()) { "ExtensionWrite eventType must not be blank." }
        require(payloadJson.isNotBlank()) { "ExtensionWrite payloadJson must not be blank." }
    }
}

/** Typed durable work-queue mutation included atomically in an [ExtensionBatch]. */
@ExperimentalAgentRuntimeApi
sealed interface WorkMutation {
    val deliveryId: DeliveryId

    data class Enqueue(
        override val deliveryId: DeliveryId,
        val targetStream: ExtensionStream,
        val kind: String,
        val payloadJson: String,
    ) : WorkMutation {
        init { require(kind.isNotBlank()) { "WorkMutation.Enqueue kind must not be blank." } }
    }

    data class Claim(
        override val deliveryId: DeliveryId,
        val claimToken: String,
        val claimedBy: String,
        val takeover: Boolean = false,
        val expectedPreviousToken: String? = null,
    ) : WorkMutation {
        init {
            require(claimToken.isNotBlank()) { "WorkMutation.Claim claimToken must not be blank." }
            require(claimedBy.isNotBlank()) { "WorkMutation.Claim claimedBy must not be blank." }
            require(expectedPreviousToken == null || expectedPreviousToken.isNotBlank()) {
                "WorkMutation.Claim expectedPreviousToken must not be blank."
            }
            require(!expectedPreviousToken.isNullOrBlank().not() || takeover) {
                "WorkMutation.Claim expectedPreviousToken requires takeover=true."
            }
        }
    }

    data class Consume(
        override val deliveryId: DeliveryId,
        val claimToken: String,
    ) : WorkMutation {
        init { require(claimToken.isNotBlank()) { "WorkMutation.Consume claimToken must not be blank." } }
    }

    data class Complete(
        override val deliveryId: DeliveryId,
        val claimToken: String? = null,
    ) : WorkMutation

    data class Cancel(
        override val deliveryId: DeliveryId,
        val reason: String? = null,
    ) : WorkMutation
}

/** Multi-stream atomic extension transaction committed through Ring-1's single-writer tree actor. */
@ExperimentalAgentRuntimeApi
data class ExtensionBatch(
    val operationId: OperationId,
    val expectedHeads: Map<ExtensionStream, Long> = emptyMap(),
    val events: List<ExtensionWrite> = emptyList(),
    val work: List<WorkMutation> = emptyList(),
    val durability: ExtensionDurability = ExtensionDurability.BARRIER,
) {
    init {
        require(expectedHeads.values.all { it >= 0L }) { "expectedHeads must not contain negative sequence numbers." }
    }
}

/** Persisted extension event read or observed via [ScopedExtensions]. */
@ExperimentalAgentRuntimeApi
data class ExtensionRecord(
    val stream: ExtensionStream,
    val seq: Long,
    val namespace: String,
    val eventType: String,
    val payloadJson: String,
    val turnId: TurnId? = null,
    val spanId: String? = null,
    val recordedAtEpochMillis: Long = 0L,
)

/** One paginated slice of committed [ExtensionRecord]s on an [ExtensionStream]. */
@ExperimentalAgentRuntimeApi
data class ExtensionPage(
    val records: List<ExtensionRecord>,
    val headSeq: Long,
    val hasMore: Boolean,
)

/** Read view of one durable work item projected from a tree's work queue. */
@ExperimentalAgentRuntimeApi
data class DurableWork(
    val deliveryId: DeliveryId,
    val targetStream: ExtensionStream,
    val kind: String,
    val payloadJson: String,
    val status: WorkStatus,
    val claimToken: String? = null,
    val claimedBy: String? = null,
    val createdAtEpochMillis: Long = 0L,
    val updatedAtEpochMillis: Long = 0L,
)

/** Kernel-minted invocation identity delivered to [cc.noharry.agent.spi.ToolProvider.callTool]. */
@ExperimentalAgentRuntimeApi
data class InvocationRef(
    val sessionId: SessionId,
    val turnId: TurnId,
    val spanId: String,
    val callId: String,
    val providerId: String,
    val round: Int = 1,
    val operationId: String = "",
) {
    init {
        require(spanId.isNotBlank()) { "InvocationRef spanId must not be blank." }
        require(callId.isNotBlank()) { "InvocationRef callId must not be blank." }
        require(providerId.isNotBlank()) { "InvocationRef providerId must not be blank." }
        require(round >= 1) { "InvocationRef round must be >= 1." }
    }
}

/**
 * Verified consumption proof attached to a trusted first-party mutating tool result so Ring-1 commits
 * the matching `ToolResult`, durable work consumption, and kernel-attributed extension ACK events atomically.
 */
@ExperimentalAgentRuntimeApi
data class ConsumptionReceipt(
    val deliveryId: DeliveryId,
    val claimToken: String,
    val invocation: InvocationRef,
    val completeWork: Boolean = true,
    val ackEvents: List<ExtensionWrite> = emptyList(),
) {
    init {
        require(claimToken.isNotBlank()) { "ConsumptionReceipt claimToken must not be blank." }
    }
}

/** Namespace-scoped Ring-1 durable extension and work-queue surface for Ring-2 capabilities and plugins. */
@ExperimentalAgentRuntimeApi
interface ScopedExtensions {
    suspend fun commit(treeId: TreeId, batch: ExtensionBatch): CommitResult

    suspend fun read(
        treeId: TreeId,
        stream: ExtensionStream,
        afterSeq: Long = 0L,
        limit: Int = 200,
    ): ExtensionPage

    fun observe(
        treeId: TreeId,
        stream: ExtensionStream,
        afterSeq: Long = 0L,
    ): Flow<ExtensionRecord>

    suspend fun pendingWork(
        treeId: TreeId,
        targetStream: ExtensionStream? = null,
    ): List<DurableWork>

    suspend fun listWork(
        treeId: TreeId,
        targetStream: ExtensionStream? = null,
        statuses: Set<WorkStatus> = setOf(WorkStatus.PENDING, WorkStatus.CLAIMED),
    ): List<DurableWork> = pendingWork(treeId, targetStream).filter { it.status in statuses }
}
