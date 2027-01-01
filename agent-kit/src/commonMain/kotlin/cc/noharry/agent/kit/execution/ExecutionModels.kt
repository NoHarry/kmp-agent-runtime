@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.execution

import cc.noharry.agent.Usage
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.subagent.AgentProfilePolicy
import cc.noharry.agent.session.CompletionOrigin
import cc.noharry.agent.session.ConsumptionReceipt
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.ExtensionWrite
import cc.noharry.agent.session.InvocationRef
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.TreeId
import kotlinx.serialization.Serializable

/** Namespaces, stream names, and durable event types for the Ring-2 unified child execution substrate. */
@ExperimentalAgentRuntimeApi
object ExecutionNamespaces {
    const val EXECUTION: String = "execution"
    val STREAM: ExtensionStream = ExtensionStream(EXECUTION)
    const val EVENT_ASSIGNMENT_CREATED: String = "assignment.created"
    const val EVENT_ATTEMPT_STARTED: String = "attempt.started"
    const val EVENT_EXPLICIT_REPORT: String = "attempt.explicit_report"
    const val EVENT_ASSIGNMENT_SETTLED: String = "assignment.settled"
    const val EVENT_ASSIGNMENT_CONSUMED: String = "assignment.consumed"
    const val EVENT_ASSIGNMENT_CANCELLED: String = "assignment.cancelled"
    const val WORK_KIND_RESULT: String = "assignment_result"

    fun deliveryStreamFor(namespace: String): ExtensionStream = ExtensionStream("$namespace.delivery")
}

/** Product-level execution lifetime mode over the unified Ring-2 substrate. */
@ExperimentalAgentRuntimeApi
@Serializable
enum class ExecutionMode { ONE_SHOT, PERSISTENT }

/** Durable lifecycle state of one delegated assignment. */
@ExperimentalAgentRuntimeApi
@Serializable
enum class AssignmentState { CREATED, RUNNING, SETTLED, CONSUMED, CANCELLED }

/** Explicit, honest terminal classification for one settled assignment attempt. */
@ExperimentalAgentRuntimeApi
@Serializable
enum class AssignmentResultStatus { SUCCEEDED, FAILED, INTERRUPTED, CANCELLED, MISSING_RESULT }

/** Serializable token usage summary persisted inside [AssignmentResult]. */
@ExperimentalAgentRuntimeApi
@Serializable
data class AssignmentUsage(
    val inputTokens: Int = 0,
    val outputTokens: Int = 0,
    val reasoningTokens: Int = 0,
    val cacheReadTokens: Int = 0,
    val cacheWriteTokens: Int = 0,
) {
    fun toUsage(): Usage = Usage(inputTokens, outputTokens, reasoningTokens, cacheReadTokens, cacheWriteTokens)

    companion object {
        fun from(usage: Usage?): AssignmentUsage? =
            usage?.let { AssignmentUsage(it.inputTokens, it.outputTokens, it.reasoningTokens, it.cacheReadTokens, it.cacheWriteTokens) }
    }
}

/** Durable authoritative result of one child attempt (never drops `TurnResult.finalResponse`). */
@ExperimentalAgentRuntimeApi
@Serializable
data class AssignmentResult(
    val assignmentId: String,
    val attemptId: String,
    val childSessionId: String,
    val turnId: String? = null,
    val status: AssignmentResultStatus,
    val summary: String = "",
    val finalResponse: String = "",
    val completionOrigin: String = CompletionOrigin.MODEL_FINAL.name,
    val errorCode: String? = null,
    val errorMessage: String? = null,
    val usage: AssignmentUsage? = null,
    val boardMessageSeq: Long? = null,
    val missingResultReason: String? = null,
    val settledAtEpochMillis: Long = 0L,
) {
    /** Best human/model-readable output preferring explicit summary, then full `finalResponse`, then error/missing reason. */
    fun effectiveOutput(): String = when {
        summary.isNotBlank() -> summary
        finalResponse.isNotBlank() -> finalResponse
        !errorMessage.isNullOrBlank() -> errorMessage
        !missingResultReason.isNullOrBlank() -> missingResultReason
        else -> ""
    }
}

/** Projected durable record for one child execution assignment (unified for One-shot & Swarm). */
@ExperimentalAgentRuntimeApi
@Serializable
data class AssignmentRecord(
    val assignmentId: String,
    val treeId: String,
    val parentSessionId: String,
    val childSessionId: String,
    val mode: ExecutionMode,
    val handle: String,
    val displayName: String,
    val preset: AgentPreset,
    val label: String? = null,
    val workspaceId: String? = null,
    val brief: String = "",
    val initialPrompt: String = brief,
    val deliveryNamespace: String = ExecutionNamespaces.EXECUTION,
    val state: AssignmentState = AssignmentState.CREATED,
    val attemptCount: Int = 0,
    val activeAttemptId: String? = null,
    val activeRequestId: String? = null,
    val latestResult: AssignmentResult? = null,
    val deliveryId: String? = null,
    val consumedByTurnId: String? = null,
    val policyJson: String? = null,
    val authorizationJson: String? = null,
    val originOperationId: String? = null,
    val specFingerprint: String? = null,
    val explicitReportAttemptId: String? = null,
    val explicitReportSummary: String? = null,
    val explicitReportBoardSeq: Long? = null,
    val unconsumedResults: Map<String, AssignmentResult> = emptyMap(),
    val usedRequestIds: Map<String, String> = emptyMap(),
    val settledAttemptIds: Set<String> = emptySet(),
    val settledTurnIds: Set<String> = emptySet(),
    val cancelReason: String? = null,
    val createdAtEpochMillis: Long = 0L,
    val updatedAtEpochMillis: Long = 0L,
    val legacyMigrated: Boolean = false,
) {
    val isActive: Boolean get() = state == AssignmentState.CREATED || state == AssignmentState.RUNNING
    val isSettledUnconsumed: Boolean get() = state == AssignmentState.SETTLED && latestResult != null
}

/** Specification for launching a new child assignment over [ChildExecutionService]. */
@ExperimentalAgentRuntimeApi
data class AssignmentSpec(
    val operationId: OperationId,
    val parentSessionId: SessionId,
    val mode: ExecutionMode,
    val displayName: String,
    val preferredHandle: String? = null,
    val preset: AgentPreset = AgentPreset.WORKER,
    val brief: String,
    val initialPrompt: String = brief,
    val label: String? = null,
    val workspaceId: String? = null,
    val sessionOptions: SessionOptions = SessionOptions(),
    val policy: AgentProfilePolicy? = null,
    val authorizationJson: String? = null,
    val deliveryNamespace: String = ExecutionNamespaces.EXECUTION,
    val autoLaunch: Boolean = true,
    val initialRequestId: String? = null,
    val parentTurnId: TurnId? = null,
) {
    init {
        require(displayName.isNotBlank()) { "Assignment displayName must not be blank." }
        require(brief.isNotBlank()) { "Assignment brief must not be blank." }
        require(deliveryNamespace.isNotBlank() && '.' !in deliveryNamespace && ':' !in deliveryNamespace) {
            "Invalid deliveryNamespace '$deliveryNamespace'."
        }
    }
}

/** Claimed delivery handle ready to attach as a verified Ring-1 [ConsumptionReceipt] on a parent tool result. */
@ExperimentalAgentRuntimeApi
data class DeliveryClaim(
    val assignmentId: String,
    val deliveryId: DeliveryId,
    val claimToken: String,
    val deliveryNamespace: String,
    val ackStream: ExtensionStream,
    val ackPayloadJson: String,
) {
    fun toConsumptionReceipt(invocation: InvocationRef, completeWork: Boolean = true): ConsumptionReceipt =
        ConsumptionReceipt(
            deliveryId = deliveryId,
            claimToken = claimToken,
            invocation = invocation,
            completeWork = completeWork,
            ackEvents = listOf(
                ExtensionWrite(
                    stream = ackStream,
                    namespace = deliveryNamespace,
                    eventType = ExecutionNamespaces.EVENT_ASSIGNMENT_CONSUMED,
                    payloadJson = ackPayloadJson,
                ),
            ),
        )
}

/** Typed outcome of claiming a settled assignment delivery for atomic Ring-1 receipt consumption. */
@ExperimentalAgentRuntimeApi
sealed interface DeliveryClaimOutcome {
    data class Claimed(val claim: DeliveryClaim) : DeliveryClaimOutcome
    data object NoPendingDelivery : DeliveryClaimOutcome
    data class Failed(val code: String, val reason: String) : DeliveryClaimOutcome
}

/** Context supplied to [ChildExecutionBindingFactory] on every initial launch, follow-up attempt, or crash recovery. */
@ExperimentalAgentRuntimeApi
data class ChildBindingRequest(
    val treeId: TreeId,
    val assignment: AssignmentRecord,
    val attemptId: String,
    val requestId: String,
    val policy: AgentProfilePolicy,
    val parentTurnId: TurnId? = null,
)

/** Host/plugin seam building per-attempt [TurnExecutionBinding] for child executions. */
@ExperimentalAgentRuntimeApi
fun interface ChildExecutionBindingFactory {
    suspend fun buildBinding(request: ChildBindingRequest): TurnExecutionBinding?
}

/** Optional observer receiving live assignment lifecycle and result delivery updates. */
@ExperimentalAgentRuntimeApi
interface ExecutionEventListener {
    suspend fun onAssignmentUpdated(treeId: TreeId, record: AssignmentRecord) {}
    suspend fun onResultSettled(treeId: TreeId, record: AssignmentRecord, result: AssignmentResult) {}
}

/** Configuration for [ChildExecutionService]. */
@ExperimentalAgentRuntimeApi
data class ExecutionConfig(
    val maxDepth: Int = AgentProfilePolicy.MAX_SPAWN_DEPTH_HARD_CAP,
    val maxConcurrentChildren: Int = 6,
    val allowedDeliveryNamespaces: Set<String> = setOf(ExecutionNamespaces.EXECUTION, "subagent", "swarm"),
) {
    init {
        require(maxDepth in 0..AgentProfilePolicy.MAX_SPAWN_DEPTH_HARD_CAP) { "Invalid maxDepth=$maxDepth." }
        require(maxConcurrentChildren >= 1) { "maxConcurrentChildren must be >= 1." }
    }
}

/**
 * Deterministic canonical `@handle` normalizer separating `MemberId / Handle / DisplayName`.
 * Never rejects a model for friendly labels like `"Architecture & Structure Specialist"`.
 */
@ExperimentalAgentRuntimeApi
object HandleNormalizer {
    private val RESERVED = setOf("all", "coordinator", "lead", "root", "main", "parent")
    private const val MAX_LEN = 32

    fun isReserved(raw: String): Boolean = raw.trim().lowercase() in RESERVED

    fun normalize(raw: String, existingHandles: Set<String> = emptySet(), fallbackPrefix: String = "worker"): String {
        val sb = StringBuilder()
        var lastDash = false
        for (ch in raw.trim().lowercase()) {
            when {
                ch in 'a'..'z' || ch in '0'..'9' -> { sb.append(ch); lastDash = false }
                ch == '_' -> { if (sb.isNotEmpty() && !lastDash) { sb.append('_'); lastDash = true } }
                else -> { if (sb.isNotEmpty() && !lastDash) { sb.append('-'); lastDash = true } }
            }
            if (sb.length >= MAX_LEN) break
        }
        var base = sb.toString().trim('-', '_')
        if (base.isEmpty() || base[0] !in 'a'..'z' && base[0] !in '0'..'9') base = fallbackPrefix
        if (base in RESERVED) base = "${base}-agent"
        base = base.take(MAX_LEN).trimEnd('-', '_').ifEmpty { fallbackPrefix }
        val taken = existingHandles.mapTo(hashSetOf()) { it.lowercase() }
        if (base !in taken) return base
        var n = 2
        while (true) {
            val suffix = "-$n"
            val candidate = base.take(MAX_LEN - suffix.length).trimEnd('-', '_') + suffix
            if (candidate !in taken) return candidate
            n++
        }
    }
}
