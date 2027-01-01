@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.execution

import cc.noharry.agent.TurnStatus
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.session.ExtensionRecord
import cc.noharry.agent.session.JournalEntry
import cc.noharry.agent.session.ScopedExtensions
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.store.TreeId
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json

internal suspend fun ScopedExtensions.readExecutionRecords(treeId: TreeId): List<ExtensionRecord> {
    val all = mutableListOf<ExtensionRecord>()
    var after = 0L
    while (true) {
        val page = read(treeId, ExecutionNamespaces.STREAM, afterSeq = after, limit = 500)
        all += page.records
        if (!page.hasMore || page.headSeq <= after) break
        after = page.headSeq
    }
    return all
}

/** Consistent projected view of all assignments in one session tree at [headSeq]. */
@ExperimentalAgentRuntimeApi
data class ExecutionSnapshot(
    val treeId: TreeId,
    val headSeq: Long = 0L,
    val assignments: Map<String, AssignmentRecord> = emptyMap(),
) {
    fun byChildSessionId(childSessionId: SessionId): AssignmentRecord? =
        assignments.values.lastOrNull { it.childSessionId == childSessionId.value }

    fun byHandle(handle: String): AssignmentRecord? =
        assignments.values.lastOrNull { it.handle.equals(handle, ignoreCase = true) && it.state != AssignmentState.CANCELLED }
            ?: assignments.values.lastOrNull { it.handle.equals(handle, ignoreCase = true) }

    fun activeHandles(): Set<String> =
        assignments.values.filter { it.state != AssignmentState.CANCELLED }.mapTo(hashSetOf()) { it.handle }

    fun forParent(parentSessionId: SessionId): List<AssignmentRecord> =
        assignments.values.filter { it.parentSessionId == parentSessionId.value }

    fun activeChildrenCount(): Int =
        assignments.values.count { it.isActive }
}

@Serializable
internal data class AssignmentCreatedPayload(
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
    val policyJson: String? = null,
    val authorizationJson: String? = null,
    val originOperationId: String? = null,
    val specFingerprint: String? = null,
)

@Serializable
internal data class CanonicalSpecFingerprint(
    val parentSessionId: String,
    val parentTurnId: String? = null,
    val mode: String,
    val displayName: String,
    val preferredHandle: String? = null,
    val preset: String,
    val brief: String,
    val initialPrompt: String,
    val label: String? = null,
    val workspaceId: String? = null,
    val deliveryNamespace: String,
    val policyJson: String,
    val authorizationJson: String? = null,
    val autoLaunch: Boolean,
    val initialRequestId: String? = null,
    val optionSessionId: String? = null,
    val optionAlias: String? = null,
    val optionWorkspaceId: String? = null,
    val optionScene: String? = null,
    val optionInstructions: String? = null,
    val optionApproval: String? = null,
    val optionTitle: String? = null,
    val optionModelProviderId: String? = null,
    val optionModelId: String? = null,
    val optionModelVariant: String? = null,
    val optionResets: List<String> = emptyList(),
)

@Serializable
internal data class ExplicitReportPayload(
    val assignmentId: String,
    val attemptId: String,
    val summary: String,
    val boardMessageSeq: Long? = null,
)

@Serializable
internal data class AttemptStartedPayload(
    val assignmentId: String,
    val attemptId: String,
    val requestId: String,
    val promptPreview: String = "",
)

@Serializable
internal data class AssignmentSettledPayload(
    val result: AssignmentResult,
    val deliveryId: String? = null,
)

@Serializable
internal data class AssignmentConsumedPayload(
    val assignmentId: String,
    val deliveryId: String? = null,
    val consumedByTurnId: String? = null,
)

@Serializable
internal data class AssignmentCancelledPayload(
    val assignmentId: String,
    val reason: String = "Cancelled",
)

/** Pure deterministic folder for Ring-2 execution events + read-only 1.0.2 `LegacySubagent` migration projector. */
@ExperimentalAgentRuntimeApi
internal object ExecutionProjection {
    internal val json: Json = Json { ignoreUnknownKeys = true; encodeDefaults = true }

    fun project(
        treeId: TreeId, records: List<ExtensionRecord>, consumedDeliveryIds: Set<String> = emptySet(),
        onSettlement: ((AssignmentRecord, AssignmentResult) -> Unit)? = null,
    ): ExecutionSnapshot {
        val map = LinkedHashMap<String, AssignmentRecord>()
        var headSeq = 0L
        for (rec in records) {
            headSeq = maxOf(headSeq, rec.seq)
            applyRecord(map, rec, onSettlement)
        }
        if (consumedDeliveryIds.isNotEmpty()) {
            for ((id, a) in map.entries.toList()) {
                val remaining = a.unconsumedResults.filterKeys { it !in consumedDeliveryIds }
                val nextState = if (a.state == AssignmentState.SETTLED && remaining.isEmpty() && (a.deliveryId == null || a.deliveryId in consumedDeliveryIds)) {
                    AssignmentState.CONSUMED
                } else a.state
                if (nextState != a.state || remaining.size != a.unconsumedResults.size) {
                    map[id] = a.copy(state = nextState, unconsumedResults = remaining)
                }
            }
        }
        return ExecutionSnapshot(treeId, headSeq, map)
    }

    private fun applyRecord(
        map: MutableMap<String, AssignmentRecord>, rec: ExtensionRecord,
        onSettlement: ((AssignmentRecord, AssignmentResult) -> Unit)?,
    ) {
        if (rec.namespace != ExecutionNamespaces.EXECUTION) return
        when (rec.eventType) {
            ExecutionNamespaces.EVENT_ASSIGNMENT_CREATED -> applyCreated(map, rec)
            ExecutionNamespaces.EVENT_ATTEMPT_STARTED -> applyAttemptStarted(map, rec)
            ExecutionNamespaces.EVENT_EXPLICIT_REPORT -> applyExplicitReport(map, rec)
            ExecutionNamespaces.EVENT_ASSIGNMENT_SETTLED -> applySettled(map, rec, onSettlement)
            ExecutionNamespaces.EVENT_ASSIGNMENT_CONSUMED -> applyConsumed(map, rec)
            ExecutionNamespaces.EVENT_ASSIGNMENT_CANCELLED -> applyCancelled(map, rec)
        }
    }

    private fun applyCreated(map: MutableMap<String, AssignmentRecord>, rec: ExtensionRecord) {
        val p = runCatching { json.decodeFromString(AssignmentCreatedPayload.serializer(), rec.payloadJson) }.getOrNull() ?: return
        map[p.assignmentId] = AssignmentRecord(
            assignmentId = p.assignmentId, treeId = p.treeId, parentSessionId = p.parentSessionId,
            childSessionId = p.childSessionId, mode = p.mode, handle = p.handle, displayName = p.displayName,
            preset = p.preset, label = p.label, workspaceId = p.workspaceId, brief = p.brief,
            initialPrompt = p.initialPrompt.ifBlank { p.brief },
            deliveryNamespace = p.deliveryNamespace, state = AssignmentState.CREATED,
            policyJson = p.policyJson, authorizationJson = p.authorizationJson,
            originOperationId = p.originOperationId, specFingerprint = p.specFingerprint,
            createdAtEpochMillis = rec.recordedAtEpochMillis, updatedAtEpochMillis = rec.recordedAtEpochMillis,
        )
    }

    private fun applyExplicitReport(map: MutableMap<String, AssignmentRecord>, rec: ExtensionRecord) {
        val p = runCatching { json.decodeFromString(ExplicitReportPayload.serializer(), rec.payloadJson) }.getOrNull() ?: return
        val cur = map[p.assignmentId] ?: return
        if (cur.state == AssignmentState.CANCELLED) return
        map[p.assignmentId] = cur.copy(
            explicitReportAttemptId = p.attemptId,
            explicitReportSummary = p.summary,
            explicitReportBoardSeq = p.boardMessageSeq,
            updatedAtEpochMillis = rec.recordedAtEpochMillis,
        )
    }

    private fun applyAttemptStarted(map: MutableMap<String, AssignmentRecord>, rec: ExtensionRecord) {
        val p = runCatching { json.decodeFromString(AttemptStartedPayload.serializer(), rec.payloadJson) }.getOrNull() ?: return
        val cur = map[p.assignmentId] ?: return
        if (cur.state == AssignmentState.CANCELLED) return
        map[p.assignmentId] = cur.copy(
            state = AssignmentState.RUNNING,
            attemptCount = cur.attemptCount + 1,
            activeAttemptId = p.attemptId,
            activeRequestId = p.requestId,
            usedRequestIds = cur.usedRequestIds + (p.requestId to p.attemptId),
            updatedAtEpochMillis = rec.recordedAtEpochMillis,
        )
    }

    private fun applySettled(
        map: MutableMap<String, AssignmentRecord>, rec: ExtensionRecord,
        onSettlement: ((AssignmentRecord, AssignmentResult) -> Unit)?,
    ) {
        val p = runCatching { json.decodeFromString(AssignmentSettledPayload.serializer(), rec.payloadJson) }.getOrNull() ?: return
        val cur = map[p.result.assignmentId] ?: return
        if (cur.state == AssignmentState.CANCELLED) return
        if (p.result.attemptId !in cur.settledAttemptIds) onSettlement?.invoke(cur, p.result)
        val nextState = if (cur.state == AssignmentState.CONSUMED && cur.latestResult?.attemptId == p.result.attemptId) {
            AssignmentState.CONSUMED
        } else {
            AssignmentState.SETTLED
        }
        val nextUnconsumed = if (p.deliveryId != null) cur.unconsumedResults + (p.deliveryId to p.result) else cur.unconsumedResults
        val nextSettledTurns = p.result.turnId?.takeIf(String::isNotBlank)?.let { cur.settledTurnIds + it } ?: cur.settledTurnIds
        map[p.result.assignmentId] = cur.copy(
            state = nextState,
            activeAttemptId = if (cur.activeAttemptId == p.result.attemptId) null else cur.activeAttemptId,
            activeRequestId = if (cur.activeAttemptId == p.result.attemptId) null else cur.activeRequestId,
            latestResult = p.result,
            deliveryId = p.deliveryId ?: cur.deliveryId,
            unconsumedResults = nextUnconsumed,
            settledAttemptIds = cur.settledAttemptIds + p.result.attemptId,
            settledTurnIds = nextSettledTurns,
            updatedAtEpochMillis = rec.recordedAtEpochMillis,
        )
    }

    private fun applyConsumed(map: MutableMap<String, AssignmentRecord>, rec: ExtensionRecord) {
        val p = runCatching { json.decodeFromString(AssignmentConsumedPayload.serializer(), rec.payloadJson) }.getOrNull() ?: return
        val cur = map[p.assignmentId] ?: return
        if (cur.state == AssignmentState.CANCELLED) return
        val remaining = if (p.deliveryId != null) cur.unconsumedResults - p.deliveryId else emptyMap()
        val nextState = if (remaining.isEmpty() && (p.deliveryId == null || p.deliveryId == cur.deliveryId)) AssignmentState.CONSUMED else cur.state
        map[p.assignmentId] = cur.copy(
            state = nextState,
            unconsumedResults = remaining,
            consumedByTurnId = p.consumedByTurnId ?: rec.turnId?.value ?: cur.consumedByTurnId,
            updatedAtEpochMillis = rec.recordedAtEpochMillis,
        )
    }

    private fun applyCancelled(map: MutableMap<String, AssignmentRecord>, rec: ExtensionRecord) {
        val p = runCatching { json.decodeFromString(AssignmentCancelledPayload.serializer(), rec.payloadJson) }.getOrNull() ?: return
        val cur = map[p.assignmentId] ?: return
        map[p.assignmentId] = cur.copy(
            state = AssignmentState.CANCELLED,
            activeAttemptId = null,
            activeRequestId = null,
            unconsumedResults = emptyMap(),
            cancelReason = p.reason,
            updatedAtEpochMillis = rec.recordedAtEpochMillis,
        )
    }

    /**
     * Read-only idempotent projector translating historical `1.0.2` `JournalEntry.LegacySubagent` records
     * into Ring-2 [AssignmentRecord] views without emitting any new `v2.subagent.*` events.
     */
    fun projectLegacySubagents(
        treeId: TreeId,
        parentSessionId: SessionId,
        entries: List<JournalEntry>,
    ): List<AssignmentRecord> {
        val byChild = LinkedHashMap<String, AssignmentRecord>()
        val activeReportKey = HashMap<String, String>()
        for (entry in entries.filterIsInstance<JournalEntry.LegacySubagent>()) {
            applyLegacyEntry(treeId, parentSessionId, entry, byChild, activeReportKey)
        }
        return byChild.values.toList()
    }

    private fun applyLegacyEntry(
        treeId: TreeId,
        parentSessionId: SessionId,
        entry: JournalEntry.LegacySubagent,
        byChild: MutableMap<String, AssignmentRecord>,
        activeReportKey: MutableMap<String, String>,
    ) {
        val childId = entry.childSessionId.value
        val assignId = "legacy:$childId"
        when (entry.kind) {
            "spawned" -> {
                val label = entry.label ?: childId.substringAfterLast(':')
                byChild[childId] = AssignmentRecord(
                    assignmentId = assignId, treeId = treeId.value, parentSessionId = parentSessionId.value,
                    childSessionId = childId, mode = ExecutionMode.ONE_SHOT, handle = HandleNormalizer.normalize(label),
                    displayName = label, preset = AgentPreset.WORKER, label = entry.label, state = AssignmentState.RUNNING,
                    createdAtEpochMillis = entry.recordedAtEpochMillis, updatedAtEpochMillis = entry.recordedAtEpochMillis, legacyMigrated = true,
                )
            }
            "stalled" -> {
                val cur = byChild[childId] ?: return
                if (cur.state != AssignmentState.RUNNING) return
                val res = AssignmentResult(assignId, "legacy-stall", childId, status = AssignmentResultStatus.MISSING_RESULT, summary = entry.payload.orEmpty(), finalResponse = entry.payload.orEmpty(), missingResultReason = "Legacy 1.0.2 subagent reported stalled.", settledAtEpochMillis = entry.recordedAtEpochMillis)
                entry.reportKey?.let { activeReportKey[childId] = it }
                byChild[childId] = cur.copy(latestResult = res, deliveryId = entry.deliveryId, updatedAtEpochMillis = entry.recordedAtEpochMillis)
            }
            "settled" -> {
                val cur = byChild[childId] ?: return
                val st = when (entry.status) { TurnStatus.COMPLETED -> AssignmentResultStatus.SUCCEEDED; TurnStatus.INTERRUPTED -> AssignmentResultStatus.INTERRUPTED; else -> AssignmentResultStatus.FAILED }
                val res = AssignmentResult(assignId, "legacy-a1", childId, status = st, summary = entry.payload.orEmpty(), finalResponse = entry.payload.orEmpty(), errorMessage = entry.errorMessage, usage = AssignmentUsage.from(entry.usage), settledAtEpochMillis = entry.recordedAtEpochMillis)
                entry.reportKey?.let { activeReportKey[childId] = it }
                byChild[childId] = cur.copy(state = AssignmentState.SETTLED, latestResult = res, deliveryId = entry.deliveryId, updatedAtEpochMillis = entry.recordedAtEpochMillis)
            }
            "delivered" -> {
                val cur = byChild[childId] ?: return
                val curKey = activeReportKey[childId]
                if (cur.state == AssignmentState.SETTLED && (curKey == null || entry.reportKey == null || entry.reportKey == curKey)) {
                    byChild[childId] = cur.copy(state = AssignmentState.CONSUMED, consumedByTurnId = entry.turnId?.value, updatedAtEpochMillis = entry.recordedAtEpochMillis)
                }
            }
        }
    }
}
