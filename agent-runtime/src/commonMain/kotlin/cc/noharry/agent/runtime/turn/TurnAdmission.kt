@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.runtime.turn

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.InputPart
import cc.noharry.agent.SteerResult
import cc.noharry.agent.TurnError
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnOptions
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnEvent
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.session.TurnResult
import cc.noharry.agent.spi.reliability.RuntimeCompletionSummary
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.runtime.session.ProjectedSession
import cc.noharry.agent.runtime.session.SessionEventCodec
import cc.noharry.agent.runtime.session.TreeCoordinator
import cc.noharry.agent.runtime.session.TreePin
import cc.noharry.agent.runtime.session.KernelEvent
import cc.noharry.agent.runtime.session.RecordRedactor
import cc.noharry.agent.runtime.session.computeLegacyRequiredCounts
import cc.noharry.agent.runtime.session.forkBoundarySeq
import kotlinx.coroutines.CoroutineScope

/** Outcome of inspecting persisted session history before admitting a new turn. */
internal sealed interface PersistedAdmissionPlan {
    data class Admit(
        val turnId: TurnId,
        val spanId: String,
        val requestId: String?,
        val idempotencyKey: String?,
        val inputDigest: String,
        val baseOpSeq: Long,
    ) : PersistedAdmissionPlan

    data class AlreadyCompleted(
        val turnId: TurnId,
        val finished: KernelEvent.TurnFinished,
        val legacyRequiredCounts: Pair<Int, Int> = 0 to 0,
    ) : PersistedAdmissionPlan
}

/** Deterministic admission, persistent ID derivation, idempotency verification, and deadline helpers. */
internal object TurnAdmission {
    fun extractInputText(input: TurnInput): String =
        input.parts.filterIsInstance<InputPart.Text>().joinToString("\n") { it.text }

    fun idempotencyKeyOf(options: TurnOptions, binding: TurnExecutionBinding?): String? =
        binding?.requestId?.takeIf(String::isNotBlank) ?: options.turnId?.takeIf(String::isNotBlank)

    /** Deterministic digest over logical turn start inputs only (zero random spans or timestamps). */
    fun stableTurnStartDigest(
        sessionId: SessionId,
        turnId: TurnId,
        inputText: String,
        shown: String?,
    ): String {
        var h1 = 0xcbf29ce484222325uL
        var h2 = 0x84222325cbf29ce4uL
        fun mix(s: String) {
            for (c in s) {
                h1 = (h1 xor c.code.toULong()) * 0x100000001b3uL
                h2 = (h2 * 0x100000001b3uL) xor c.code.toULong()
            }
            h1 = (h1 xor 0xffuL) * 0x100000001b3uL
        }
        mix(sessionId.value)
        mix(turnId.value)
        mix(inputText)
        mix(shown ?: "")
        return "ts:${h1.toString(16).padStart(16, '0')}${h2.toString(16).padStart(16, '0')}"
    }

    suspend fun inspectPersisted(
        coordinator: TreeCoordinator,
        pin: TreePin,
        treeId: TreeId,
        sessionId: SessionId,
        options: TurnOptions,
        binding: TurnExecutionBinding?,
        inputText: String,
        shown: String?,
        inMemoryTurns: List<ActiveTurn>,
    ): PersistedAdmissionPlan {
        val stored = coordinator.store.loadEvents(treeId, StreamId.forSession(sessionId))
        val headSeq = stored.lastOrNull()?.seq ?: 0L
        val pairs = stored.map { it to SessionEventCodec.decode(it) }
        val decoded = pairs.map { it.second }
        if (decoded.any { it is KernelEvent.SessionClosed }) {
            throw IllegalStateException("Session '${sessionId.value}' is closed and cannot accept new turns.")
        }
        val forkBoundary = forkBoundarySeq(pairs)
        val allTurnStarts = decoded.filterIsInstance<KernelEvent.TurnStarted>()
        val nativeTurnStarts = pairs.filter { (st, _) -> st.seq > forkBoundary }.mapNotNull { it.second as? KernelEvent.TurnStarted }
        val reqId = binding?.requestId?.takeIf(String::isNotBlank)
        val idempotencyKey = idempotencyKeyOf(options, binding)
        val turnId = resolveAndValidateTurnId(options, reqId, allTurnStarts, nativeTurnStarts, inMemoryTurns)
        val redactedInput = coordinator.redactor.redactModelPayload(inputText)
        val redactedShown = shown?.let(coordinator.redactor::redactModelPayload)
        checkExistingIdempotentTurn(
            coordinator, pin, treeId, sessionId, turnId, redactedInput, redactedShown,
            nativeTurnStarts, decoded, inMemoryTurns.mapTo(hashSetOf()) { it.turnId },
        )?.let { return it }
        val attempts = decoded.count {
            (it is KernelEvent.TurnStarted && it.turnId == turnId) ||
                (it is KernelEvent.TurnRepaired && it.turnId == turnId)
        } + 1
        return PersistedAdmissionPlan.Admit(
            turnId, "span-${turnId.value}-a$attempts", reqId, idempotencyKey,
            stableTurnStartDigest(sessionId, turnId, redactedInput, redactedShown), headSeq,
        )
    }

    private suspend fun checkExistingIdempotentTurn(
        coordinator: TreeCoordinator,
        pin: TreePin,
        treeId: TreeId,
        sessionId: SessionId,
        turnId: TurnId,
        redactedInput: String,
        redactedShown: String?,
        priorTurnStarts: List<KernelEvent.TurnStarted>,
        decoded: List<KernelEvent>,
        inMemoryTurnIds: Set<TurnId>,
    ): PersistedAdmissionPlan.AlreadyCompleted? {
        val matchingStart = priorTurnStarts.firstOrNull { it.turnId == turnId } ?: return null
        if (matchingStart.inputText != redactedInput || matchingStart.shown != redactedShown) {
            throw IllegalStateException("Idempotency conflict: turn '${turnId.value}' already committed with different input.")
        }
        val finished = decoded.filterIsInstance<KernelEvent.TurnFinished>().lastOrNull { it.turnId == turnId }
        if (finished != null) return PersistedAdmissionPlan.AlreadyCompleted(turnId, finished, computeLegacyRequiredCounts(turnId, decoded))
        return if (turnId !in inMemoryTurnIds) {
            repairCrashedIdempotentTurn(coordinator, pin, treeId, sessionId, turnId)
        } else {
            null
        }
    }

    private suspend fun repairCrashedIdempotentTurn(
        coordinator: TreeCoordinator,
        pin: TreePin,
        treeId: TreeId,
        sessionId: SessionId,
        turnId: TurnId,
    ): PersistedAdmissionPlan.AlreadyCompleted {
        TurnRepair.repairIfNeeded(treeId, sessionId, pin, coordinator)
        val allDecoded = coordinator.store.loadEvents(treeId, StreamId.forSession(sessionId)).map(SessionEventCodec::decode)
        val repaired = allDecoded
            .filterIsInstance<KernelEvent.TurnFinished>()
            .lastOrNull { it.turnId == turnId }
            ?: KernelEvent.TurnFinished(
                turnId = turnId, spanId = "repaired:${turnId.value}", status = TurnStatus.INTERRUPTED,
                finalResponse = "", errorCode = TurnRepair.REASON_PROCESS_ENDED,
                errorMessage = "Turn interrupted by process termination.", recoverable = true,
            )
        return PersistedAdmissionPlan.AlreadyCompleted(turnId, repaired, computeLegacyRequiredCounts(turnId, allDecoded))
    }

    fun resolveEffectiveDeadline(
        nowMillis: Long,
        binding: TurnExecutionBinding?,
        defaultWallClockTimeoutMillis: Long?,
    ): Long? {
        val relativeBudget = binding?.deadlineMillis ?: defaultWallClockTimeoutMillis
        val fromRelative = relativeBudget?.let { nowMillis + it }
        val absolute = binding?.deadlineEpochMillis
        return when {
            fromRelative != null && absolute != null -> minOf(fromRelative, absolute)
            fromRelative != null -> fromRelative
            else -> absolute
        }
    }

    suspend fun buildCompletedReplayHandle(
        scope: CoroutineScope,
        sessionId: SessionId,
        turnId: TurnId,
        projected: ProjectedSession,
        finished: KernelEvent.TurnFinished,
        redactor: RecordRedactor,
        legacyRequiredCounts: Pair<Int, Int> = 0 to 0,
    ): DefaultTurnHandle {
        val handle = DefaultTurnHandle(
            id = turnId,
            observerScope = scope,
            onSteer = { _, _ -> SteerResult.NOT_RUNNING },
            onInterrupt = {},
        )
        val err = finished.errorCode?.let { code ->
            TurnError(code, redactor.redactHostView(finished.errorMessage ?: code), finished.recoverable)
        }
        val summary = finished.outcome?.let { out ->
            val total = finished.requiredTotal ?: maxOf(legacyRequiredCounts.first, finished.unresolvedCodes.size)
            val succeeded = (finished.requiredSucceeded ?: legacyRequiredCounts.second).coerceAtMost(total)
            val unresolved = maxOf(total - succeeded, finished.unresolvedCodes.size)
            RuntimeCompletionSummary(
                outcome = out,
                requiredTotal = total,
                requiredSucceeded = succeeded,
                requiredUnresolved = unresolved,
                unresolvedCodes = finished.unresolvedCodes,
            )
        }
        val result = TurnResult(
            turnId = turnId,
            status = finished.status,
            finalResponse = redactor.redactHostView(finished.finalResponse),
            items = projected.items.filter { it.turnId == turnId },
            usage = finished.usage,
            error = err,
            completion = summary,
        )
        handle.publish(TurnEvent.TurnStarted(sessionId, turnId))
        val terminal = if (finished.status == TurnStatus.FAILED && err != null) {
            TurnEvent.TurnFailed(turnId, err)
        } else {
            TurnEvent.TurnCompleted(result)
        }
        handle.publish(terminal)
        handle.complete(result)
        return handle
    }

    private fun computePriorTurnCount(
        priorTurnStarts: List<KernelEvent.TurnStarted>,
        inMemoryTurnIds: Set<TurnId>,
    ): Int {
        val allIds = LinkedHashSet<TurnId>(priorTurnStarts.size + inMemoryTurnIds.size)
        priorTurnStarts.forEach { allIds += it.turnId }
        allIds += inMemoryTurnIds
        val maxOrdinal = allIds.mapNotNull(::parseTurnOrdinal).maxOrNull() ?: 0
        return maxOf(allIds.size, maxOrdinal)
    }

    fun resolveEffectiveApprovalPolicy(
        requested: ApprovalPolicy?,
        sessionPolicy: ApprovalPolicy?,
        defaultPolicy: ApprovalPolicy,
        bindingPolicy: ApprovalPolicy? = null,
    ): ApprovalPolicy = listOfNotNull(requested, sessionPolicy, bindingPolicy)
        .minByOrNull(::approvalStrictness)
        ?: defaultPolicy

    private fun approvalStrictness(policy: ApprovalPolicy): Int = when (policy) {
        ApprovalPolicy.DENY_ALL -> 0
        ApprovalPolicy.ASK -> 1
        ApprovalPolicy.REMEMBER -> 2
        ApprovalPolicy.APPROVE_ALL -> 3
    }

    private fun parseTurnOrdinal(turnId: TurnId): Int? {
        val raw = turnId.value
        if (!raw.startsWith("t-")) return null
        val rest = raw.removePrefix("t-")
        val dash = rest.indexOf('-')
        val digits = if (dash > 0) rest.substring(0, dash) else rest
        return digits.toIntOrNull()
    }

    private fun resolveAndValidateTurnId(
        options: TurnOptions,
        reqId: String?,
        allTurnStarts: List<KernelEvent.TurnStarted>,
        nativeTurnStarts: List<KernelEvent.TurnStarted>,
        inMemoryTurns: List<ActiveTurn>,
    ): TurnId {
        val explicitTurnId = options.turnId?.takeIf(String::isNotBlank)?.let(::TurnId)
        resolveInMemoryTurnId(explicitTurnId, reqId, inMemoryTurns)?.let { return it }
        val byRequest = reqId?.let { r -> nativeTurnStarts.firstOrNull { it.requestId == r } }
        val byNativeTurn = explicitTurnId?.let { t -> nativeTurnStarts.firstOrNull { it.turnId == t } }
        if (byRequest != null && explicitTurnId != null && byRequest.turnId != explicitTurnId) {
            throw IllegalStateException("Idempotency conflict: requestId '$reqId' is bound to turn '${byRequest.turnId.value}', not '${explicitTurnId.value}'.")
        }
        if (byNativeTurn != null && byNativeTurn.requestId != reqId) {
            throw IllegalStateException("Idempotency conflict: turnId '${explicitTurnId.value}' request binding mismatch.")
        }
        if (explicitTurnId != null && byNativeTurn == null && allTurnStarts.any { it.turnId == explicitTurnId }) {
            throw IllegalStateException("Idempotency conflict: explicit turnId '${explicitTurnId.value}' collides with inherited fork history.")
        }
        if (byRequest != null) return byRequest.turnId
        if (explicitTurnId != null) return explicitTurnId
        val occupied = (allTurnStarts.map { it.turnId } + inMemoryTurns.map { it.turnId }).toHashSet()
        if (reqId != null) {
            val legacy = legacyRequestTurnId(reqId)
            val nativeLegacy = nativeTurnStarts.firstOrNull { it.turnId == legacy }
            if (nativeLegacy != null) {
                if (nativeLegacy.requestId != null && nativeLegacy.requestId != reqId) {
                    throw IllegalStateException("Idempotency conflict: turnId '${legacy.value}' already belongs to requestId '${nativeLegacy.requestId}'.")
                }
                return legacy
            }
            if (legacy !in occupied) return legacy
        }
        return allocateFreshTurnId(computePriorTurnCount(allTurnStarts, inMemoryTurns.mapTo(hashSetOf()) { it.turnId }) + 1)
    }

    private fun resolveInMemoryTurnId(
        explicitTurnId: TurnId?,
        reqId: String?,
        inMemoryTurns: List<ActiveTurn>,
    ): TurnId? {
        val byReq = reqId?.let { r -> inMemoryTurns.firstOrNull { it.requestId == r } }
        val byTurn = explicitTurnId?.let { t -> inMemoryTurns.firstOrNull { it.turnId == t } }
        if (byReq != null && explicitTurnId != null && byReq.turnId != explicitTurnId) {
            throw IllegalStateException("Idempotency conflict: requestId '$reqId' is active on turn '${byReq.turnId.value}', not '${explicitTurnId.value}'.")
        }
        if (byTurn != null && byTurn.requestId != reqId) {
            throw IllegalStateException("Idempotency conflict: turnId '${explicitTurnId.value}' is active under request '${byTurn.requestId}', not '$reqId'.")
        }
        return byReq?.turnId ?: byTurn?.turnId
    }

    internal fun allocateFreshTurnId(ordinal: Int = 1): TurnId = TurnId("t-$ordinal-${randomHex8()}")

    internal fun legacyRequestTurnId(requestId: String): TurnId = TurnId("req-${stableHex12(requestId)}")

    private fun stableHex12(raw: String): String {
        var h = 0xcbf29ce484222325uL
        for (c in raw) h = (h xor c.code.toULong()) * 0x100000001b3uL
        return h.toString(16).padStart(16, '0').take(12)
    }
}
