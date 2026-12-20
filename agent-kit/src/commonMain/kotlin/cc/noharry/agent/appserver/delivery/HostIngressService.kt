package cc.noharry.agent.appserver.delivery

import cc.noharry.agent.appserver.protocol.QuestionAskedNotification
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.PendingEvent
import cc.noharry.agent.store.SessionChange
import cc.noharry.agent.store.SessionStore
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.WorkChange
import cc.noharry.agent.store.WriteAuthority
import kotlin.time.Clock
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

/** Bounded ingress submission from an extension/background worker (iOS Share/Siri, Android WorkManager). */
internal data class HostIngressRequest(
    val operationId: OperationId,
    val deliveryId: DeliveryId,
    val source: String,
    val targetTreeId: TreeId,
    val targetSessionId: SessionId,
    val kind: String,
    val payloadJson: String,
) {
    init {
        require(source.isNotBlank()) { "Ingress source must not be blank." }
        require(kind.isNotBlank()) { "Ingress kind must not be blank." }
        require(targetTreeId != TreeId.HOST) { "Ingress targetTreeId must not be reserved TreeId.HOST." }
        require(targetSessionId != HostDeliveryLoop.HOST_ROOT_SESSION_ID) {
            "Ingress targetSessionId must not be reserved host root session."
        }
    }
}

/**
 * Bounded `WriteAuthority.Ingress` intake for background/extension producers plus session-scoped
 * interactive question/elicitation routing (`app-server-v2.md` §2).
 */
internal class HostIngressService(
    private val store: SessionStore,
    private val deliveryLoop: HostDeliveryLoop,
    private val maxPayloadBytes: Int = DEFAULT_MAX_PAYLOAD_BYTES,
    private val nowMillis: () -> Long = { Clock.System.now().toEpochMilliseconds() },
) {
    init {
        require(maxPayloadBytes > 0) { "maxPayloadBytes must be positive." }
    }

    /**
     * Appends one bounded ingress event + work item to `TreeId.HOST` using [WriteAuthority.Ingress].
     * Never acquires any target session tree's lease, allowing iOS/Android extensions to commit and exit cleanly.
     */
    suspend fun submitIngress(request: HostIngressRequest): CommitResult {
        val byteLen = request.payloadJson.encodeToByteArray().size
        require(byteLen <= maxPayloadBytes) {
            "Ingress payload ($byteLen bytes) exceeds limit ($maxPayloadBytes bytes)."
        }
        deliveryLoop.ensureHostTree()
        val now = nowMillis()
        val envelope = HostDeliveryEnvelope(
            deliveryId = request.deliveryId,
            targetTreeId = request.targetTreeId,
            targetSessionId = request.targetSessionId,
            kind = request.kind,
            payloadJson = request.payloadJson,
        )
        val event = PendingEvent(StreamId.HOST, EVENT_INGRESS_RECEIVED, encodeIngressEvent(request), recordedAtEpochMillis = now)
        val work = WorkChange.Enqueue(
            deliveryId = request.deliveryId,
            targetStreamId = StreamId.HOST,
            kind = request.kind,
            payloadJson = HostDeliveryLoop.encodeEnvelope(envelope),
            recordedAtEpochMillis = now,
        )
        val digest = "ingress:${request.deliveryId.value}:${request.source}:${request.targetTreeId.value}:${request.targetSessionId.value}:${request.kind}:${HostDeliveryLoop.payloadDigest(request.payloadJson)}"
        val change = SessionChange(
            operationId = request.operationId,
            inputDigest = digest,
            authority = WriteAuthority.Ingress,
            durability = DurabilityMode.BARRIER_SYNC,
            events = listOf(event),
            work = listOf(work),
            committedAtEpochMillis = now,
        )
        return store.commit(TreeId.HOST, change)
    }

    private fun encodeIngressEvent(request: HostIngressRequest): String = buildJsonObject {
        put("source", request.source)
        put("deliveryId", request.deliveryId.value)
        put("targetTreeId", request.targetTreeId.value)
        put("targetSessionId", request.targetSessionId.value)
        put("kind", request.kind)
        put("payloadJson", request.payloadJson)
    }.toString()

    companion object {
        const val DEFAULT_MAX_PAYLOAD_BYTES: Int = 64 * 1024
        const val EVENT_INGRESS_RECEIVED: String = "v2.host.ingress_received"
    }
}

/**
 * Pure-KMP coroutine router for interactive `question/asked` -> `question/answer` and elicitation flows.
 * Enforces strict `sessionId` scoping so answers from one session can never resolve another session's prompt.
 */
internal class InteractionRouter {
    private val mutex = Mutex()
    private val pending = linkedMapOf<QuestionKey, PendingQuestion>()

    private data class QuestionKey(val sessionId: SessionId, val questionId: String)
    private class PendingQuestion(
        val originSessionId: SessionId,
        val deliverySessionId: SessionId,
        val notification: QuestionAskedNotification,
        val deferred: CompletableDeferred<String>,
        val targetConnectionIds: MutableSet<String>,
        val enforceTargets: Boolean,
    )

    suspend fun registerQuestion(
        notification: QuestionAskedNotification,
        originSessionId: SessionId = SessionId(notification.sessionId),
        targetConnectionIds: Set<String> = emptySet(),
    ): CompletableDeferred<String> {
        val deliverySessionId = SessionId(notification.sessionId)
        val key = QuestionKey(deliverySessionId, notification.questionId)
        val deferred = CompletableDeferred<String>()
        mutex.withLock {
            require(key !in pending) { "Question '${notification.questionId}' already pending on session '${notification.sessionId}'." }
            pending[key] = PendingQuestion(
                originSessionId = originSessionId,
                deliverySessionId = deliverySessionId,
                notification = notification,
                deferred = deferred,
                targetConnectionIds = targetConnectionIds.toMutableSet(),
                enforceTargets = targetConnectionIds.isNotEmpty(),
            )
        }
        return deferred
    }

    suspend fun answerQuestion(
        sessionId: SessionId,
        questionId: String,
        answerText: String,
        connectionId: String? = null,
    ): Boolean {
        val entry = mutex.withLock {
            val key = QuestionKey(sessionId, questionId)
            val candidate = pending[key] ?: return@withLock null
            if (candidate.enforceTargets && (connectionId == null || connectionId !in candidate.targetConnectionIds)) {
                return@withLock null
            }
            pending.remove(key)
        } ?: return false
        return entry.deferred.complete(answerText)
    }

    suspend fun failQuestionTargets(sessionId: SessionId, questionId: String, failedConnectionIds: Collection<String>): Boolean {
        if (failedConnectionIds.isEmpty()) return false
        val exhausted = mutex.withLock {
            val key = QuestionKey(sessionId, questionId)
            val entry = pending[key] ?: return@withLock null
            if (!entry.enforceTargets) return@withLock null
            entry.targetConnectionIds.removeAll(failedConnectionIds.toSet())
            if (entry.targetConnectionIds.isEmpty()) pending.remove(key) else null
        } ?: return false
        exhausted.deferred.cancel(CancellationException("INTERACTION_UNAVAILABLE: question delivery failed"))
        return true
    }

    suspend fun onConnectionDisconnected(connectionId: String): Int {
        val removed = mutex.withLock {
            val toCancel = mutableListOf<PendingQuestion>()
            val it = pending.entries.iterator()
            while (it.hasNext()) {
                val entry = it.next().value
                if (entry.enforceTargets && entry.targetConnectionIds.remove(connectionId) && entry.targetConnectionIds.isEmpty()) {
                    toCancel += entry
                    it.remove()
                }
            }
            toCancel
        }
        removed.forEach { it.deferred.cancel(CancellationException("INTERACTION_UNAVAILABLE: interactive subscriber disconnected")) }
        return removed.size
    }

    suspend fun cancelQuestion(sessionId: SessionId, questionId: String, reason: String = "Cancelled"): Boolean {
        val entry = mutex.withLock { pending.remove(QuestionKey(sessionId, questionId)) } ?: return false
        entry.deferred.cancel(CancellationException(reason))
        return true
    }

    suspend fun cancelSession(sessionId: SessionId, reason: String = "Session closed"): Int {
        val removed = mutex.withLock {
            val keys = pending.entries
                .filter { it.value.deliverySessionId == sessionId || it.value.originSessionId == sessionId }
                .map { it.key }
            keys.mapNotNull { pending.remove(it) }
        }
        removed.forEach { it.deferred.cancel(CancellationException(reason)) }
        return removed.size
    }

    suspend fun cancelAll(reason: String = "Server shutting down"): Int {
        val removed = mutex.withLock {
            val all = pending.values.toList()
            pending.clear()
            all
        }
        removed.forEach { it.deferred.cancel(CancellationException(reason)) }
        return removed.size
    }

    suspend fun pendingForSession(sessionId: SessionId): List<QuestionAskedNotification> = mutex.withLock {
        pending.entries.filter { it.key.sessionId == sessionId }.map { it.value.notification }
    }
}
