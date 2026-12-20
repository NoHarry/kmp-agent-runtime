@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.session

import cc.noharry.agent.TurnError
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.Usage
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi

/** Lifecycle events emitted for a single turn execution. */
sealed interface TurnEvent {
    data class TurnStarted(
        val sessionId: SessionId,
        val turnId: TurnId,
    ) : TurnEvent

    data class ItemStarted(val item: SessionItem) : TurnEvent

    data class ItemDelta(
        val itemId: ItemId,
        val text: String,
        val attemptId: String? = null,
    ) : TurnEvent

    data class ItemUpdated(val item: SessionItem) : TurnEvent

    data class ItemCompleted(val item: SessionItem) : TurnEvent

    /** Provisional streamed items from a failed model attempt were discarded before retry/fallback. */
    data class OutputInvalidated(
        val turnId: TurnId,
        val attemptId: String,
        val itemIds: List<ItemId>,
        val reason: String,
    ) : TurnEvent

    data class UsageUpdated(
        val turnId: TurnId,
        val usage: Usage,
    ) : TurnEvent

    data class TurnCompleted(val result: TurnResult) : TurnEvent

    data class TurnFailed(
        val turnId: TurnId,
        val error: TurnError,
    ) : TurnEvent
}

/** Ordered session-level event stream including turns, summary changes, subagents, and namespaced extensions. */
sealed interface SessionEvent {
    val sessionId: SessionId
    val cursor: SessionCursor
    val recordedAtEpochMillis: Long

    data class Turn(
        override val sessionId: SessionId,
        override val cursor: SessionCursor,
        override val recordedAtEpochMillis: Long,
        val event: TurnEvent,
    ) : SessionEvent

    data class SummaryUpdated(
        override val sessionId: SessionId,
        override val cursor: SessionCursor,
        override val recordedAtEpochMillis: Long,
        val summary: SessionSummary,
    ) : SessionEvent

    data class SubagentSpawned(
        override val sessionId: SessionId,
        override val cursor: SessionCursor,
        override val recordedAtEpochMillis: Long,
        val childSessionId: SessionId,
        val label: String? = null,
    ) : SessionEvent

    data class SubagentSettled(
        override val sessionId: SessionId,
        override val cursor: SessionCursor,
        override val recordedAtEpochMillis: Long,
        val childSessionId: SessionId,
        val status: TurnStatus,
    ) : SessionEvent

    /** Namespaced durable extension event emitted by Ring-2 capabilities over the session event stream. */
    data class Extension(
        override val sessionId: SessionId,
        override val cursor: SessionCursor,
        override val recordedAtEpochMillis: Long,
        val namespace: String,
        val eventType: String,
        val payloadJson: String,
    ) : SessionEvent {
        val sequence: Long get() = cursor.seq

        init {
            require(namespace.isNotBlank()) { "Extension namespace must not be blank." }
            require(eventType.isNotBlank()) { "Extension eventType must not be blank." }
        }
    }
}
