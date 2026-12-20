package cc.noharry.agent.session

import kotlin.jvm.JvmInline

/** Stable identifier for a durable conversation session. */
@JvmInline
value class SessionId(val value: String) {
    init {
        require(value.isNotBlank()) { "SessionId must not be blank." }
    }

    override fun toString(): String = value
}

/** Stable identifier for a single turn within a session. */
@JvmInline
value class TurnId(val value: String) {
    init {
        require(value.isNotBlank()) { "TurnId must not be blank." }
    }

    override fun toString(): String = value
}

/** Stable identifier for a visible item produced during a turn. */
@JvmInline
value class ItemId(val value: String) {
    init {
        require(value.isNotBlank()) { "ItemId must not be blank." }
    }

    override fun toString(): String = value
}

/** Opaque monotonic position in a session's event stream (`0L` precedes the first event). */
data class SessionCursor(val seq: Long) {
    init {
        require(seq >= 0L) { "SessionCursor seq must not be negative." }
    }

    companion object {
        val START: SessionCursor = SessionCursor(0L)
    }
}

/** Live execution status of a session. */
enum class SessionStatus {
    IDLE,
    RUNNING,
    WAITING_FOR_APPROVAL,
    WAITING_FOR_ANSWER,
}

/** Saved session option overrides that can be cleared independently on update. */
enum class SessionOptionReset {
    MODEL,
    WORKSPACE,
    SCENE,
    INSTRUCTIONS,
}

/** Scope of a user-granted tool approval within the session model. */
enum class SessionApprovalScope {
    ONCE,
    SESSION,
}
