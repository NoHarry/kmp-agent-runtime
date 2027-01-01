package cc.noharry.agent.appserver.protocol

import kotlinx.serialization.Serializable

/** Projected lifecycle state of one persistent Swarm member on a tree board. */
@ExperimentalAppServerApi
@Serializable
enum class SwarmMemberStateDto {
    REGISTERED,
    READY,
    RUNNING,
    PARKING,
    PARKED,
    FAILED,
    BLOCKED,
    CLOSING,
    CLOSED,
}

/** Public roster entry for one Swarm member. */
@ExperimentalAppServerApi
@Serializable
data class SwarmMemberDto(
    val memberId: String,
    val name: String,
    val preset: String,
    val sessionId: String,
    val workspaceId: String? = null,
    val state: SwarmMemberStateDto = SwarmMemberStateDto.REGISTERED,
    val parkedSinceSeq: Long? = null,
    val mentionsOnly: Boolean = true,
    val generation: Long = 0L,
    val lastError: String? = null,
) {
    init {
        require(memberId.isNotBlank()) { "memberId must not be blank." }
        require(name.isNotBlank()) { "name must not be blank." }
        require(preset.isNotBlank()) { "preset must not be blank." }
        require(sessionId.isNotBlank()) { "sessionId must not be blank." }
    }
}

/** One durable message posted to a tree's shared Swarm board stream. */
@ExperimentalAppServerApi
@Serializable
data class BoardMessageDto(
    val seq: Long,
    val fromMemberId: String,
    val fromName: String = "",
    val mentions: List<String> = emptyList(),
    val broadcastAll: Boolean = false,
    val directedTo: String? = null,
    val body: String,
    val createdAtEpochMillis: Long = 0L,
) {
    init {
        require(seq >= 0L) { "seq must not be negative." }
        require(fromMemberId.isNotBlank()) { "fromMemberId must not be blank." }
    }
}

/** One durable task tracked on a tree's shared Swarm board stream. */
@ExperimentalAppServerApi
@Serializable
data class BoardTaskDto(
    val taskId: String,
    val title: String,
    val status: String,
    val ownerMemberId: String? = null,
    val summary: String? = null,
    val updatedAtEpochMillis: Long = 0L,
) {
    init {
        require(taskId.isNotBlank()) { "taskId must not be blank." }
        require(title.isNotBlank()) { "title must not be blank." }
        require(status.isNotBlank()) { "status must not be blank." }
    }
}

@ExperimentalAppServerApi
@Serializable
data class SwarmStatusParams(val sessionId: String) {
    init { require(sessionId.isNotBlank()) { "sessionId must not be blank." } }
}

@ExperimentalAppServerApi
@Serializable
data class SwarmStatusResult(
    val sessionId: String,
    val treeId: String,
    val boardHeadSeq: Long = 0L,
    val members: List<SwarmMemberDto> = emptyList(),
    val tasks: List<BoardTaskDto> = emptyList(),
    val stalled: Boolean = false,
)

@ExperimentalAppServerApi
@Serializable
data class SwarmBoardParams(
    val sessionId: String,
    val afterSeq: Long? = null,
    val limit: Int = 100,
) {
    init {
        require(sessionId.isNotBlank()) { "sessionId must not be blank." }
        require(afterSeq == null || afterSeq >= 0L) { "afterSeq must not be negative." }
        require(limit > 0) { "limit must be positive." }
    }
}

@ExperimentalAppServerApi
@Serializable
data class SwarmBoardResult(
    val sessionId: String,
    val treeId: String = "",
    val headSeq: Long = 0L,
    val messages: List<BoardMessageDto> = emptyList(),
    val tasks: List<BoardTaskDto> = emptyList(),
    val hasMore: Boolean = false,
)

@ExperimentalAppServerApi
@Serializable
data class SwarmPostParams(
    val sessionId: String,
    val body: String,
    val directedTo: String? = null,
) {
    init {
        require(sessionId.isNotBlank()) { "sessionId must not be blank." }
        require(body.isNotBlank()) { "body must not be blank." }
        require(directedTo == null || directedTo.trim().removePrefix("@").trim().isNotEmpty()) {
            "directedTo must identify a non-blank recipient."
        }
    }
}

@ExperimentalAppServerApi
@Serializable
data class SwarmPostResult(
    val sessionId: String,
    val treeId: String = "",
    val seq: Long,
    val mentions: List<String> = emptyList(),
    val broadcastAll: Boolean = false,
)

@ExperimentalAppServerApi
@Serializable
data class SwarmCloseParams(
    val sessionId: String,
    val memberId: String? = null,
    val reason: String? = null,
) {
    init {
        require(sessionId.isNotBlank()) { "sessionId must not be blank." }
        require(memberId == null || memberId.isNotBlank()) { "memberId must not be blank." }
    }
}

@ExperimentalAppServerApi
@Serializable
data class SwarmCloseResult(
    val sessionId: String,
    val closedMemberIds: List<String> = emptyList(),
)

/** Lossless Channel A notification pushed whenever a durable message or task commits on the Swarm board. */
@ExperimentalAppServerApi
@Serializable
data class BoardUpdatedNotification(
    val sessionId: String,
    val treeId: String,
    val headSeq: Long,
    val message: BoardMessageDto? = null,
    val task: BoardTaskDto? = null,
)

/** Lossless Channel A notification pushed whenever a Swarm member registers, parks, wakes, fails, or closes. */
@ExperimentalAppServerApi
@Serializable
data class SwarmRosterChangedNotification(
    val sessionId: String,
    val treeId: String,
    val headSeq: Long,
    val member: SwarmMemberDto,
    val reason: String = "updated",
)

/** Optional explicit member specification supplied to structured `swarm/launch`. */
@ExperimentalAppServerApi
@Serializable
data class SwarmLaunchMemberSpecDto(
    val name: String,
    val preset: String = "WORKER",
    val brief: String,
    val displayName: String? = null,
    val workspaceId: String? = null,
    val modelAlias: String? = null,
) {
    init {
        require(name.isNotBlank()) { "name must not be blank." }
        require(preset.isNotBlank()) { "preset must not be blank." }
        require(brief.isNotBlank()) { "brief must not be blank." }
    }
}

/** Structured RPC request to start a Swarm-coordinated turn without natural-language prompt wrappers. */
@ExperimentalAppServerApi
@Serializable
data class SwarmLaunchParams(
    val sessionId: String,
    val task: String,
    val members: List<SwarmLaunchMemberSpecDto> = emptyList(),
    val requestId: String? = null,
    val approvalMode: ApprovalMode? = null,
    val maxRounds: Int? = null,
    val deadlineMillis: Long? = null,
    val interactive: Boolean? = null,
    val maxToolCallsPerTurn: Int? = null,
    val reasoningEffort: String? = null,
) {
    init {
        require(sessionId.isNotBlank()) { "sessionId must not be blank." }
        require(task.isNotBlank()) { "task must not be blank." }
        require(requestId == null || requestId.isNotBlank()) { "requestId must not be blank." }
        require(maxToolCallsPerTurn == null || maxToolCallsPerTurn >= 1) { "maxToolCallsPerTurn must be >= 1." }
    }
}

@ExperimentalAppServerApi
@Serializable
data class SwarmLaunchResult(
    val sessionId: String,
    val treeId: String,
    val turnId: String,
    val configRevision: Long = 0L,
    val launchedMemberIds: List<String> = emptyList(),
)

/** Execution mode of one Ring-2 multi-agent assignment. */
@ExperimentalAppServerApi
@Serializable
enum class AssignmentModeDto { ONE_SHOT, PERSISTENT }

/** Durable lifecycle state of one Ring-2 multi-agent assignment. */
@ExperimentalAppServerApi
@Serializable
enum class AssignmentStateDto { CREATED, RUNNING, SETTLED, CONSUMED, CANCELLED }

/** Honest delivery outcome classification for one assignment attempt. */
@ExperimentalAppServerApi
@Serializable
enum class AssignmentResultStatusDto { SUCCEEDED, MISSING_RESULT, BLOCKED, FAILED, INTERRUPTED, CANCELLED }

@ExperimentalAppServerApi
@Serializable
data class AssignmentResultDto(
    val assignmentId: String,
    val attemptId: String,
    val childSessionId: String,
    val turnId: String? = null,
    val status: AssignmentResultStatusDto,
    val summary: String = "",
    val finalResponse: String = "",
    val errorCode: String? = null,
    val errorMessage: String? = null,
    val usage: UsageDto? = null,
    val boardMessageSeq: Long? = null,
    val missingResultReason: String? = null,
    val settledAtEpochMillis: Long = 0L,
)

@ExperimentalAppServerApi
@Serializable
data class AssignmentDto(
    val assignmentId: String,
    val treeId: String,
    val parentSessionId: String,
    val childSessionId: String,
    val mode: AssignmentModeDto,
    val handle: String,
    val displayName: String,
    val preset: String,
    val label: String? = null,
    val workspaceId: String? = null,
    val brief: String = "",
    val state: AssignmentStateDto = AssignmentStateDto.CREATED,
    val activeAttemptId: String? = null,
    val deliveryNamespace: String = "subagent",
    val deliveryId: String? = null,
    val latestResult: AssignmentResultDto? = null,
    val unconsumedCount: Int = 0,
    val cancelReason: String? = null,
    val createdAtEpochMillis: Long = 0L,
    val updatedAtEpochMillis: Long = 0L,
)

@ExperimentalAppServerApi
@Serializable
data class AssignmentListParams(
    val sessionId: String,
    val includeLegacy: Boolean = false,
) {
    init { require(sessionId.isNotBlank()) { "sessionId must not be blank." } }
}

@ExperimentalAppServerApi
@Serializable
data class AssignmentListResult(
    val sessionId: String,
    val treeId: String,
    val assignments: List<AssignmentDto> = emptyList(),
)

@ExperimentalAppServerApi
@Serializable
data class AssignmentReadParams(
    val sessionId: String,
    val assignmentId: String,
) {
    init {
        require(sessionId.isNotBlank()) { "sessionId must not be blank." }
        require(assignmentId.isNotBlank()) { "assignmentId must not be blank." }
    }
}

@ExperimentalAppServerApi
@Serializable
data class AssignmentReadResult(
    val sessionId: String,
    val treeId: String,
    val assignment: AssignmentDto? = null,
)

@ExperimentalAppServerApi
@Serializable
data class AssignmentAwaitParams(
    val sessionId: String,
    val assignmentId: String,
    val timeoutMillis: Long? = null,
) {
    init {
        require(sessionId.isNotBlank()) { "sessionId must not be blank." }
        require(assignmentId.isNotBlank()) { "assignmentId must not be blank." }
        require(timeoutMillis == null || timeoutMillis > 0L) { "timeoutMillis must be positive." }
    }
}

@ExperimentalAppServerApi
@Serializable
data class AssignmentAwaitResult(
    val sessionId: String,
    val assignmentId: String,
    val result: AssignmentResultDto? = null,
)

@ExperimentalAppServerApi
@Serializable
data class AssignmentCancelParams(
    val sessionId: String,
    val assignmentId: String,
    val reason: String? = null,
) {
    init {
        require(sessionId.isNotBlank()) { "sessionId must not be blank." }
        require(assignmentId.isNotBlank()) { "assignmentId must not be blank." }
    }
}

@ExperimentalAppServerApi
@Serializable
data class AssignmentCancelResult(
    val sessionId: String,
    val assignmentId: String,
    val cancelled: Boolean,
)

/** Lossless Channel A notification pushed whenever an assignment is created, settled, or cancelled. */
@ExperimentalAppServerApi
@Serializable
data class AssignmentUpdatedNotification(
    val sessionId: String,
    val treeId: String,
    val assignment: AssignmentDto,
    val result: AssignmentResultDto? = null,
)
