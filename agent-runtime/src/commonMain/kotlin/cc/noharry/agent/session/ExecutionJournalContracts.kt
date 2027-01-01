@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.session

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.ApprovalSource
import cc.noharry.agent.ApprovalState
import cc.noharry.agent.ItemStatus
import cc.noharry.agent.MessagePhase
import cc.noharry.agent.NoticeKind
import cc.noharry.agent.TurnError
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.Usage
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.spi.ToolSource
import cc.noharry.agent.spi.model.ModelRef
import cc.noharry.agent.spi.reliability.RuntimeCompletionOutcome
import cc.noharry.agent.spi.reliability.RuntimeCompletionSummary
import kotlinx.coroutines.flow.Flow

/** Domain-agnostic kernel classification of how a turn reached its terminal state. */
@ExperimentalAgentRuntimeApi
enum class CompletionOrigin {
    MODEL_FINAL,
    TOOL_PROPOSED,
    INTERRUPTED,
    FAILED,
    CRASH_REPAIRED,
    /** Pre-1.1 persisted `COMPLETED` turn without an explicit recorded origin (never assumed MODEL_FINAL). */
    LEGACY_UNKNOWN,
}

/** Authoritative persisted terminal outcome of one committed turn (redacted for host safety). */
@ExperimentalAgentRuntimeApi
data class CommittedTurnOutcome(
    val sessionId: SessionId,
    val turnId: TurnId,
    val status: TurnStatus,
    val finalResponse: String,
    val error: TurnError? = null,
    val usage: Usage? = null,
    val completion: RuntimeCompletionSummary? = null,
    val terminalSeq: Long = 0L,
    val origin: CompletionOrigin = CompletionOrigin.MODEL_FINAL,
)

/** Result of resolving a logical request or turn id against Ring-1 durable state and live admission. */
@ExperimentalAgentRuntimeApi
sealed interface TurnLookup {
    data object NotStarted : TurnLookup
    /** Turn is currently admitted (queued or actively running) in memory. */
    data class Running(val turnId: TurnId) : TurnLookup
    data class Finished(val outcome: CommittedTurnOutcome) : TurnLookup
    data class Indeterminate(val turnId: TurnId?, val reason: String) : TurnLookup
}

/** Public Ring-1 contract for idempotent request-to-turn resolution and committed outcome inspection. */
@ExperimentalAgentRuntimeApi
interface TurnOutcomeReader {
    suspend fun resolveRequest(sessionId: SessionId, requestId: String): TurnLookup
    suspend fun inspectTurn(sessionId: SessionId, turnId: TurnId): TurnLookup
}

/** Typed, forward-compatible, host-redacted projection of persisted Ring-1 session journal entries. */
@ExperimentalAgentRuntimeApi
sealed interface JournalEntry {
    val seq: Long
    val turnId: TurnId?
    val recordedAtEpochMillis: Long

    data class SessionCreated(
        override val seq: Long,
        override val turnId: TurnId? = null,
        override val recordedAtEpochMillis: Long,
        val parentSessionId: SessionId? = null,
        val title: String? = null,
        val workspaceId: String? = null,
        val scene: String? = null,
        val approvalPolicy: ApprovalPolicy? = null,
        val model: ModelRef? = null,
    ) : JournalEntry

    data class SessionForked(
        override val seq: Long,
        override val turnId: TurnId? = null,
        override val recordedAtEpochMillis: Long,
        val sourceSessionId: SessionId,
        val atTurnId: TurnId? = null,
    ) : JournalEntry

    data class TurnStarted(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val spanId: String,
        val inputText: String,
        val shown: String? = null,
        val requestId: String? = null,
    ) : JournalEntry

    data class SteerReceived(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val requestId: String,
        val text: String,
        val answering: String? = null,
        val shown: String? = null,
    ) : JournalEntry

    data class ModelRequestRecorded(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val round: Int,
        val modelId: String? = null,
        val providerId: String? = null,
        val headerDigest: String? = null,
        val compacted: Boolean = false,
        val beforeMessages: Int? = null,
        val afterMessages: Int? = null,
        val summaryChars: Int? = null,
        val compactionMode: String? = null,
        val beforeChars: Int? = null,
        val afterChars: Int? = null,
        val promptChars: Int? = null,
    ) : JournalEntry

    data class CompactionCheckpoint(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val round: Int,
        val mode: String,
        val summaryText: String,
        val compactedCount: Int,
        val summaryChars: Int = 0,
        val beforeChars: Int = 0,
        val afterChars: Int = 0,
        val summarizerUsage: Usage? = null,
    ) : JournalEntry

    data class AssistantMessage(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val text: String,
        val phase: MessagePhase,
        val reasoning: String? = null,
    ) : JournalEntry

    data class ToolStarted(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val callId: String,
        val tool: String,
        val source: ToolSource,
        val server: String? = null,
        val argumentsJson: String = "{}",
        val acting: Boolean = true,
        val providerId: String? = null,
        val operationId: String? = null,
        val requiredOnCall: Boolean = false,
        val approvedBy: ApprovalSource? = null,
        val aliasRemapped: Int = 0,
    ) : JournalEntry

    data class ToolResult(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val callId: String,
        val tool: String,
        val output: String,
        val status: ItemStatus,
        val errorCode: String? = null,
        val commitStatus: String? = null,
        val providerId: String? = null,
        val operationId: String? = null,
    ) : JournalEntry

    data class ApprovalAsked(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val approvalId: String,
        val callId: String,
        val tool: String,
        val argumentsJson: String,
        val domain: String,
        val reason: String,
        val alwaysAsk: Boolean = false,
        val expiresAtEpochMillis: Long? = null,
    ) : JournalEntry

    data class ApprovalDecided(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val approvalId: String,
        val state: ApprovalState,
        val scope: SessionApprovalScope? = null,
        val decidedBy: String,
        val reason: String? = null,
    ) : JournalEntry

    data class QuestionAsked(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val questionId: String,
        val text: String,
        val choices: List<String> = emptyList(),
        val async: Boolean = false,
        val expiresAtEpochMillis: Long? = null,
    ) : JournalEntry

    data class QuestionAnswered(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val questionId: String,
        val answerText: String,
    ) : JournalEntry

    data class UsageRecorded(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val usage: Usage,
        val isTerminal: Boolean = false,
        val round: Int? = null,
        val durationMillis: Long? = null,
        val firstEventMillis: Long? = null,
        val modelId: String? = null,
        val status: String? = null,
    ) : JournalEntry

    data class NoticeRecorded(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val kind: NoticeKind,
        val message: String,
    ) : JournalEntry

    data class TurnFinished(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val spanId: String,
        val status: TurnStatus,
        val finalResponse: String,
        val errorCode: String? = null,
        val errorMessage: String? = null,
        val recoverable: Boolean = false,
        val usage: Usage? = null,
        val outcome: RuntimeCompletionOutcome? = null,
        val unresolvedCodes: List<String> = emptyList(),
        val origin: CompletionOrigin = CompletionOrigin.LEGACY_UNKNOWN,
    ) : JournalEntry

    data class TurnRepaired(
        override val seq: Long,
        override val turnId: TurnId,
        override val recordedAtEpochMillis: Long,
        val spanId: String,
        val reason: String,
        val repairedCallIds: List<String> = emptyList(),
        val repairedApprovalIds: List<String> = emptyList(),
    ) : JournalEntry

    data class SessionClosed(
        override val seq: Long,
        override val turnId: TurnId? = null,
        override val recordedAtEpochMillis: Long,
        val reason: String,
    ) : JournalEntry

    data class Extension(
        override val seq: Long,
        override val turnId: TurnId? = null,
        override val recordedAtEpochMillis: Long,
        val namespace: String,
        val eventType: String,
        val payloadJson: String,
        val spanId: String? = null,
    ) : JournalEntry

    /** Read-only legacy projection for pre-1.1 `.flog` `v2.subagent.*` events during migration. */
    data class LegacySubagent(
        override val seq: Long,
        override val turnId: TurnId? = null,
        override val recordedAtEpochMillis: Long,
        val kind: String,
        val childSessionId: SessionId,
        val status: TurnStatus? = null,
        val reportKey: String? = null,
        val payload: String? = null,
        val deliveryId: String? = null,
        val callId: String? = null,
        val label: String? = null,
        val usage: Usage? = null,
        val errorMessage: String? = null,
    ) : JournalEntry

    data class Unknown(
        override val seq: Long,
        override val turnId: TurnId? = null,
        override val recordedAtEpochMillis: Long,
        val rawType: String,
    ) : JournalEntry
}

/** Paginated slice of typed [JournalEntry] records for one session. */
@ExperimentalAgentRuntimeApi
data class JournalPage(
    val entries: List<JournalEntry>,
    val nextAfterSeq: Long,
    val hasMore: Boolean,
)

/** Public Ring-1 contract for typed session journal reads and lossless observation (no raw `v2.*` parsing). */
@ExperimentalAgentRuntimeApi
interface ExecutionJournal {
    suspend fun read(sessionId: SessionId, afterSeq: Long = 0L, limit: Int = 200): JournalPage
    fun observe(sessionId: SessionId, afterSeq: Long = 0L): Flow<JournalEntry>
}
