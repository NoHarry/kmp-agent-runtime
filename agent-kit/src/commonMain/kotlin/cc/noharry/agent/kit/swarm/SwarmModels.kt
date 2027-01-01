package cc.noharry.agent.kit.swarm

import cc.noharry.agent.kit.board.BoardMemberRecord
import cc.noharry.agent.kit.board.BoardMemberState
import cc.noharry.agent.kit.board.BoardMessage
import cc.noharry.agent.kit.board.BoardSnapshot
import cc.noharry.agent.kit.board.BoardWakeReservation
import cc.noharry.agent.kit.execution.AssignmentResultStatus
import cc.noharry.agent.kit.subagent.AgentHostProfileCeiling
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.subagent.AgentProfilePolicy
import cc.noharry.agent.kit.subagent.WorkspaceIsolationMode
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.store.StoredEvent
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.flow.Flow
import kotlinx.serialization.Serializable

/** Configuration and guardrails for pure-KMP [SwarmCoordinator]. */
@ExperimentalAgentRuntimeApi
data class SwarmConfig(
    val maxActiveMembers: Int = 6,
    val maxDepth: Int = AgentProfilePolicy.MAX_SPAWN_DEPTH_HARD_CAP,
    val stallTimeoutMillis: Long = 120_000L,
    val maxWakeBatchSize: Int = 20,
    val maxWakeBatchChars: Int = 16_000,
    val defaultMentionsOnly: Boolean = true,
    val hostProfileCeiling: AgentHostProfileCeiling = AgentHostProfileCeiling(),
) {
    init {
        require(maxActiveMembers >= 1) { "maxActiveMembers must be >= 1." }
        require(maxDepth in 0..AgentProfilePolicy.MAX_SPAWN_DEPTH_HARD_CAP) {
            "maxDepth must be in 0..${AgentProfilePolicy.MAX_SPAWN_DEPTH_HARD_CAP}."
        }
        require(stallTimeoutMillis >= 1L) { "stallTimeoutMillis must be >= 1." }
        require(maxWakeBatchSize >= 1) { "maxWakeBatchSize must be >= 1." }
        require(maxWakeBatchChars >= 256) { "maxWakeBatchChars must be >= 256." }
    }
}

/**
 * Specification for adding a persistent member to a tree's swarm roster.
 * Accepts any non-blank human-friendly [name] / [displayName]; the coordinator normalizes a canonical
 * collision-free `@handle` automatically rather than rejecting the model with regex errors.
 */
@ExperimentalAgentRuntimeApi
data class SwarmMemberSpec(
    val name: String,
    val preset: AgentPreset = AgentPreset.WORKER,
    val brief: String,
    val workspaceId: String? = null,
    val userProfileMarkdown: String? = null,
    val projectProfileMarkdown: String? = null,
    val authorizationJson: String? = null,
    val initialPromptOverride: String? = null,
    val displayName: String = name,
    val operationIdOverride: cc.noharry.agent.store.OperationId? = null,
) {
    init {
        require(name.isNotBlank()) { "Swarm member name must not be blank." }
        require(!cc.noharry.agent.kit.execution.HandleNormalizer.isReserved(name)) {
            "Swarm member name '$name' is reserved."
        }
        require(brief.isNotBlank()) { "Swarm member brief must not be blank." }
    }
}

/** Point-in-time status of one member in a swarm roster, enriched with authoritative [AssignmentResult] state. */
@ExperimentalAgentRuntimeApi
@Serializable
data class SwarmMemberStatus(
    val memberId: String,
    val name: String,
    val preset: AgentPreset,
    val sessionId: String,
    val workspaceId: String? = null,
    val state: BoardMemberState,
    val generation: Long = 0L,
    val parkedSinceSeq: Long? = null,
    val mentionsOnly: Boolean = true,
    val lastActivityEpochMillis: Long = 0L,
    val activeTurnId: String? = null,
    val closeReason: String? = null,
    val displayName: String = name,
    val assignmentId: String? = null,
    val latestResultStatus: AssignmentResultStatus? = null,
    val latestResultSummary: String? = null,
    val missingResultReason: String? = null,
)

/** Projected swarm roster & deterministic stall health summary for a session tree. */
@ExperimentalAgentRuntimeApi
@Serializable
data class SwarmStatusSnapshot(
    val treeId: String,
    val headSeq: Long,
    val members: List<SwarmMemberStatus>,
    val activeRunningCount: Int,
    val parkedCount: Int,
    val openTaskCount: Int,
    val pendingWakeCount: Int,
    val stalled: Boolean = false,
    val stallReason: String? = null,
)

/** Deterministic 0-token stall report emitted when a swarm makes no progress beyond `stallTimeoutMillis`. */
@ExperimentalAgentRuntimeApi
@Serializable
data class SwarmStallReport(
    val treeId: String,
    val headSeq: Long,
    val detectedAtEpochMillis: Long,
    val reason: String,
    val idleMemberIds: List<String>,
    val openTaskIds: List<String>,
)

/** Structured request delivered to host authorization providers on `swarm_add`. */
@ExperimentalAgentRuntimeApi
data class SwarmAuthorizationRequest(
    val treeId: TreeId,
    val callerSessionId: SessionId,
    val callerTurnId: TurnId? = null,
    val preset: AgentPreset,
    val resolvedPolicy: AgentProfilePolicy,
)

/** Context delivered to [SwarmWakeBindingFactory] on every member launch/wake including crash recovery. */
@ExperimentalAgentRuntimeApi
data class SwarmWakeContext(
    val treeId: TreeId,
    val member: BoardMemberRecord,
    val policy: AgentProfilePolicy,
    val reservation: BoardWakeReservation? = null,
    val messages: List<BoardMessage> = emptyList(),
    val authorizationJson: String? = member.authorizationJson,
    val requestId: String? = null,
)

/** Host seam constructing a [TurnExecutionBinding] for each swarm member attempt/wake. */
@ExperimentalAgentRuntimeApi
fun interface SwarmWakeBindingFactory {
    suspend fun buildWakeBinding(context: SwarmWakeContext): TurnExecutionBinding?
}

/** Host seam resolving/provisioning workspace isolation (e.g. git worktrees) when adding a member. */
@ExperimentalAgentRuntimeApi
fun interface SwarmWorkspaceProvisioner {
    suspend fun resolveWorkspaceId(
        treeId: TreeId,
        memberName: String,
        preset: AgentPreset,
        isolation: WorkspaceIsolationMode,
        requestedWorkspaceId: String?,
        parallelWriterCount: Int,
    ): String?
}

/** Lossless live-push seam observing board stream events. */
@ExperimentalAgentRuntimeApi
fun interface BoardStreamObserver {
    fun observe(treeId: TreeId, streamId: cc.noharry.agent.store.StreamId, afterSeq: Long): Flow<StoredEvent>
}

/** Optional host observer receiving lossless board/roster push callbacks. */
@ExperimentalAgentRuntimeApi
interface SwarmEventListener {
    suspend fun onBoardUpdated(treeId: TreeId, snapshot: BoardSnapshot) {}
    suspend fun onRosterChanged(treeId: TreeId, status: SwarmStatusSnapshot) {}
    suspend fun onStallDetected(report: SwarmStallReport) {}
}

/** Result returned when settling & parking a member via `report_and_park`. */
@ExperimentalAgentRuntimeApi
data class SwarmParkResult(
    val memberId: String,
    val generation: Long,
    val parkedSinceSeq: Long,
    val mentionsOnly: Boolean,
    val hasImmediateUnread: Boolean,
    val boardMessageSeq: Long? = null,
)

/** Exact single-pass wake batch selection and rendered prompt guaranteeing 1:1 correspondence. */
@ExperimentalAgentRuntimeApi
internal data class WakeRenderPlan(
    val messages: List<BoardMessage>,
    val prompt: String,
)

/** Deterministic helper formatting initial briefs and bounded delta wake prompts. */
@ExperimentalAgentRuntimeApi
internal object SwarmPromptFormatter {
    private const val MIN_FULL_FOOTER_LINE_ROOM = 64
    private const val MIN_COMPACT_FOOTER_LINE_ROOM = 32

    fun formatInitialBrief(handle: String, displayName: String, preset: AgentPreset, brief: String, memberId: String, headSeq: Long): String = buildString {
        appendLine("You are swarm member '@$handle' ($displayName, id=$memberId, preset=${preset.name}).")
        appendLine("Board head seq at assignment: #$headSeq.")
        appendLine()
        appendLine("Assignment:")
        appendLine(brief)
        appendLine()
        append("When finished or blocked, call `report_and_park` with your concise `report` summary (or reply clearly with your final findings). Use `post_message` only when sharing live progress or coordinating with peers.")
    }

    fun planWakeBatch(
        member: BoardMemberRecord,
        unread: List<BoardMessage>,
        maxBatchSize: Int,
        maxBatchChars: Int,
        extraRemainingUnread: Int = 0,
    ): WakeRenderPlan {
        val visible = unread.filter { it.isVisibleTo(member.memberId) }
        if (visible.isEmpty()) return WakeRenderPlan(emptyList(), "")
        val first = visible.first()
        val h1 = wakeHeader(member, 1)
        val f1 = selectWakeFooter(maxBatchChars, h1.length, (visible.size - 1) + extraRemainingUnread, first.seq)
        val firstPrefix = messagePrefix(first)
        val bodyBudget1 = (maxBatchChars - h1.length - f1.length - firstPrefix.length - 1).coerceAtLeast(0)
        val firstBody = truncateSurrogateSafe(first.body, bodyBudget1)
        val firstLine = "$firstPrefix$firstBody\n"
        val selected = mutableListOf(first); val lines = mutableListOf(firstLine); var linesLen = firstLine.length
        if (firstBody == first.body) {
            for (i in 1 until minOf(visible.size, maxBatchSize)) {
                val m = visible[i]; val line = "${messagePrefix(m)}${m.body}\n"
                val nextCount = selected.size + 1
                val nextH = wakeHeader(member, nextCount)
                val nextF = selectWakeFooter(maxBatchChars, nextH.length, (visible.size - nextCount) + extraRemainingUnread, m.seq)
                if (nextH.length + linesLen + line.length + nextF.length > maxBatchChars) break
                selected += m; lines += line; linesLen += line.length
            }
        }
        val finalH = wakeHeader(member, selected.size)
        val finalF = selectWakeFooter(maxBatchChars, finalH.length, (visible.size - selected.size) + extraRemainingUnread, selected.last().seq)
        val rendered = buildString(finalH.length + linesLen + finalF.length) { append(finalH); lines.forEach(::append); append(finalF) }
        return WakeRenderPlan(selected, if (rendered.length <= maxBatchChars) rendered else truncateSurrogateSafe(rendered, maxBatchChars))
    }

    fun formatReservedWake(
        member: BoardMemberRecord,
        messages: List<BoardMessage>,
        maxBatchChars: Int,
        extraRemainingUnread: Int = 0,
    ): String {
        val visible = messages.filter { it.isVisibleTo(member.memberId) }
        if (visible.isEmpty()) return ""
        if (visible.size == 1) return planWakeBatch(member, visible, 1, maxBatchChars, extraRemainingUnread).prompt
        val header = wakeHeader(member, visible.size)
        val lines = visible.map { "${messagePrefix(it)}${it.body}\n" }
        val linesLen = lines.sumOf { it.length }
        val footer = pickFittingFooter(maxBatchChars, header.length + linesLen, extraRemainingUnread, visible.last().seq)
        val rendered = buildString(header.length + linesLen + footer.length) { append(header); lines.forEach(::append); append(footer) }
        return if (rendered.length <= maxBatchChars) rendered else truncateSurrogateSafe(rendered, maxBatchChars)
    }

    private fun wakeHeader(member: BoardMemberRecord, count: Int): String =
        "Swarm wakeup for '@${member.name}' (generation=${member.generation}, newMessages=$count):\n"

    private fun messagePrefix(m: BoardMessage): String {
        val tag = if (m.directedTo != null) " [directed]" else if (m.broadcastAll) " [@all]" else ""
        return "- #${m.seq} ${m.fromName}$tag: "
    }

    private fun selectWakeFooter(maxBatchChars: Int, headerLen: Int, omitted: Int, lastSeq: Long): String {
        val full = fullFooter(omitted, lastSeq)
        if (headerLen + full.length + MIN_FULL_FOOTER_LINE_ROOM <= maxBatchChars) return full
        val compact = compactFooter(omitted, lastSeq)
        return if (headerLen + compact.length + MIN_COMPACT_FOOTER_LINE_ROOM <= maxBatchChars) compact else ""
    }

    private fun pickFittingFooter(maxBatchChars: Int, usedLen: Int, omitted: Int, lastSeq: Long): String {
        val full = fullFooter(omitted, lastSeq)
        if (usedLen + full.length <= maxBatchChars) return full
        val compact = compactFooter(omitted, lastSeq)
        return if (usedLen + compact.length <= maxBatchChars) compact else ""
    }

    private fun fullFooter(omitted: Int, lastSeq: Long): String = buildString {
        if (omitted > 0) appendLine("($omitted additional unread messages queued for subsequent wakes; call read_board with since=$lastSeq.)")
        append("Act on the new assignment and call `report_and_park` with your concise `report` summary when done.")
    }

    private fun compactFooter(omitted: Int, lastSeq: Long): String =
        (if (omitted > 0) "($omitted more unread; since=$lastSeq)\n" else "") + "Call report_and_park with your summary when done."

    internal fun truncateSurrogateSafe(text: String, maxChars: Int, suffix: String = " [truncated]"): String {
        if (text.length <= maxChars) return text
        if (maxChars <= 0) return ""
        if (maxChars <= suffix.length) return suffix.take(maxChars)
        var cut = maxChars - suffix.length
        if (cut > 0 && text[cut - 1].isHighSurrogate()) cut--
        return text.substring(0, cut.coerceAtLeast(0)) + suffix
    }
}
