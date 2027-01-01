@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.swarm

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.kit.board.BoardClaimResult
import cc.noharry.agent.kit.board.BoardMutationResult
import cc.noharry.agent.kit.board.BoardTaskStatus
import cc.noharry.agent.kit.execution.DeliveryClaimOutcome
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.subagent.AgentPresets
import cc.noharry.agent.kit.subagent.AgentProfileLoader
import cc.noharry.agent.session.ConsumptionReceipt
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolInitializeContext
import cc.noharry.agent.spi.ToolInitializeResult
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.ToolProviderStatus
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.intOrNull
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put

/**
 * Pure-KMP Ring-2 [ToolProvider] exposing clean Swarm collaboration tools built solely over
 * [SwarmCoordinator] and Ring-1's public `SessionTree` (zero `SessionStore` dependency):
 * - Separates read-only `wait_for_updates` (coordinator) from mutating `report_and_park` (worker) & `await_results` (coordinator, atomic BC-3 `ConsumptionReceipt`).
 * - Accepts human-friendly member names (normalized into canonical handles while preserving `display_name`).
 */
@ExperimentalAgentRuntimeApi
class SwarmToolProvider(
    private val runtime: AgentRuntime,
    private val coordinator: SwarmCoordinator,
    override val providerId: String = DEFAULT_PROVIDER_ID,
    private val authorizationSupplier: (suspend (TreeId, SessionId, AgentPreset) -> String?)? = null,
    private val authorizationProvider: (suspend (SwarmAuthorizationRequest) -> String?)? = null,
    private val profileLoader: (suspend (name: String?, preset: AgentPreset) -> Pair<String?, String?>)? = null,
) : ToolProvider {
    override val providerConcurrency: ProviderConcurrencyDeclaration =
        ProviderConcurrencyDeclaration.threadSafe(64)

    override suspend fun initialize(context: ToolInitializeContext): ToolInitializeResult =
        ToolInitializeResult(ToolProviderStatus.CONNECTED)

    override suspend fun listTools(): List<ToolDescriptor> = DESCRIPTORS

    override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
        val args = runCatching { Json.parseToJsonElement(argumentsJson) as? JsonObject }.getOrNull()
            ?: return fail("INVALID_ARGUMENTS", "Tool arguments must be a JSON object.")
        val callerSession = SessionId(context.sessionId)
        val treeId = runCatching { runtime.sessionTree.inspect(callerSession).treeId }.getOrNull()
            ?: return fail("SESSION_NOT_FOUND", "Unknown session '${callerSession.value}'.")
        return try {
            dispatch(toolName, args, treeId, callerSession, context)
        } catch (c: CancellationException) {
            throw c
        } catch (err: Throwable) {
            fail("SWARM_TOOL_ERROR", err.message ?: err::class.simpleName ?: "Swarm error")
        }
    }

    private suspend fun dispatch(
        toolName: String, args: JsonObject, treeId: TreeId, caller: SessionId, ctx: ToolCallContext,
    ): ToolCallResult = when (toolName) {
        TOOL_SWARM_ADD -> handleSwarmAdd(treeId, caller, ctx, args)
        TOOL_SWARM_STATUS -> handleSwarmStatus(treeId)
        TOOL_SWARM_CLOSE -> handleSwarmClose(treeId, caller, args)
        TOOL_POST_MESSAGE -> handlePostMessage(treeId, caller, args)
        TOOL_READ_BOARD -> handleReadBoard(treeId, caller, args)
        TOOL_WAIT_FOR_UPDATES -> handleWaitForUpdates(treeId, caller, args)
        TOOL_REPORT_AND_PARK -> handleReportAndPark(treeId, caller, ctx, args)
        TOOL_AWAIT_RESULTS -> handleAwaitResults(treeId, caller, ctx, args)
        TOOL_TASK_CREATE -> handleTaskCreate(treeId, caller, args)
        TOOL_TASK_CLAIM -> handleTaskClaim(treeId, caller, args)
        TOOL_TASK_UPDATE -> handleTaskUpdate(treeId, caller, args)
        else -> fail("UNKNOWN_TOOL", "Unknown swarm tool '$toolName'.")
    }

    private suspend fun handleSwarmAdd(treeId: TreeId, caller: SessionId, ctx: ToolCallContext, args: JsonObject): ToolCallResult {
        val name = args.str("name") ?: return fail("MISSING_NAME", "'name' is required.")
        val brief = args.str("brief") ?: return fail("MISSING_BRIEF", "'brief' is required.")
        val preset = args.str("preset")?.let {
            AgentPresets.parsePreset(it) ?: return fail("INVALID_PRESET", "Unsupported preset '$it'.")
        } ?: AgentPreset.WORKER
        val loaded = profileLoader?.invoke(name, preset)
        val userMd = loaded?.first ?: args.str("user_profile")
        val projectMd = loaded?.second ?: args.str("project_profile")
        val resolvedPolicy = AgentProfileLoader.resolveProfile(preset, userMd, projectMd, coordinator.config.hostProfileCeiling)
        val callerTurnId = ctx.turnId ?: ctx.requestId.takeIf(String::isNotBlank)?.let(::TurnId)
        val authJson = authorizationProvider?.invoke(SwarmAuthorizationRequest(treeId, caller, callerTurnId, preset, resolvedPolicy))
            ?: authorizationSupplier?.invoke(treeId, caller, preset)
        val spec = SwarmMemberSpec(
            name = name, preset = preset, brief = brief, workspaceId = args.str("workspace"),
            userProfileMarkdown = userMd, projectProfileMarkdown = projectMd, authorizationJson = authJson,
            displayName = args.str("display_name") ?: name,
        )
        val status = coordinator.addMember(treeId, caller, spec)
        val payload = buildJsonObject {
            put("ok", true); put("member_id", status.memberId); put("name", status.name)
            put("handle", status.name); put("display_name", status.displayName)
            status.assignmentId?.let { put("assignment_id", it) }
            put("preset", status.preset.name); put("session_id", status.sessionId); put("state", status.state.name)
            status.workspaceId?.let { put("workspace_id", it) }
        }.toString()
        return ToolCallResult(true, payload)
    }

    private suspend fun handleSwarmStatus(treeId: TreeId): ToolCallResult {
        val st = coordinator.status(treeId)
        val payload = buildJsonObject {
            put("ok", true); put("tree_id", st.treeId); put("head_seq", st.headSeq)
            put("active_running", st.activeRunningCount); put("parked", st.parkedCount)
            put("open_tasks", st.openTaskCount); put("stalled", st.stalled)
            st.stallReason?.let { put("stall_reason", it) }
            put("members", buildJsonArray {
                st.members.forEach { m ->
                    add(buildJsonObject {
                        put("member_id", m.memberId); put("name", m.name); put("handle", m.name)
                        put("display_name", m.displayName); m.assignmentId?.let { put("assignment_id", it) }
                        put("preset", m.preset.name); put("session_id", m.sessionId); put("state", m.state.name)
                        put("generation", m.generation); m.parkedSinceSeq?.let { put("parked_since_seq", it) }
                        m.latestResultStatus?.let { put("result_status", it.name) }
                        m.missingResultReason?.let { put("missing_result_reason", it) }
                    })
                }
            })
        }.toString()
        return ToolCallResult(true, payload)
    }

    private suspend fun handleSwarmClose(treeId: TreeId, caller: SessionId, args: JsonObject): ToolCallResult {
        val target = args.str("name") ?: args.str("member_id") ?: return fail("MISSING_TARGET", "'name' is required.")
        val snap = coordinator.board.snapshot(treeId)
        val member = snap.activeMemberByName(target) ?: snap.members[target]
            ?: return fail("MEMBER_NOT_FOUND", "Swarm member '$target' not found.")
        val childNode = runCatching { runtime.sessionTree.inspect(SessionId(member.sessionId)) }.getOrNull()
        val isCoordinator = caller.value == treeId.value
        val isCreator = childNode?.parentId == caller
        if (!isCoordinator && !isCreator) {
            return fail("UNAUTHORIZED_CLOSE", "Only the coordinator or spawning parent session may close swarm member '${member.name}'.")
        }
        val closed = coordinator.closeMember(treeId, member.memberId, args.str("reason") ?: "closed")
        return if (closed) ToolCallResult(true, buildJsonObject { put("ok", true); put("closed", target) }.toString())
        else fail("MEMBER_NOT_FOUND", "Swarm member '$target' not found.")
    }

    private suspend fun handlePostMessage(treeId: TreeId, caller: SessionId, args: JsonObject): ToolCallResult {
        val text = args.str("text") ?: args.str("body") ?: return fail("MISSING_TEXT", "'text' is required.")
        val recipient = args["directed_to"]?.let { value ->
            if (value !is JsonPrimitive || !value.isString || value.content.trim().removePrefix("@").isBlank()) {
                return fail("BOARD_INVALID_RECIPIENT", "'directed_to' must identify a recipient.")
            }
            value.content
        }
        return when (val res = coordinator.postMessage(treeId, caller, text, directedTo = recipient)) {
            is BoardMutationResult.Applied -> ToolCallResult(true, buildJsonObject { put("ok", true); put("seq", res.assignedSeq) }.toString())
            is BoardMutationResult.Rejected -> fail(res.code, res.reason)
        }
    }

    private suspend fun handleReadBoard(treeId: TreeId, caller: SessionId, args: JsonObject): ToolCallResult {
        val snap = coordinator.board.snapshot(treeId)
        val callerMemberId = snap.memberBySessionId(caller.value)?.memberId ?: if (caller.value == treeId.value) "coordinator" else caller.value
        val seqs = (args["seqs"] as? JsonArray)?.mapNotNull { (it as? JsonPrimitive)?.longOrNull }
        val msgs = if (!seqs.isNullOrEmpty()) snap.messagesBySeqs(callerMemberId, seqs)
        else snap.visibleMessagesFor(callerMemberId, args.long("since") ?: 0L, (args.int("limit") ?: 20).coerceIn(1, 100))
        val payload = buildJsonObject {
            put("ok", true); put("head_seq", snap.headSeq)
            put("messages", buildJsonArray {
                msgs.forEach { m ->
                    add(buildJsonObject {
                        put("seq", m.seq); put("from", m.fromName); put("from_member_id", m.fromMemberId)
                        put("mentions", buildJsonArray { m.mentions.forEach { add(JsonPrimitive(it)) } })
                        put("broadcast_all", m.broadcastAll); m.directedTo?.let { put("directed_to", it) }; put("text", m.body)
                    })
                }
            })
        }.toString()
        return ToolCallResult(true, payload)
    }

    private suspend fun handleWaitForUpdates(treeId: TreeId, caller: SessionId, args: JsonObject): ToolCallResult {
        if (coordinator.board.snapshot(treeId).memberBySessionId(caller.value) != null) {
            return fail("USE_REPORT_AND_PARK", "Swarm members must call 'report_and_park' (with a 'report' summary) to finish and park; 'wait_for_updates' is read-only for the coordinator.")
        }
        if (caller.value != treeId.value) {
            return fail("UNAUTHORIZED_WAIT_FOR_UPDATES", "Only the coordinator session may call 'wait_for_updates'.")
        }
        val sinceSeq = args.long("since_seq") ?: args.long("since")
        val timeoutMs = args.int("timeout_seconds")?.toLong()?.times(1_000L) ?: DEFAULT_COORDINATOR_WAIT_MS
        val res = awaitCoordinatorSwarmUpdate(coordinator, treeId, sinceSeq, timeoutMs)
        val json = buildJsonObject {
            put("ok", true); put("role", "coordinator"); put("head_seq", res.headSeq)
            put("timed_out", res.timedOut); put("active_running", res.activeRunningCount); put("parked", res.parkedCount)
            put("messages", buildJsonArray {
                res.messages.forEach { m ->
                    add(buildJsonObject {
                        put("seq", m.seq); put("from", m.fromName); put("from_member_id", m.fromMemberId)
                        put("broadcast_all", m.broadcastAll); m.directedTo?.let { put("directed_to", it) }; put("text", m.body)
                    })
                }
            })
            put("settled_results", buildJsonArray {
                res.settledResults.forEach { r ->
                    add(buildJsonObject {
                        put("assignment_id", r.assignmentId); put("child_session_id", r.childSessionId)
                        put("status", r.status.name); put("output", r.effectiveOutput())
                        r.boardMessageSeq?.let { put("board_seq", it) }
                        r.missingResultReason?.let { put("missing_result_reason", it) }
                    })
                }
            })
        }.toString()
        return ToolCallResult(success = true, resultJson = json)
    }

    private suspend fun handleReportAndPark(treeId: TreeId, caller: SessionId, ctx: ToolCallContext, args: JsonObject): ToolCallResult {
        val mentionsOnly = args.bool("mentions_only") ?: coordinator.config.defaultMentionsOnly
        val turnId = ctx.turnId ?: ctx.requestId.takeIf(String::isNotBlank)?.let(::TurnId)
        val parked = coordinator.reportAndPark(treeId, caller, args.str("report") ?: args.str("summary"), args.long("since_seq"), mentionsOnly, turnId)
        val json = buildJsonObject {
            put("ok", true); put("parked", true); put("member_id", parked.memberId)
            put("generation", parked.generation); put("since_seq", parked.parkedSinceSeq)
            put("mentions_only", parked.mentionsOnly); put("has_immediate_unread", parked.hasImmediateUnread)
            parked.boardMessageSeq?.let { put("board_seq", it) }
        }.toString()
        return ToolCallResult(
            success = true, resultJson = json, proposeTurnCompletion = true,
            proposedCompletionText = "Reported and parked on swarm board at seq #${parked.parkedSinceSeq} (generation=${parked.generation}).",
        )
    }

    private suspend fun handleAwaitResults(treeId: TreeId, caller: SessionId, ctx: ToolCallContext, args: JsonObject): ToolCallResult {
        if (caller.value != treeId.value) {
            return fail("UNAUTHORIZED_AWAIT_RESULTS", "Only the coordinator session may call 'await_results'.")
        }
        val targets = (args["members"] as? JsonArray)?.mapNotNull { (it as? JsonPrimitive)?.contentOrNull?.trim()?.takeIf(String::isNotEmpty) }.orEmpty()
        val timeoutMs = args.int("timeout_seconds")?.toLong()?.times(1_000L) ?: DEFAULT_COORDINATOR_WAIT_MS
        val pairs = coordinator.awaitResults(treeId, targets, timeoutMs)
        val receipts = mutableListOf<ConsumptionReceipt>()
        val inv = ctx.invocationRef
        if (inv != null) {
            for ((_, r) in pairs) {
                val tok = "ack:${ctx.turnId?.value ?: ctx.requestId}:${inv.operationId.ifBlank { inv.callId }}:${r.assignmentId}:${r.attemptId}"
                when (val claim = coordinator.executionService.claimDeliveryForConsumptionResult(treeId, r.assignmentId, caller.value, tok, expectedAttemptId = r.attemptId)) {
                    is DeliveryClaimOutcome.Claimed -> receipts += claim.claim.toConsumptionReceipt(inv, completeWork = true)
                    DeliveryClaimOutcome.NoPendingDelivery -> Unit
                    is DeliveryClaimOutcome.Failed -> return fail("DELIVERY_CLAIM_FAILED", "Failed to claim delivery ACK for '${r.assignmentId}' attempt '${r.attemptId}': ${claim.code} (${claim.reason})")
                }
            }
        }
        val json = buildJsonObject {
            put("ok", true)
            put("results", buildJsonArray {
                pairs.forEach { (m, r) ->
                    add(buildJsonObject {
                        put("member_id", m.memberId); put("handle", m.name); put("display_name", m.displayName)
                        put("assignment_id", r.assignmentId); put("child_session_id", r.childSessionId)
                        put("status", r.status.name); put("output", r.effectiveOutput())
                        put("completion_origin", r.completionOrigin); r.boardMessageSeq?.let { put("board_seq", it) }
                        r.errorMessage?.let { put("error", it) }; r.missingResultReason?.let { put("missing_result_reason", it) }
                    })
                }
            })
        }.toString()
        return ToolCallResult(success = true, resultJson = json, consumptionReceipts = receipts)
    }

    private suspend fun handleTaskCreate(treeId: TreeId, caller: SessionId, args: JsonObject): ToolCallResult {
        val taskId = args.str("task_id") ?: return fail("MISSING_TASK_ID", "'task_id' is required.")
        val title = args.str("title") ?: return fail("MISSING_TITLE", "'title' is required.")
        val actor = resolveActorName(treeId, caller)
        return when (val r = coordinator.board.createTask(treeId, taskId, title, args.str("description").orEmpty(), actor)) {
            is BoardMutationResult.Applied -> ToolCallResult(true, buildJsonObject { put("ok", true); put("task_id", taskId); put("head_seq", r.headSeq) }.toString())
            is BoardMutationResult.Rejected -> fail(r.code, r.reason)
        }
    }

    private suspend fun handleTaskClaim(treeId: TreeId, caller: SessionId, args: JsonObject): ToolCallResult {
        val taskId = args.str("task_id") ?: return fail("MISSING_TASK_ID", "'task_id' is required.")
        val version = args.long("expected_version") ?: 1L
        val actor = resolveActorName(treeId, caller)
        return when (val r = coordinator.board.claimTask(treeId, taskId, actor, version)) {
            is BoardClaimResult.Claimed -> ToolCallResult(true, buildJsonObject { put("ok", true); put("task_id", taskId); put("assignee", actor); put("version", r.task.version) }.toString())
            is BoardClaimResult.AlreadyClaimed -> fail(r.code, "Task '$taskId' already claimed by '${r.currentAssignee}'.")
            is BoardClaimResult.VersionConflict -> fail(r.code, "Task '$taskId' version conflict: expected ${r.expectedVersion}, actual ${r.currentVersion}.")
            is BoardClaimResult.NotFound -> fail(r.code, "Task '$taskId' not found.")
            is BoardClaimResult.CommitFailed -> fail("BOARD_COMMIT_FAILED", r.reason)
        }
    }

    private suspend fun handleTaskUpdate(treeId: TreeId, caller: SessionId, args: JsonObject): ToolCallResult {
        val taskId = args.str("task_id") ?: return fail("MISSING_TASK_ID", "'task_id' is required.")
        val version = args.long("expected_version") ?: return fail("MISSING_VERSION", "'expected_version' is required.")
        val status = args.str("status")?.let { runCatching { BoardTaskStatus.valueOf(it.uppercase()) }.getOrNull() ?: return fail("INVALID_STATUS", "Unknown status '$it'.") }
        val actor = resolveActorName(treeId, caller)
        return when (val r = coordinator.board.updateTask(treeId, taskId, actor, version, status, args.str("notes"), args.str("assignee"), args.bool("clear_assignee") ?: false)) {
            is BoardMutationResult.Applied -> ToolCallResult(true, buildJsonObject { put("ok", true); put("task_id", taskId); put("head_seq", r.headSeq) }.toString())
            is BoardMutationResult.Rejected -> fail(r.code, r.reason)
        }
    }

    private suspend fun resolveActorName(treeId: TreeId, caller: SessionId): String =
        coordinator.board.snapshot(treeId).memberBySessionId(caller.value)?.name ?: caller.value

    private fun fail(code: String, message: String): ToolCallResult =
        ToolCallResult(false, buildJsonObject { put("ok", false); put("code", code); put("message", message) }.toString())

    private fun JsonObject.str(k: String): String? = (this[k] as? JsonPrimitive)?.contentOrNull?.trim()?.takeIf { it.isNotEmpty() }
    private fun JsonObject.long(k: String): Long? = (this[k] as? JsonPrimitive)?.longOrNull
    private fun JsonObject.int(k: String): Int? = (this[k] as? JsonPrimitive)?.intOrNull
    private fun JsonObject.bool(k: String): Boolean? = (this[k] as? JsonPrimitive)?.booleanOrNull

    companion object {
        const val DEFAULT_PROVIDER_ID: String = "swarm"
        const val TOOL_SWARM_ADD = "swarm_add"
        const val TOOL_SWARM_STATUS = "swarm_status"
        const val TOOL_SWARM_CLOSE = "swarm_close"
        const val TOOL_POST_MESSAGE = "post_message"
        const val TOOL_READ_BOARD = "read_board"
        const val TOOL_WAIT_FOR_UPDATES = "wait_for_updates"
        const val TOOL_REPORT_AND_PARK = "report_and_park"
        const val TOOL_AWAIT_RESULTS = "await_results"
        const val TOOL_TASK_CREATE = "board_task_create"
        const val TOOL_TASK_CLAIM = "board_task_claim"
        const val TOOL_TASK_UPDATE = "board_task_update"

        val INTERNAL_COORDINATION_TOOLS: Set<String> = setOf(
            TOOL_POST_MESSAGE, TOOL_REPORT_AND_PARK, TOOL_AWAIT_RESULTS,
            TOOL_TASK_CREATE, TOOL_TASK_CLAIM, TOOL_TASK_UPDATE,
        )

        private val DESCRIPTORS: List<ToolDescriptor> = listOf(
            ToolDescriptor(TOOL_SWARM_ADD, "Spawn a persistent specialist member onto the shared swarm board. Friendly names are automatically normalized into a unique @handle while preserving display_name. Presets: worker (read/write/shell), explorer (read-only), verifier (read + verification).", """{"type":"object","properties":{"name":{"type":"string"},"display_name":{"type":"string"},"preset":{"type":"string","enum":["explorer","worker","verifier"]},"brief":{"type":"string"},"workspace":{"type":"string"},"user_profile":{"type":"string"},"project_profile":{"type":"string"}},"required":["name","brief"],"additionalProperties":false}""", effectKind = "MUTATING"),
            ToolDescriptor(TOOL_SWARM_STATUS, "Read the swarm roster, member handles, assignment states, result statuses, head_seq, and stall status.", """{"type":"object","properties":{},"additionalProperties":false}""", effectKind = "READ_ONLY"),
            ToolDescriptor(TOOL_SWARM_CLOSE, "Permanently close a finished swarm member to free resources and stop further wakeups.", """{"type":"object","properties":{"name":{"type":"string"},"member_id":{"type":"string"},"reason":{"type":"string"}},"additionalProperties":false}""", effectKind = "MUTATING"),
            ToolDescriptor(TOOL_POST_MESSAGE, "Post a message to the shared swarm board (supports @handle and @all).", """{"type":"object","properties":{"text":{"type":"string"},"directed_to":{"type":"string"}},"required":["text"],"additionalProperties":false}""", effectKind = "MUTATING"),
            ToolDescriptor(TOOL_READ_BOARD, "Read visible messages from the shared swarm board (pass since=<last_seq> for incremental reads).", """{"type":"object","properties":{"since":{"type":"integer"},"seqs":{"type":"array","items":{"type":"integer"}},"limit":{"type":"integer"}},"additionalProperties":false}""", effectKind = "READ_ONLY"),
            ToolDescriptor(TOOL_WAIT_FOR_UPDATES, "Read-only wait for the coordinator: blocks cleanly until swarm workers post new board messages or settle assignment results.", """{"type":"object","properties":{"since_seq":{"type":"integer"},"timeout_seconds":{"type":"integer"}},"additionalProperties":false}""", effectKind = "READ_ONLY"),
            ToolDescriptor(TOOL_REPORT_AND_PARK, "For swarm workers: atomically publishes your concise report to the coordinator, settles your assignment result, and parks at zero tokens until woken by a new @mention.", """{"type":"object","properties":{"report":{"type":"string"},"since_seq":{"type":"integer"},"mentions_only":{"type":"boolean"}},"additionalProperties":false}""", effectKind = "MUTATING"),
            ToolDescriptor(TOOL_AWAIT_RESULTS, "For the coordinator: waits for specified (or all) swarm members to settle, returns their full authoritative results (never dropping final answers), and atomically acknowledges delivery.", """{"type":"object","properties":{"members":{"type":"array","items":{"type":"string"}},"timeout_seconds":{"type":"integer"}},"additionalProperties":false}""", effectKind = "MUTATING"),
            ToolDescriptor(TOOL_TASK_CREATE, "Create a shared task on the swarm board.", """{"type":"object","properties":{"task_id":{"type":"string"},"title":{"type":"string"},"description":{"type":"string"}},"required":["task_id","title"],"additionalProperties":false}""", effectKind = "MUTATING"),
            ToolDescriptor(TOOL_TASK_CLAIM, "Atomically claim an open task on the swarm board.", """{"type":"object","properties":{"task_id":{"type":"string"},"expected_version":{"type":"integer"}},"required":["task_id"],"additionalProperties":false}""", effectKind = "MUTATING"),
            ToolDescriptor(TOOL_TASK_UPDATE, "Update status or notes on a board task.", """{"type":"object","properties":{"task_id":{"type":"string"},"expected_version":{"type":"integer"},"status":{"type":"string"},"notes":{"type":"string"},"assignee":{"type":"string"},"clear_assignee":{"type":"boolean"}},"required":["task_id","expected_version"],"additionalProperties":false}""", effectKind = "MUTATING"),
        )
    }
}
