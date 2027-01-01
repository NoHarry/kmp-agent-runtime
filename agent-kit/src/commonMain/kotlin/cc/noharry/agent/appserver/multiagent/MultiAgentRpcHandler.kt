@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    cc.noharry.agent.appserver.AppServerPluginApi::class,
)

package cc.noharry.agent.appserver.multiagent

import cc.noharry.agent.appserver.plugin.PluginRuntimeBridge
import cc.noharry.agent.appserver.protocol.AssignmentAwaitParams
import cc.noharry.agent.appserver.protocol.AssignmentAwaitResult
import cc.noharry.agent.appserver.protocol.AssignmentCancelParams
import cc.noharry.agent.appserver.protocol.AssignmentCancelResult
import cc.noharry.agent.appserver.protocol.AssignmentDto
import cc.noharry.agent.appserver.protocol.AssignmentListParams
import cc.noharry.agent.appserver.protocol.AssignmentListResult
import cc.noharry.agent.appserver.protocol.AssignmentModeDto
import cc.noharry.agent.appserver.protocol.AssignmentReadParams
import cc.noharry.agent.appserver.protocol.AssignmentReadResult
import cc.noharry.agent.appserver.protocol.AssignmentResultDto
import cc.noharry.agent.appserver.protocol.AssignmentResultStatusDto
import cc.noharry.agent.appserver.protocol.AssignmentStateDto
import cc.noharry.agent.appserver.protocol.ClientRequests
import cc.noharry.agent.appserver.protocol.SwarmBoardParams
import cc.noharry.agent.appserver.protocol.SwarmBoardResult
import cc.noharry.agent.appserver.protocol.SwarmCloseParams
import cc.noharry.agent.appserver.protocol.SwarmCloseResult
import cc.noharry.agent.appserver.protocol.SwarmLaunchParams
import cc.noharry.agent.appserver.protocol.SwarmLaunchResult
import cc.noharry.agent.appserver.protocol.SwarmPostParams
import cc.noharry.agent.appserver.protocol.SwarmPostResult
import cc.noharry.agent.appserver.protocol.SwarmStatusParams
import cc.noharry.agent.appserver.protocol.SwarmStatusResult
import cc.noharry.agent.appserver.protocol.UsageDto
import cc.noharry.agent.appserver.protocol.jsonrpc.ProtocolJson
import cc.noharry.agent.appserver.rpc.ExtensionRoute
import cc.noharry.agent.appserver.rpc.ExtensionRpcContext
import cc.noharry.agent.appserver.rpc.ExtensionRpcHandler
import cc.noharry.agent.appserver.rpc.RpcErrorMapper
import cc.noharry.agent.kit.board.BoardMemberRecord
import cc.noharry.agent.kit.board.BoardMemberState
import cc.noharry.agent.kit.board.BoardMutationResult
import cc.noharry.agent.kit.execution.AssignmentRecord
import cc.noharry.agent.kit.execution.AssignmentResult
import cc.noharry.agent.kit.execution.AssignmentResultStatus
import cc.noharry.agent.kit.execution.AssignmentState
import cc.noharry.agent.kit.execution.ExecutionMode
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.store.TreeId
import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.JsonElement

/**
 * Dynamic extension RPC handler registered by [MultiAgentPlugin] for `swarm` and `assignment` endpoints.
 * Enforces unified caller ownership across `swarm/close` and `assignment` RPCs and delegates `swarm/launch`
 * to transactional [SwarmLaunchManager].
 */
internal class MultiAgentRpcHandler(
    private val plugin: MultiAgentPlugin,
    private val bridge: PluginRuntimeBridge,
) {
    internal val launchManager = SwarmLaunchManager(plugin, bridge)

    fun routes(ownerId: String): List<ExtensionRoute> = listOf(
        route(ClientRequests.SWARM_STATUS.name, ownerId) { raw, _ -> encode(SwarmStatusResult.serializer(), handleSwarmStatus(raw)) },
        route(ClientRequests.SWARM_BOARD.name, ownerId) { raw, _ -> encode(SwarmBoardResult.serializer(), handleSwarmBoard(raw)) },
        route(ClientRequests.SWARM_POST.name, ownerId) { raw, ctx -> encode(SwarmPostResult.serializer(), handleSwarmPost(ctx, raw)) },
        route(ClientRequests.SWARM_CLOSE.name, ownerId) { raw, ctx -> encode(SwarmCloseResult.serializer(), handleSwarmClose(ctx, raw)) },
        route(ClientRequests.SWARM_LAUNCH.name, ownerId) { raw, ctx -> encode(SwarmLaunchResult.serializer(), handleSwarmLaunch(ctx, raw)) },
        route(ClientRequests.ASSIGNMENT_LIST.name, ownerId) { raw, _ -> encode(AssignmentListResult.serializer(), handleAssignmentList(raw)) },
        route(ClientRequests.ASSIGNMENT_READ.name, ownerId) { raw, _ -> encode(AssignmentReadResult.serializer(), handleAssignmentRead(raw)) },
        route(ClientRequests.ASSIGNMENT_AWAIT.name, ownerId) { raw, _ -> encode(AssignmentAwaitResult.serializer(), handleAssignmentAwait(raw)) },
        route(ClientRequests.ASSIGNMENT_CANCEL.name, ownerId) { raw, ctx -> encode(AssignmentCancelResult.serializer(), handleAssignmentCancel(ctx, raw)) },
    )

    private suspend fun handleSwarmStatus(raw: JsonElement?): SwarmStatusResult {
        val p = decode(SwarmStatusParams.serializer(), raw)
        val treeId = resolveTreeOrReject(p.sessionId)
        plugin.ensureTreeAttached(treeId)
        val st = plugin.swarmCoordinator.status(treeId)
        val snap = plugin.boardService.snapshot(treeId)
        return SwarmStatusResult(
            sessionId = p.sessionId, treeId = treeId.value, boardHeadSeq = st.headSeq,
            members = st.members.map { plugin.toMemberDto(treeId, it) },
            tasks = snap.tasks.values.map { plugin.toTaskDto(it) }, stalled = st.stalled,
        )
    }

    private suspend fun handleSwarmBoard(raw: JsonElement?): SwarmBoardResult {
        val p = decode(SwarmBoardParams.serializer(), raw)
        val treeId = resolveTreeOrReject(p.sessionId)
        plugin.ensureTreeAttached(treeId)
        val snap = plugin.boardService.snapshot(treeId)
        val viewerId = snap.memberBySessionId(p.sessionId)?.memberId
            ?: if (p.sessionId == treeId.value) "coordinator" else p.sessionId
        val after = p.afterSeq ?: 0L
        val visible = snap.messages.filter { it.seq > after && it.isVisibleTo(viewerId) }
        val page = if (p.afterSeq != null) visible.take(p.limit) else visible.takeLast(p.limit)
        return SwarmBoardResult(
            sessionId = p.sessionId, treeId = treeId.value, headSeq = snap.headSeq,
            messages = page.map { plugin.toMessageDto(it) },
            tasks = snap.tasks.values.map { plugin.toTaskDto(it) }, hasMore = visible.size > page.size,
        )
    }

    private suspend fun handleSwarmPost(ctx: ExtensionRpcContext, raw: JsonElement?): SwarmPostResult {
        val p = decode(SwarmPostParams.serializer(), raw)
        bridge.requireEndpointUnchanged(ctx.connectionId, ClientRequests.SWARM_POST.name)
        val treeId = resolveTreeOrReject(p.sessionId)
        plugin.ensureTreeAttached(treeId)
        return when (val res = plugin.swarmCoordinator.postMessage(treeId, SessionId(p.sessionId), p.body, p.directedTo)) {
            is BoardMutationResult.Applied -> {
                val msg = res.snapshot.messages.firstOrNull { it.seq == res.assignedSeq }
                SwarmPostResult(p.sessionId, treeId.value, res.assignedSeq, msg?.mentions.orEmpty(), msg?.broadcastAll ?: false)
            }
            is BoardMutationResult.Rejected -> throw RpcErrorMapper.rejected(res.code, res.reason)
        }
    }

    private suspend fun handleSwarmClose(ctx: ExtensionRpcContext, raw: JsonElement?): SwarmCloseResult {
        val p = decode(SwarmCloseParams.serializer(), raw)
        bridge.requireEndpointUnchanged(ctx.connectionId, ClientRequests.SWARM_CLOSE.name)
        val treeId = resolveTreeOrReject(p.sessionId)
        plugin.ensureTreeAttached(treeId)
        val reason = p.reason ?: "closed"
        val target = p.memberId
        val snap = plugin.boardService.snapshot(treeId)
        if (target != null) {
            val resolved = snap.activeMemberByName(target) ?: snap.members[target]
                ?: return SwarmCloseResult(p.sessionId, emptyList())
            if (!canManageBoardMember(treeId, p.sessionId, resolved)) {
                throw RpcErrorMapper.rejected("SWARM_PERMISSION_DENIED", "Session '${p.sessionId}' is not authorized to close member '${resolved.name}'.")
            }
            val closed = plugin.swarmCoordinator.closeMember(treeId, resolved.memberId, reason)
            return SwarmCloseResult(p.sessionId, if (closed) listOf(resolved.memberId) else emptyList())
        }
        if (p.sessionId != treeId.value) {
            throw RpcErrorMapper.rejected("SWARM_PERMISSION_DENIED", "Only the coordinator session may close all swarm members.")
        }
        val activeIds = snap.members.values.filter { it.state != BoardMemberState.CLOSED }.map { it.memberId }
        val closedIds = activeIds.filter { plugin.swarmCoordinator.closeMember(treeId, it, reason) }
        return SwarmCloseResult(p.sessionId, closedIds)
    }

    private suspend fun handleSwarmLaunch(ctx: ExtensionRpcContext, raw: JsonElement?): SwarmLaunchResult {
        val p = decode(SwarmLaunchParams.serializer(), raw)
        bridge.requireEndpointUnchanged(ctx.connectionId, ClientRequests.SWARM_LAUNCH.name)
        val deadline = p.deadlineMillis?.let { bridge.clock() + it }
        val sid = SessionId(p.sessionId)
        val treeId = resolveTreeOrReject(p.sessionId)
        plugin.ensureTreeAttached(treeId)
        return launchManager.launch(ctx, p, sid, treeId, deadline)
    }

    private suspend fun handleAssignmentList(raw: JsonElement?): AssignmentListResult {
        val p = decode(AssignmentListParams.serializer(), raw)
        val treeId = resolveTreeOrReject(p.sessionId)
        plugin.ensureTreeAttached(treeId)
        val all = plugin.executionService.listAssignments(treeId, includeLegacy = p.includeLegacy)
        val visible = all.filter { isAssignmentVisibleToCaller(treeId, p.sessionId, it) }
        return AssignmentListResult(p.sessionId, treeId.value, visible.map { toAssignmentDto(it) })
    }

    private suspend fun handleAssignmentRead(raw: JsonElement?): AssignmentReadResult {
        val p = decode(AssignmentReadParams.serializer(), raw)
        val treeId = resolveTreeOrReject(p.sessionId)
        plugin.ensureTreeAttached(treeId)
        val rec = plugin.executionService.snapshot(treeId).assignments[p.assignmentId]
            ?.takeIf { isAssignmentVisibleToCaller(treeId, p.sessionId, it) }
        return AssignmentReadResult(p.sessionId, treeId.value, rec?.let { toAssignmentDto(it) })
    }

    private suspend fun handleAssignmentAwait(raw: JsonElement?): AssignmentAwaitResult {
        val p = decode(AssignmentAwaitParams.serializer(), raw)
        val treeId = resolveTreeOrReject(p.sessionId)
        plugin.ensureTreeAttached(treeId)
        val rec = plugin.executionService.snapshot(treeId).assignments[p.assignmentId]
            ?.takeIf { isAssignmentVisibleToCaller(treeId, p.sessionId, it) }
            ?: return AssignmentAwaitResult(p.sessionId, p.assignmentId, null)
        val res = plugin.executionService.awaitAssignment(treeId, rec.assignmentId, p.timeoutMillis)
        return AssignmentAwaitResult(p.sessionId, p.assignmentId, res?.let { toAssignmentResultDto(it) })
    }

    private suspend fun handleAssignmentCancel(ctx: ExtensionRpcContext, raw: JsonElement?): AssignmentCancelResult {
        val p = decode(AssignmentCancelParams.serializer(), raw)
        bridge.requireEndpointUnchanged(ctx.connectionId, ClientRequests.ASSIGNMENT_CANCEL.name)
        val treeId = resolveTreeOrReject(p.sessionId)
        plugin.ensureTreeAttached(treeId)
        val rec = plugin.executionService.snapshot(treeId).assignments[p.assignmentId]
            ?.takeIf { isAssignmentVisibleToCaller(treeId, p.sessionId, it) }
            ?: return AssignmentCancelResult(p.sessionId, p.assignmentId, false)
        val reason = p.reason ?: "Cancelled"
        val boardMember = if (rec.mode == ExecutionMode.PERSISTENT) {
            plugin.boardService.snapshot(treeId).memberBySessionId(rec.childSessionId)
        } else null
        val ok = if (boardMember != null) {
            plugin.swarmCoordinator.closeMember(treeId, boardMember.memberId, reason)
        } else {
            plugin.executionService.cancelAssignment(treeId, rec.assignmentId, reason)
        }
        return AssignmentCancelResult(p.sessionId, p.assignmentId, ok)
    }

    private suspend fun canManageBoardMember(treeId: TreeId, callerSessionId: String, member: BoardMemberRecord): Boolean {
        if (callerSessionId == treeId.value || callerSessionId == member.sessionId) return true
        val assign = plugin.executionService.snapshot(treeId).byChildSessionId(SessionId(member.sessionId))
        if (assign != null) return isAssignmentVisibleToCaller(treeId, callerSessionId, assign)
        val node = runCatching { requireNotNull(bridge.scopedRuntime).sessionTree.inspect(SessionId(member.sessionId)) }.getOrNull()
        return node?.parentId?.value == callerSessionId
    }

    private fun isAssignmentVisibleToCaller(treeId: TreeId, callerSessionId: String, record: AssignmentRecord): Boolean =
        record.treeId == treeId.value && (
            callerSessionId == treeId.value ||
                record.parentSessionId == callerSessionId ||
                record.childSessionId == callerSessionId
            )

    suspend fun toAssignmentDto(r: AssignmentRecord): AssignmentDto = AssignmentDto(
        assignmentId = r.assignmentId, treeId = r.treeId, parentSessionId = r.parentSessionId,
        childSessionId = r.childSessionId,
        mode = if (r.mode == ExecutionMode.PERSISTENT) AssignmentModeDto.PERSISTENT else AssignmentModeDto.ONE_SHOT,
        handle = r.handle, displayName = r.displayName, preset = r.preset.name,
        label = r.label?.let { bridge.redactHostText(it) }, workspaceId = r.workspaceId,
        brief = bridge.redactHostText(r.brief),
        state = when (r.state) {
            AssignmentState.CREATED -> AssignmentStateDto.CREATED; AssignmentState.RUNNING -> AssignmentStateDto.RUNNING
            AssignmentState.SETTLED -> AssignmentStateDto.SETTLED; AssignmentState.CONSUMED -> AssignmentStateDto.CONSUMED
            AssignmentState.CANCELLED -> AssignmentStateDto.CANCELLED
        },
        activeAttemptId = r.activeAttemptId, deliveryNamespace = r.deliveryNamespace,
        deliveryId = r.deliveryId, latestResult = r.latestResult?.let { toAssignmentResultDto(it) },
        unconsumedCount = r.unconsumedResults.size, cancelReason = r.cancelReason?.let { bridge.redactHostText(it) },
        createdAtEpochMillis = r.createdAtEpochMillis, updatedAtEpochMillis = r.updatedAtEpochMillis,
    )

    suspend fun toAssignmentResultDto(r: AssignmentResult): AssignmentResultDto = AssignmentResultDto(
        assignmentId = r.assignmentId, attemptId = r.attemptId, childSessionId = r.childSessionId, turnId = r.turnId,
        status = when (r.status) {
            AssignmentResultStatus.SUCCEEDED -> AssignmentResultStatusDto.SUCCEEDED
            AssignmentResultStatus.MISSING_RESULT -> AssignmentResultStatusDto.MISSING_RESULT
            AssignmentResultStatus.FAILED -> AssignmentResultStatusDto.FAILED
            AssignmentResultStatus.INTERRUPTED -> AssignmentResultStatusDto.INTERRUPTED
            AssignmentResultStatus.CANCELLED -> AssignmentResultStatusDto.CANCELLED
        },
        summary = bridge.redactHostText(r.summary), finalResponse = bridge.redactHostText(r.finalResponse),
        errorCode = r.errorCode, errorMessage = r.errorMessage?.let { bridge.redactHostText(it) },
        usage = r.usage?.let { UsageDto(it.inputTokens, it.outputTokens, it.reasoningTokens, it.cacheReadTokens, it.cacheWriteTokens) },
        boardMessageSeq = r.boardMessageSeq, missingResultReason = r.missingResultReason?.let { bridge.redactHostText(it) },
        settledAtEpochMillis = r.settledAtEpochMillis,
    )

    private suspend fun resolveTreeOrReject(sessionId: String): TreeId {
        val rt = requireNotNull(bridge.scopedRuntime) { "MultiAgentPlugin requires scopedRuntime." }
        return try {
            rt.sessionTree.inspect(SessionId(sessionId)).treeId
        } catch (_: NoSuchElementException) {
            throw RpcErrorMapper.rejected(RpcErrorMapper.CODE_SESSION_NOT_FOUND, "Session '$sessionId' not found.")
        }
    }

    private fun route(method: String, ownerId: String, fn: suspend (JsonElement?, ExtensionRpcContext) -> JsonElement?): ExtensionRoute =
        ExtensionRoute(method, ownerId, requiresInteractive = false, handler = ExtensionRpcHandler(fn))

    private fun <T> decode(serializer: KSerializer<T>, raw: JsonElement?): T =
        ProtocolJson.decodeFromJsonElement(serializer, raw ?: throw RpcErrorMapper.invalidParams("Missing JSON-RPC params."))

    private fun <T> encode(serializer: KSerializer<T>, value: T): JsonElement =
        ProtocolJson.encodeToJsonElement(serializer, value)
}
