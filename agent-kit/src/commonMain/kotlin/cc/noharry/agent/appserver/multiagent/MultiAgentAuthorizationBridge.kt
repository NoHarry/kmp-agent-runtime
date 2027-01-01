@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    cc.noharry.agent.appserver.AppServerPluginApi::class,
)

package cc.noharry.agent.appserver.multiagent

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.appserver.core.ConnectionCeiling
import cc.noharry.agent.appserver.core.PermissionIntersector
import cc.noharry.agent.appserver.core.SessionPermissionPolicy
import cc.noharry.agent.appserver.core.TurnEnvironmentFactory
import cc.noharry.agent.appserver.core.TurnPermissionPolicy
import cc.noharry.agent.appserver.plugin.DirectChildTurnBounds
import cc.noharry.agent.appserver.plugin.PluginRuntimeBridge
import cc.noharry.agent.appserver.plugin.PluginTurnBindingRequest
import cc.noharry.agent.appserver.rpc.RpcErrorMapper
import cc.noharry.agent.kit.board.BoardService
import cc.noharry.agent.kit.execution.AssignmentRecord
import cc.noharry.agent.kit.execution.AssignmentSpec
import cc.noharry.agent.kit.execution.ChildBindingRequest
import cc.noharry.agent.kit.execution.ChildExecutionService
import cc.noharry.agent.kit.execution.ExecutionMode
import cc.noharry.agent.kit.subagent.AgentHostProfileCeiling
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.subagent.AgentPresets
import cc.noharry.agent.kit.subagent.AgentProfilePolicy
import cc.noharry.agent.kit.swarm.SwarmAuthorizationRequest
import cc.noharry.agent.kit.swarm.SwarmWakeContext
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ToolAccess
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelRef
import cc.noharry.agent.store.TreeId
import kotlinx.serialization.json.Json

/**
 * Unified monotonic authorization, child-turn binding, and direct-child bounds resolver owned by [MultiAgentPlugin].
 * Enforces one authoritative caller resolution across `swarm_add`, `swarm/launch`, `spawn_subagent`,
 * recovered wakes/assignments, and direct child RPC turns, always intersecting current `hostProfileCeiling()`.
 */
internal class MultiAgentAuthorizationBridge(
    private val config: MultiAgentPluginConfig,
    private val bridge: PluginRuntimeBridge,
    private val boardProvider: () -> BoardService,
    private val executionProvider: () -> ChildExecutionService,
    private val swarmToolProviderRef: () -> ToolProvider,
    private val onMemberWakeError: suspend (Pair<TreeId, String>, String?) -> Unit,
) {
    private val runtime get() = requireNotNull(bridge.scopedRuntime) { "MultiAgentPlugin requires scopedRuntime capability." }

    internal data class CallerAuthority(
        val isChildSession: Boolean,
        val depth: Int,
        val parentAuth: SwarmAuthorization?,
        val parentPolicies: List<AgentProfilePolicy>,
        val callerCeiling: ConnectionCeiling?,
        val sessionPolicy: SessionPermissionPolicy,
        val callerTurnPolicy: TurnPermissionPolicy?,
        val deadlineEpochMillis: Long?,
        val sessionModel: ModelRef?,
    )

    fun hostProfileCeiling(): AgentHostProfileCeiling {
        config.hostProfileCeiling?.let { return it }
        val p = bridge.baseProfilePolicy()
        val depth = minOf(config.maxDepth, bridge.maxChildDepth.coerceIn(0, SwarmAuthorization.HARD_MAX_DEPTH))
        return AgentHostProfileCeiling(
            allowWrite = p.fileEditEnabled, allowShell = p.shellEnabled,
            allowSpawn = depth > 0, maxSpawnDepth = depth,
        )
    }

    suspend fun deriveAuthorizationForRequest(req: SwarmAuthorizationRequest): SwarmAuthorization {
        val tightened = req.resolvedPolicy.intersectWith(hostProfileCeiling())
        return deriveAuthorizationForCaller(req.treeId, req.callerSessionId, req.preset, policyToConstraint(tightened), req.callerTurnId)
    }

    suspend fun deriveAuthorizationForCaller(
        treeId: TreeId,
        callerSessionId: SessionId,
        preset: AgentPreset,
        profileConstraint: SwarmProfileConstraint? = null,
        callerTurnId: TurnId? = null,
        callerCeilingOverride: ConnectionCeiling? = null,
        callerTurnPolicyOverride: TurnPermissionPolicy? = null,
        lifetimeMillisOverride: Long? = null,
        deadlineEpochMillisOverride: Long? = null,
    ): SwarmAuthorization {
        val authority = resolveCallerAuthority(treeId, callerSessionId, callerTurnId, requireCanSpawn = true)
        val now = bridge.clock()
        val maxDepth = effectiveSpawnMaxDepth(authority, config.maxDepth)
        if (authority.depth + 1 > maxDepth) {
            throw IllegalStateException("SWARM_SPAWN_DENIED: spawn depth ${authority.depth + 1} exceeds maxDepth=$maxDepth.")
        }
        val effectiveConstraint = mergePoliciesIntoConstraint(profileConstraint, authority.parentPolicies)
        val baseCeiling = intersectCeilings(
            intersectCeilings(authority.parentAuth?.toConnectionCeiling(), authority.callerCeiling),
            callerCeilingOverride,
        )
        val mergedTurn = intersectTurnPolicies(authority.callerTurnPolicy, callerTurnPolicyOverride)
        val (effectiveCeiling, mergedConstraint) = SwarmAuthorization.intersectCallerPolicies(
            baseCeiling, authority.sessionPolicy, mergedTurn, effectiveConstraint,
        )
        val combinedDeadline = minOfNotNull(authority.deadlineEpochMillis, deadlineEpochMillisOverride)
        val callerRem = remainingOrThrow(combinedDeadline, now)
        val lifetime = minOfNotNull(minOfNotNull(config.defaultLifetimeMillis, lifetimeMillisOverride), callerRem)
        return SwarmAuthorization.deriveMonotonic(
            profilePolicy = bridge.effectiveProfilePolicy(), presetName = preset.name, nowMillis = now,
            parentCeiling = effectiveCeiling, parentAuth = authority.parentAuth, profileConstraint = mergedConstraint,
            lifetimeMillis = lifetime, perWakeDeadlineMillis = config.defaultPerWakeDeadlineMillis,
            maxWakes = config.defaultMaxWakes, maxDepth = maxDepth,
            maxToolCallsPerWake = bridge.defaultMaxToolCallsPerTurn,
        )
    }

    suspend fun captureDurableChildAuthorizationJson(
        treeId: TreeId,
        spec: AssignmentSpec,
        policy: AgentProfilePolicy,
    ): String {
        val authority = resolveCallerAuthority(treeId, spec.parentSessionId, spec.parentTurnId, requireCanSpawn = true)
        val now = bridge.clock()
        val maxDepth = effectiveSpawnMaxDepth(authority, bridge.maxChildDepth)
        if (authority.depth + 1 > maxDepth) {
            throw IllegalStateException("SWARM_SPAWN_DENIED: spawn depth ${authority.depth + 1} exceeds maxDepth=$maxDepth.")
        }
        val lifetime = remainingOrThrow(authority.deadlineEpochMillis, now)
        val tightenedPolicy = policy.intersectWith(hostProfileCeiling())
        val baseConstraint = policyToConstraint(tightenedPolicy, spec.workspaceId)
        val mergedParentConstraint = mergePoliciesIntoConstraint(baseConstraint, authority.parentPolicies)
        val (effectiveCeiling, mergedConstraint) = SwarmAuthorization.intersectCallerPolicies(
            intersectCeilings(authority.callerCeiling, authority.parentAuth?.toConnectionCeiling()),
            authority.sessionPolicy, authority.callerTurnPolicy, mergedParentConstraint,
        )
        val derived = SwarmAuthorization.deriveMonotonic(
            profilePolicy = bridge.effectiveProfilePolicy(), presetName = spec.preset.name, nowMillis = now,
            parentCeiling = effectiveCeiling, parentAuth = authority.parentAuth, profileConstraint = mergedConstraint,
            lifetimeMillis = lifetime, perWakeDeadlineMillis = null,
            maxWakes = Int.MAX_VALUE, maxDepth = maxDepth,
        )
        val explicitDenied = PermissionIntersector.unionToolDenyLists(authority.parentAuth?.deniedTools.orEmpty(), mergedConstraint.deniedTools)
        val effective = if (spec.mode == ExecutionMode.ONE_SHOT) derived.copy(deniedTools = explicitDenied) else derived
        return effective.encodeJson()
    }

    suspend fun buildChildBinding(req: ChildBindingRequest): TurnExecutionBinding {
        val parentId = SessionId(req.assignment.parentSessionId)
        val childId = SessionId(req.assignment.childSessionId)
        val (persistedAuth, persistedDenied) = validatePersistedChildAuth(childId, req.assignment.authorizationJson, req.requestId)
        if (persistedDenied != null) return persistedDenied
        val parentAuthority = resolveCallerAuthority(req.treeId, parentId, req.parentTurnId, requireCanSpawn = true)
        if (parentAuthority.callerCeiling == null && persistedAuth == null && parentAuthority.parentAuth == null) {
            return captureDenied(childId, SwarmAuthorization.CODE_AUTH_MISSING_OR_INVALID, "Recovered child '${childId.value}' lacks persisted authorization.", req.requestId)
        }
        val sessionPolicy = parentAuthority.sessionPolicy
        val mergedCeiling = intersectCeilings(intersectCeilings(parentAuthority.callerCeiling, parentAuthority.parentAuth?.toConnectionCeiling()), persistedAuth?.toConnectionCeiling())
        val childCeiling = PermissionIntersector.intersectSubagentCeiling(mergedCeiling)
        val canProxy = if (parentAuthority.callerCeiling != null && parentAuthority.callerTurnPolicy != null) {
            (parentAuthority.callerCeiling.interactive && parentAuthority.callerTurnPolicy.interactive) || parentAuthority.callerTurnPolicy.parentProxiedApproval
        } else {
            parentAuthority.parentAuth != null || persistedAuth != null || bridge.hasInteractiveSubscriber(parentId)
        }
        val tightenedPolicy = req.policy.intersectWith(hostProfileCeiling())
        val mergedParentTurn = mergeSwarmAuthTurnPolicy(mergeSwarmAuthTurnPolicy(parentAuthority.callerTurnPolicy, parentAuthority.parentAuth), persistedAuth)
        val childTurnPolicy = buildChildTurnPolicy(mergedParentTurn, sessionPolicy, tightenedPolicy, canProxy)
        val childDeadline = minOfNotNull(parentAuthority.deadlineEpochMillis, persistedAuth?.expiresAtEpochMillis)
        val childAccess = PermissionIntersector.toExactToolAccess(childTurnPolicy.allowedTools, childTurnPolicy.deniedTools)
            .intersect(tightenedPolicy.toToolAccess())
            .takeUnless { it == ToolAccess.All }
        config.onSubagentChildCreated?.invoke(parentId, childId, tightenedPolicy)
        return requireNotNull(
            bridge.captureTurnBinding(
                PluginTurnBindingRequest(
                    connectionCeiling = childCeiling, sessionPolicy = sessionPolicy, turnPolicy = childTurnPolicy,
                    deadlineEpochMillis = childDeadline, requestId = req.requestId, sessionModel = parentAuthority.sessionModel,
                    extraToolAccess = childAccess, targetSessionId = childId, recordChildSessionId = childId,
                ),
            ),
        )
    }

    suspend fun buildWakeBinding(ctx: SwarmWakeContext): TurnExecutionBinding {
        val memberKey = ctx.treeId to ctx.member.memberId
        val memberSid = SessionId(ctx.member.sessionId)
        val effectiveRequestId = ctx.requestId ?: ctx.reservation?.wakeId
        val auth = SwarmAuthorization.decodeJsonOrNull(ctx.authorizationJson)
            ?: return recordAndDenyWake(memberKey, memberSid, SwarmAuthorization.CODE_AUTH_MISSING_OR_INVALID, "Missing or invalid persisted SwarmAuthorization for '${ctx.member.name}'.", effectiveRequestId)
        val now = bridge.clock()
        val priorWakes = countPriorWakes(ctx)
        val rejection = auth.validateWake(now, priorWakes)
        if (rejection != null) {
            return recordAndDenyWake(memberKey, memberSid, rejection.substringBefore(':', SwarmAuthorization.CODE_AUTH_EXPIRED), rejection, effectiveRequestId)
        }
        val deadlineEpoch = auth.computeWakeDeadlineEpochMillis(now)
        if (deadlineEpoch != null && deadlineEpoch <= now) {
            return recordAndDenyWake(memberKey, memberSid, SwarmAuthorization.CODE_AUTH_EXPIRED, "Swarm member '${ctx.member.name}' wake deadline already expired.", effectiveRequestId)
        }
        onMemberWakeError(memberKey, null)
        val tightenedPolicy = ctx.policy.intersectWith(hostProfileCeiling())
        val policy = tightenTurnPolicy(auth, tightenedPolicy)
        val sessionPolicy = SessionPermissionPolicy(
            approvalPolicy = TurnEnvironmentFactory.toApprovalPolicy(auth.maxApprovalMode),
            workspaceId = ctx.member.workspaceId ?: auth.workspaceId,
            allowedDomains = auth.allowedDomains, shellEnabled = policy.shellEnabled, fileEditEnabled = policy.fileEditEnabled,
        )
        val wakeAccess = PermissionIntersector.toExactToolAccess(policy.allowedTools, policy.deniedTools)
            .intersect(tightenedPolicy.toToolAccess())
            .takeUnless { it == ToolAccess.All }
        return requireNotNull(
            bridge.captureTurnBinding(
                PluginTurnBindingRequest(
                    connectionCeiling = auth.toConnectionCeiling(), sessionPolicy = sessionPolicy, turnPolicy = policy,
                    maxRounds = auth.maxRoundsPerWake, deadlineEpochMillis = deadlineEpoch,
                    requestId = effectiveRequestId, maxToolCallsPerTurn = auth.maxToolCallsPerWake,
                    sessionModel = auth.modelRefOrNull() ?: parseModelRef(auth.modelAlias) ?: parseModelRef(tightenedPolicy.model),
                    extraToolProviders = listOf(swarmToolProviderRef()), extraToolAccess = wakeAccess,
                    targetSessionId = memberSid,
                ),
            ),
        )
    }

    suspend fun resolveDirectChildBounds(treeId: TreeId, sessionId: SessionId): DirectChildTurnBounds? {
        val (auths, policies) = collectPersistedAuthAndPolicies(treeId, sessionId)
        if (auths.isEmpty() && policies.isEmpty()) return null
        val now = bridge.clock()
        val hostCeiling = hostProfileCeiling()
        var ceiling: ConnectionCeiling? = null
        var turnPolicy: TurnPermissionPolicy? = null
        var deadline: Long? = null
        var access: ToolAccess = ToolAccess.All
        for (auth in auths) {
            val exp = auth.expiresAtEpochMillis
            if (exp != null && now >= exp) throw RpcErrorMapper.rejected(SwarmAuthorization.CODE_AUTH_EXPIRED, "Child session authorization expired at $exp.")
            ceiling = intersectCeilings(ceiling, auth.toConnectionCeiling())
            turnPolicy = mergeSwarmAuthTurnPolicy(turnPolicy, auth)
            deadline = minOfNotNull(deadline, exp)
            access = access.intersect(PermissionIntersector.toExactToolAccess(auth.allowedTools, auth.deniedTools))
        }
        for (raw in policies) {
            val p = raw.intersectWith(hostCeiling)
            ceiling = (ceiling ?: ConnectionCeiling()).let { it.copy(shellEnabled = it.shellEnabled && p.allowShell, fileEditEnabled = it.fileEditEnabled && p.allowWrite) }
            turnPolicy = mergeProfileTurnPolicy(turnPolicy ?: TurnPermissionPolicy(), p)
            val allow = if (p.restrictToAllowedTools || p.allowedTools.isNotEmpty()) p.allowedTools else null
            access = access.intersect(PermissionIntersector.toExactToolAccess(allow, p.deniedTools))
        }
        return DirectChildTurnBounds(ceiling, turnPolicy, deadline, access.takeUnless { it == ToolAccess.All })
    }

    /** Single authoritative caller inspection across board membership, execution assignments, and active turn constraints. */
    suspend fun resolveCallerAuthority(
        treeId: TreeId,
        callerSessionId: SessionId,
        callerTurnId: TurnId?,
        requireCanSpawn: Boolean,
    ): CallerAuthority {
        val node = try {
            runtime.sessionTree.inspect(callerSessionId)
        } catch (_: NoSuchElementException) {
            null
        } catch (err: Throwable) {
            throw IllegalStateException("${SwarmAuthorization.CODE_AUTH_MISSING_OR_INVALID}: Failed to inspect '${callerSessionId.value}': ${err.message}")
        }
        val isChild = node?.parentId != null
        val (auths, policies) = collectPersistedAuthAndPolicies(node?.treeId ?: treeId, callerSessionId)
        if (isChild && auths.isEmpty() && policies.isEmpty()) {
            throw IllegalStateException("${SwarmAuthorization.CODE_AUTH_MISSING_OR_INVALID}: Child session '${callerSessionId.value}' lacks persisted authorization.")
        }
        val now = bridge.clock()
        val hostCeiling = hostProfileCeiling()
        val tightenedPolicies = policies.map { it.intersectWith(hostCeiling) }
        val mergedAuth = mergeAuthorizations(auths, now)
        if (requireCanSpawn) {
            if (mergedAuth != null && !mergedAuth.canSpawn) {
                throw IllegalStateException("SWARM_SPAWN_DENIED: Session '${callerSessionId.value}' is not permitted to spawn children.")
            }
            if (tightenedPolicies.any { !it.canSpawn }) {
                throw IllegalStateException("SWARM_SPAWN_DENIED: Persisted profile for '${callerSessionId.value}' forbids spawning children.")
            }
        }
        val caller = bridge.callerPolicyContext(callerSessionId, callerTurnId)
        val deadline = minOfNotNull(caller.deadlineEpochMillis, mergedAuth?.expiresAtEpochMillis)
        return CallerAuthority(isChild, node?.depth ?: 0, mergedAuth, tightenedPolicies, caller.ceiling, caller.sessionPolicy, caller.turnPolicy, deadline, caller.sessionModel)
    }

    private suspend fun collectPersistedAuthAndPolicies(treeId: TreeId, sessionId: SessionId): Pair<List<SwarmAuthorization>, List<AgentProfilePolicy>> {
        val auths = mutableListOf<SwarmAuthorization>()
        val policies = mutableListOf<AgentProfilePolicy>()
        val member = boardProvider().snapshot(treeId).memberBySessionId(sessionId.value)
        if (member != null) {
            val decoded = SwarmAuthorization.decodeJsonOrNull(member.authorizationJson)
                ?: throw RpcErrorMapper.rejected(SwarmAuthorization.CODE_AUTH_MISSING_OR_INVALID, "Swarm member '${member.name}' lacks valid persisted SwarmAuthorization.")
            auths += decoded
            policies += decodeMemberPolicyStrict(member.name, member.preset, member.policyJson)
        }
        val assign = executionProvider().snapshot(treeId).byChildSessionId(sessionId)
        if (assign != null) {
            assign.authorizationJson?.let { raw ->
                auths += SwarmAuthorization.decodeJsonOrNull(raw)
                    ?: throw RpcErrorMapper.rejected(SwarmAuthorization.CODE_AUTH_MISSING_OR_INVALID, "Child assignment '${assign.assignmentId}' lacks valid persisted authorization.")
            }
            policies += decodeAssignmentPolicyStrict(assign)
        }
        return auths to policies
    }

    private fun mergeAuthorizations(auths: List<SwarmAuthorization>, now: Long): SwarmAuthorization? {
        if (auths.isEmpty()) return null
        for (a in auths) {
            val exp = a.expiresAtEpochMillis
            if (exp != null && now >= exp) {
                throw IllegalStateException("${SwarmAuthorization.CODE_AUTH_EXPIRED}: Persisted authorization expired at $exp.")
            }
        }
        return auths.reduce { acc, next ->
            acc.copy(
                maxApprovalMode = stricterMode(acc.maxApprovalMode, next.maxApprovalMode),
                allowShell = acc.allowShell && next.allowShell,
                allowFileEdit = acc.allowFileEdit && next.allowFileEdit,
                canSpawn = acc.canSpawn && next.canSpawn,
                allowedDomains = PermissionIntersector.intersectDomains(acc.allowedDomains, next.allowedDomains),
                allowedTools = PermissionIntersector.intersectToolAllowLists(acc.allowedTools, next.allowedTools),
                deniedTools = PermissionIntersector.unionToolDenyLists(acc.deniedTools, next.deniedTools),
                allowedProviderIds = PermissionIntersector.intersectProviderAllowLists(acc.allowedProviderIds, next.allowedProviderIds),
                deniedProviderIds = PermissionIntersector.unionToolDenyLists(acc.deniedProviderIds, next.deniedProviderIds),
                perWakeDeadlineMillis = minOfNotNull(acc.perWakeDeadlineMillis, next.perWakeDeadlineMillis),
                expiresAtEpochMillis = minOfNotNull(acc.expiresAtEpochMillis, next.expiresAtEpochMillis),
                maxWakes = minOf(acc.maxWakes, next.maxWakes),
                maxRoundsPerWake = minOfNotNullInt(acc.maxRoundsPerWake, next.maxRoundsPerWake),
                maxToolCallsPerWake = minOfNotNullInt(acc.maxToolCallsPerWake, next.maxToolCallsPerWake),
                depth = maxOf(acc.depth, next.depth), maxDepth = minOf(acc.maxDepth, next.maxDepth),
            )
        }
    }

    private fun decodeMemberPolicyStrict(name: String, presetName: String, raw: String?): AgentProfilePolicy {
        if (raw != null) {
            return runCatching { Json.decodeFromString(AgentProfilePolicy.serializer(), raw) }
                .getOrElse { throw RpcErrorMapper.rejected(SwarmAuthorization.CODE_AUTH_MISSING_OR_INVALID, "Swarm member '$name' has invalid persisted policyJson.") }
        }
        return AgentPresets.forPreset(AgentPresets.parsePreset(presetName) ?: AgentPreset.WORKER)
    }

    private fun decodeAssignmentPolicyStrict(assign: AssignmentRecord): AgentProfilePolicy {
        val raw = assign.policyJson ?: return AgentPresets.forPreset(assign.preset)
        return runCatching { Json.decodeFromString(AgentProfilePolicy.serializer(), raw) }
            .getOrElse { throw RpcErrorMapper.rejected(SwarmAuthorization.CODE_AUTH_MISSING_OR_INVALID, "Child assignment '${assign.assignmentId}' has invalid persisted policyJson.") }
    }

    private fun policyToConstraint(p: AgentProfilePolicy, workspaceId: String? = null): SwarmProfileConstraint =
        SwarmProfileConstraint(
            allowShell = p.allowShell, allowFileEdit = p.allowWrite, canSpawn = p.canSpawn,
            allowedTools = if (p.restrictToAllowedTools || p.allowedTools.isNotEmpty()) p.allowedTools else null,
            deniedTools = p.deniedTools, workspaceId = workspaceId, modelAlias = p.model, workspaceMode = p.workspace.name,
        )

    private fun mergePoliciesIntoConstraint(base: SwarmProfileConstraint?, policies: List<AgentProfilePolicy>): SwarmProfileConstraint? {
        var cur = base
        for (p in policies) {
            val allow = if (p.restrictToAllowedTools || p.allowedTools.isNotEmpty()) p.allowedTools else null
            cur = if (cur == null) {
                SwarmProfileConstraint(allowShell = p.allowShell, allowFileEdit = p.allowWrite, canSpawn = p.canSpawn, allowedTools = allow, deniedTools = p.deniedTools)
            } else {
                cur.copy(
                    allowShell = intersectOptionalBool(cur.allowShell, p.allowShell),
                    allowFileEdit = intersectOptionalBool(cur.allowFileEdit, p.allowWrite),
                    canSpawn = intersectOptionalBool(cur.canSpawn, p.canSpawn),
                    allowedTools = PermissionIntersector.intersectToolAllowLists(cur.allowedTools, allow),
                    deniedTools = PermissionIntersector.unionToolDenyLists(cur.deniedTools, p.deniedTools),
                )
            }
        }
        return cur
    }

    private suspend fun countPriorWakes(ctx: SwarmWakeContext): Int {
        val resv = ctx.reservation ?: return 0
        return boardProvider().snapshot(ctx.treeId).wakeReservations.values.count { it.memberId == ctx.member.memberId && it.wakeId != resv.wakeId }
    }

    private suspend fun recordAndDenyWake(memberKey: Pair<TreeId, String>, sessionId: SessionId, code: String, message: String, requestId: String? = null): TurnExecutionBinding {
        onMemberWakeError(memberKey, message)
        return captureDenied(sessionId, code, message, requestId)
    }

    private suspend fun captureDenied(sessionId: SessionId, code: String, message: String, requestId: String? = null): TurnExecutionBinding =
        requireNotNull(
            bridge.captureTurnBinding(
                PluginTurnBindingRequest(ConnectionCeiling(), requestId = requestId, targetSessionId = sessionId, deniedFailure = code to message),
            ),
        )

    private suspend fun validatePersistedChildAuth(childId: SessionId, persistedAuthJson: String?, requestId: String? = null): Pair<SwarmAuthorization?, TurnExecutionBinding?> {
        if (persistedAuthJson == null) return null to null
        val decoded = SwarmAuthorization.decodeJsonOrNull(persistedAuthJson)
            ?: return null to captureDenied(childId, SwarmAuthorization.CODE_AUTH_MISSING_OR_INVALID, "Invalid persisted child authorization for '${childId.value}'.", requestId)
        val exp = decoded.expiresAtEpochMillis
        if (exp != null && bridge.clock() >= exp) return null to captureDenied(childId, SwarmAuthorization.CODE_AUTH_EXPIRED, "Persisted child authorization expired at $exp.", requestId)
        return decoded to null
    }

    private fun tightenTurnPolicy(auth: SwarmAuthorization, policy: AgentProfilePolicy): TurnPermissionPolicy {
        val base = auth.toTurnPolicy()
        val policyAllow = if (policy.restrictToAllowedTools || policy.allowedTools.isNotEmpty()) policy.allowedTools else null
        return base.copy(
            shellEnabled = auth.allowShell && policy.allowShell,
            fileEditEnabled = auth.allowFileEdit && policy.allowWrite,
            allowedTools = PermissionIntersector.intersectToolAllowLists(base.allowedTools, policyAllow),
            deniedTools = PermissionIntersector.unionToolDenyLists(base.deniedTools, policy.deniedTools),
            parentProxiedApproval = true,
        )
    }

    private fun buildChildTurnPolicy(
        parentTurn: TurnPermissionPolicy?, policy: SessionPermissionPolicy, presetPolicy: AgentProfilePolicy?, canProxyApproval: Boolean,
    ): TurnPermissionPolicy {
        val presetAllow = presetPolicy?.let { if (it.restrictToAllowedTools || it.allowedTools.isNotEmpty()) it.allowedTools else null }
        return TurnPermissionPolicy(
            approvalPolicy = intersectOptionalApproval(parentTurn?.approvalPolicy, policy.approvalPolicy),
            interactive = false, isSubagent = true,
            shellEnabled = intersectOptionalBool(parentTurn?.shellEnabled, presetPolicy?.allowShell),
            fileEditEnabled = intersectOptionalBool(parentTurn?.fileEditEnabled, presetPolicy?.allowWrite),
            allowedDomains = PermissionIntersector.intersectDomains(parentTurn?.allowedDomains, policy.allowedDomains),
            allowedTools = PermissionIntersector.intersectToolAllowLists(parentTurn?.allowedTools, presetAllow),
            deniedTools = PermissionIntersector.unionToolDenyLists(parentTurn?.deniedTools.orEmpty(), presetPolicy?.deniedTools.orEmpty()),
            allowedProviderIds = parentTurn?.allowedProviderIds, deniedProviderIds = parentTurn?.deniedProviderIds.orEmpty(),
            parentProxiedApproval = canProxyApproval,
        )
    }

    private fun mergeProfileTurnPolicy(base: TurnPermissionPolicy, policy: AgentProfilePolicy): TurnPermissionPolicy {
        val policyAllow = if (policy.restrictToAllowedTools || policy.allowedTools.isNotEmpty()) policy.allowedTools else null
        return base.copy(
            shellEnabled = intersectOptionalBool(base.shellEnabled, policy.allowShell),
            fileEditEnabled = intersectOptionalBool(base.fileEditEnabled, policy.allowWrite),
            allowedTools = PermissionIntersector.intersectToolAllowLists(base.allowedTools, policyAllow),
            deniedTools = PermissionIntersector.unionToolDenyLists(base.deniedTools, policy.deniedTools),
        )
    }

    private fun mergeSwarmAuthTurnPolicy(base: TurnPermissionPolicy?, auth: SwarmAuthorization?): TurnPermissionPolicy? {
        if (auth == null) return base
        val authTurn = auth.toTurnPolicy()
        return if (base == null) authTurn else intersectTurnPolicies(base, authTurn)
    }

    private fun intersectTurnPolicies(a: TurnPermissionPolicy?, b: TurnPermissionPolicy?): TurnPermissionPolicy? = when {
        a == null -> b; b == null -> a
        else -> a.copy(
            approvalPolicy = intersectOptionalApproval(a.approvalPolicy, b.approvalPolicy),
            interactive = a.interactive && b.interactive,
            shellEnabled = intersectOptionalBool(a.shellEnabled, b.shellEnabled),
            fileEditEnabled = intersectOptionalBool(a.fileEditEnabled, b.fileEditEnabled),
            allowedDomains = PermissionIntersector.intersectDomains(a.allowedDomains, b.allowedDomains),
            allowedTools = PermissionIntersector.intersectToolAllowLists(a.allowedTools, b.allowedTools),
            deniedTools = PermissionIntersector.unionToolDenyLists(a.deniedTools, b.deniedTools),
            allowedProviderIds = PermissionIntersector.intersectProviderAllowLists(a.allowedProviderIds, b.allowedProviderIds),
            deniedProviderIds = PermissionIntersector.unionToolDenyLists(a.deniedProviderIds, b.deniedProviderIds),
        )
    }

    private fun intersectCeilings(a: ConnectionCeiling?, b: ConnectionCeiling?): ConnectionCeiling? = when {
        a == null -> b; b == null -> a
        else -> ConnectionCeiling(
            interactive = a.interactive && b.interactive,
            maxApprovalPolicy = PermissionIntersector.stricterApproval(a.maxApprovalPolicy, b.maxApprovalPolicy),
            shellEnabled = a.shellEnabled && b.shellEnabled,
            fileEditEnabled = a.fileEditEnabled && b.fileEditEnabled,
            sandboxMode = PermissionIntersector.stricterSandbox(a.sandboxMode, b.sandboxMode),
            pinnedCanonicalEndpoint = a.pinnedCanonicalEndpoint ?: b.pinnedCanonicalEndpoint,
            allowedDomains = PermissionIntersector.intersectDomains(a.allowedDomains, b.allowedDomains),
        )
    }

    private fun effectiveSpawnMaxDepth(authority: CallerAuthority, configuredDepth: Int): Int =
        listOfNotNull(
            configuredDepth,
            bridge.maxChildDepth,
            hostProfileCeiling().maxSpawnDepth,
            authority.parentAuth?.maxDepth,
            authority.parentPolicies.minOfOrNull { it.maxSpawnDepth },
        ).min().coerceIn(0, SwarmAuthorization.HARD_MAX_DEPTH)

    private fun remainingOrThrow(deadlineEpoch: Long?, now: Long): Long? = deadlineEpoch?.let {
        val rem = it - now
        if (rem <= 0L) throw IllegalStateException("${SwarmAuthorization.CODE_AUTH_EXPIRED}: Caller deadline already expired.")
        rem
    }

    private fun stricterMode(a: cc.noharry.agent.appserver.protocol.ApprovalMode, b: cc.noharry.agent.appserver.protocol.ApprovalMode) =
        if (a == cc.noharry.agent.appserver.protocol.ApprovalMode.DENY_ALL || b == cc.noharry.agent.appserver.protocol.ApprovalMode.DENY_ALL) {
            cc.noharry.agent.appserver.protocol.ApprovalMode.DENY_ALL
        } else if (a == cc.noharry.agent.appserver.protocol.ApprovalMode.ASK || b == cc.noharry.agent.appserver.protocol.ApprovalMode.ASK) {
            cc.noharry.agent.appserver.protocol.ApprovalMode.ASK
        } else {
            cc.noharry.agent.appserver.protocol.ApprovalMode.APPROVE_ALL
        }

    private fun intersectOptionalBool(a: Boolean?, b: Boolean?): Boolean? = when { a == null -> b; b == null -> a; else -> a && b }
    private fun intersectOptionalApproval(a: ApprovalPolicy?, b: ApprovalPolicy?): ApprovalPolicy? = when {
        a == null -> b; b == null -> a; else -> PermissionIntersector.stricterApproval(a, b)
    }
    private fun minOfNotNull(a: Long?, b: Long?): Long? = when { a == null -> b; b == null -> a; else -> minOf(a, b) }
    private fun minOfNotNullInt(a: Int?, b: Int?): Int? = when { a == null -> b; b == null -> a; else -> minOf(a, b) }
    private fun parseModelRef(raw: String?): ModelRef? {
        val trimmed = raw?.trim()?.takeIf { it.isNotEmpty() } ?: return null
        val idx = trimmed.indexOf('/')
        return if (idx in 1 until trimmed.lastIndex) ModelRef(trimmed.substring(0, idx), trimmed.substring(idx + 1)) else null
    }
}
