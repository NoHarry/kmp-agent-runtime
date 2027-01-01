@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.subagent

import cc.noharry.agent.AgentRuntime
import cc.noharry.agent.kit.execution.AssignmentRecord
import cc.noharry.agent.kit.execution.AssignmentSpec
import cc.noharry.agent.kit.execution.ChildExecutionBindingFactory
import cc.noharry.agent.kit.execution.ChildExecutionService
import cc.noharry.agent.kit.execution.DeliveryClaimOutcome
import cc.noharry.agent.kit.execution.ExecutionMode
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
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.TreeId
import kotlinx.coroutines.CancellationException
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put

/**
 * Pure-KMP Ring-2 [ToolProvider] exposing one-shot subagent lifecycle tools (`spawn_subagent`,
 * `await_subagent`, `steer_subagent`, `close_subagent`, `list_subagents`) over the unified
 * Ring-2 [ChildExecutionService] and Ring-1's frozen syscall table — with atomic BC-3
 * `ConsumptionReceipt` acknowledgment on `await_subagent`.
 */
@ExperimentalAgentRuntimeApi
class SubagentToolProvider(
    private val runtime: AgentRuntime,
    private val executionService: ChildExecutionService,
    override val providerId: String = DEFAULT_PROVIDER_ID,
    private val hostCeiling: AgentHostProfileCeiling = AgentHostProfileCeiling(),
    private val bindingFactory: ChildExecutionBindingFactory? = null,
    private val policyInterceptor: (suspend (SessionId, AgentPreset, AgentProfilePolicy) -> AgentProfilePolicy)? = null,
) : ToolProvider {
    override val providerConcurrency: ProviderConcurrencyDeclaration =
        ProviderConcurrencyDeclaration.threadSafe(64)

    override suspend fun initialize(context: ToolInitializeContext): ToolInitializeResult =
        ToolInitializeResult(ToolProviderStatus.CONNECTED)

    override suspend fun listTools(): List<ToolDescriptor> = DESCRIPTORS

    override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
        val args = runCatching { Json.parseToJsonElement(argumentsJson) as? JsonObject }.getOrNull()
            ?: return failure("INVALID_ARGUMENTS", "Tool arguments must be a JSON object.")
        val parentSessionId = SessionId(context.sessionId)
        val treeId = runCatching { runtime.sessionTree.inspect(parentSessionId).treeId }.getOrNull()
            ?: return failure("SESSION_NOT_FOUND", "Unknown session '${parentSessionId.value}'.")
        return try {
            when (toolName) {
                TOOL_SPAWN -> handleSpawn(parentSessionId, args, context)
                TOOL_AWAIT -> handleAwait(treeId, parentSessionId, args, context)
                TOOL_STEER -> handleSteer(treeId, parentSessionId, args)
                TOOL_CLOSE -> handleClose(treeId, parentSessionId, args)
                TOOL_LIST -> handleList(treeId, parentSessionId)
                else -> failure("UNKNOWN_TOOL", "Unknown subagent tool '$toolName'.")
            }
        } catch (c: CancellationException) {
            throw c
        } catch (err: Throwable) {
            val msg = err.message ?: err::class.simpleName ?: "Subagent error."
            val code = if ("exceeds maxDepth" in msg) "MAX_SUBAGENT_DEPTH_EXCEEDED" else "SUBAGENT_TOOL_ERROR"
            failure(code, msg)
        }
    }

    private suspend fun handleSpawn(parentSessionId: SessionId, args: JsonObject, ctx: ToolCallContext): ToolCallResult {
        val prompt = args.str("prompt") ?: return failure("MISSING_PROMPT", "'prompt' is required.")
        val preset = args.str("preset")?.let {
            AgentPresets.parsePreset(it) ?: return failure("INVALID_PRESET", "Unsupported preset '$it'. Expected explorer, worker, or verifier.")
        } ?: AgentPreset.WORKER
        val basePolicy = AgentProfileLoader.resolveProfile(preset, hostCeiling = hostCeiling)
        val policy = policyInterceptor?.invoke(parentSessionId, preset, basePolicy) ?: basePolicy
        val label = args.str("label")
        val callOp = ctx.operationId.takeIf(String::isNotBlank) ?: "${ctx.requestId}:${ctx.runId}"
        val parentTurnId = ctx.turnId ?: ctx.requestId.takeIf(String::isNotBlank)?.let(::TurnId)
        val spec = AssignmentSpec(
            operationId = OperationId("subagent:spawn:${parentSessionId.value.length}:${parentSessionId.value}:$callOp"),
            parentSessionId = parentSessionId,
            mode = ExecutionMode.ONE_SHOT,
            displayName = label ?: "${preset.name.lowercase()}-task",
            preset = preset,
            brief = prompt,
            initialPrompt = prompt,
            label = label,
            policy = policy,
            deliveryNamespace = providerId,
            parentTurnId = parentTurnId,
        )
        val record = executionService.launchAssignment(spec, bindingFactoryOverride = bindingFactory)
        val payload = buildJsonObject {
            put("ok", true); put("assignment_id", record.assignmentId)
            put("child_session_id", record.childSessionId); put("handle", record.handle)
            put("local_id", record.handle); put("preset", record.preset.name)
        }.toString()
        return ToolCallResult(success = true, resultJson = payload)
    }

    private suspend fun handleAwait(
        treeId: TreeId,
        parentSessionId: SessionId,
        args: JsonObject,
        ctx: ToolCallContext,
    ): ToolCallResult {
        val target = resolveAssignment(treeId, args)
            ?: return failure("SUBAGENT_NOT_FOUND", "No subagent found matching requested identifier.")
        if (!isOwnedOneShot(treeId, parentSessionId, target)) {
            return failure("UNAUTHORIZED_SUBAGENT_ACCESS", "Subagent '${target.assignmentId}' does not belong to this session.")
        }
        val timeoutMs = args.long("timeout_seconds")?.coerceAtLeast(1L)?.times(1_000L)
        val result = executionService.awaitAssignment(treeId, target.assignmentId, timeoutMs)
            ?: return failure("SUBAGENT_TIMEOUT", "Subagent '${target.assignmentId}' did not finish before timeout.")
        val inv = ctx.invocationRef
        val receipt = if (inv != null && target.deliveryNamespace == providerId) {
            val claimToken = "ack:${ctx.turnId?.value ?: ctx.requestId}:${inv.operationId.ifBlank { inv.callId }}"
            when (val claim = executionService.claimDeliveryForConsumptionResult(treeId, target.assignmentId, parentSessionId.value, claimToken, expectedAttemptId = result.attemptId)) {
                is DeliveryClaimOutcome.Claimed -> claim.claim.toConsumptionReceipt(inv, completeWork = true)
                DeliveryClaimOutcome.NoPendingDelivery -> null
                is DeliveryClaimOutcome.Failed -> return failure("DELIVERY_CLAIM_FAILED", "Failed to claim delivery ACK for '${target.assignmentId}': ${claim.code} (${claim.reason})")
            }
        } else null
        val payload = buildJsonObject {
            put("ok", true); put("assignment_id", target.assignmentId)
            put("child_session_id", result.childSessionId); put("handle", target.handle)
            put("local_id", target.handle); put("status", result.status.name)
            put("output", result.effectiveOutput()); put("completion_origin", result.completionOrigin)
            result.errorCode?.let { put("error_code", it) }
            result.errorMessage?.let { put("error", it) }
            result.missingResultReason?.let { put("missing_result_reason", it) }
        }.toString()
        return ToolCallResult(success = true, resultJson = payload, consumptionReceipts = listOfNotNull(receipt))
    }

    private suspend fun handleSteer(treeId: TreeId, parentSessionId: SessionId, args: JsonObject): ToolCallResult {
        val target = resolveAssignment(treeId, args)
            ?: return failure("SUBAGENT_NOT_FOUND", "No subagent found matching requested identifier.")
        if (!isOwnedOneShot(treeId, parentSessionId, target)) {
            return failure("UNAUTHORIZED_SUBAGENT_ACCESS", "Subagent '${target.assignmentId}' does not belong to this session.")
        }
        val message = args.str("message") ?: return failure("MISSING_MESSAGE", "'message' is required.")
        val res = executionService.steerAssignment(treeId, parentSessionId, target.assignmentId, message)
        val payload = buildJsonObject {
            put("ok", true); put("assignment_id", target.assignmentId)
            put("child_session_id", target.childSessionId); put("result", res.name)
        }.toString()
        return ToolCallResult(success = true, resultJson = payload)
    }

    private suspend fun handleClose(treeId: TreeId, parentSessionId: SessionId, args: JsonObject): ToolCallResult {
        val target = resolveAssignment(treeId, args)
            ?: return failure("SUBAGENT_NOT_FOUND", "No subagent found matching requested identifier.")
        if (!isOwnedOneShot(treeId, parentSessionId, target)) {
            return failure("UNAUTHORIZED_SUBAGENT_ACCESS", "Subagent '${target.assignmentId}' does not belong to this session.")
        }
        val reason = args.str("reason") ?: "Closed by parent"
        val closed = executionService.cancelAssignment(treeId, target.assignmentId, reason)
        return if (closed) {
            ToolCallResult(true, buildJsonObject { put("ok", true); put("assignment_id", target.assignmentId); put("child_session_id", target.childSessionId); put("closed", true) }.toString())
        } else {
            failure("SUBAGENT_NOT_FOUND", "No closable subagent found.")
        }
    }

    private fun isOwnedOneShot(treeId: TreeId, caller: SessionId, target: AssignmentRecord): Boolean =
        target.mode == ExecutionMode.ONE_SHOT && target.parentSessionId == caller.value

    private suspend fun handleList(treeId: TreeId, parentSessionId: SessionId): ToolCallResult {
        val items = executionService.listAssignments(treeId, parentSessionId, includeLegacy = true)
            .filter { it.mode == ExecutionMode.ONE_SHOT }
        val payload = buildJsonObject {
            put("ok", true)
            put("subagents", buildJsonArray {
                items.forEach { a ->
                    add(buildJsonObject {
                        put("assignment_id", a.assignmentId); put("child_session_id", a.childSessionId)
                        put("handle", a.handle); put("local_id", a.handle)
                        a.label?.let { put("label", it) }; put("active", a.isActive)
                        put("state", a.state.name)
                        a.latestResult?.status?.let { put("status", it.name) }
                        put("persistent", a.mode == ExecutionMode.PERSISTENT)
                    })
                }
            })
        }.toString()
        return ToolCallResult(success = true, resultJson = payload)
    }

    private suspend fun resolveAssignment(treeId: TreeId, args: JsonObject): AssignmentRecord? {
        val snap = executionService.snapshot(treeId)
        args.str("assignment_id")?.let { snap.assignments[it] }?.let { return it }
        args.str("child_session_id")?.let { snap.byChildSessionId(SessionId(it)) }?.let { return it }
        args.str("handle")?.let { snap.byHandle(it) }?.let { return it }
        return null
    }

    private fun failure(code: String, message: String): ToolCallResult = ToolCallResult(
        success = false,
        resultJson = buildJsonObject { put("ok", false); put("code", code); put("message", message) }.toString(),
    )

    private fun JsonObject.str(key: String): String? =
        (this[key] as? JsonPrimitive)?.contentOrNull?.trim()?.takeIf { it.isNotEmpty() }

    private fun JsonObject.long(key: String): Long? = (this[key] as? JsonPrimitive)?.longOrNull

    companion object {
        const val DEFAULT_PROVIDER_ID: String = "subagent"
        const val TOOL_SPAWN: String = "spawn_subagent"
        const val TOOL_AWAIT: String = "await_subagent"
        const val TOOL_STEER: String = "steer_subagent"
        const val TOOL_CLOSE: String = "close_subagent"
        const val TOOL_LIST: String = "list_subagents"

        private val DESCRIPTORS: List<ToolDescriptor> = listOf(
            ToolDescriptor(
                name = TOOL_SPAWN,
                description = "Spawn an isolated one-shot child subagent for a focused, self-contained subtask. Batch multiple spawn_subagent calls in one turn to run in parallel, then collect results with await_subagent. Presets: worker (read/write/shell), explorer (read-only), verifier (read + verification).",
                inputSchemaJson = """{"type":"object","properties":{"prompt":{"type":"string"},"label":{"type":"string"},"preset":{"type":"string","enum":["explorer","worker","verifier"]}},"required":["prompt"],"additionalProperties":false}""",
                effectKind = "MUTATING",
            ),
            ToolDescriptor(
                name = TOOL_AWAIT,
                description = "Wait for a one-shot child subagent (by child_session_id or assignment_id) to settle, return its authoritative result, and atomically acknowledge delivery.",
                inputSchemaJson = """{"type":"object","properties":{"child_session_id":{"type":"string"},"assignment_id":{"type":"string"},"handle":{"type":"string"},"timeout_seconds":{"type":"integer"}},"additionalProperties":false}""",
                effectKind = "MUTATING",
            ),
            ToolDescriptor(
                name = TOOL_STEER,
                description = "Deliver a live steering message to an active child subagent.",
                inputSchemaJson = """{"type":"object","properties":{"child_session_id":{"type":"string"},"assignment_id":{"type":"string"},"handle":{"type":"string"},"message":{"type":"string"}},"required":["message"],"additionalProperties":false}""",
                effectKind = "MUTATING",
            ),
            ToolDescriptor(
                name = TOOL_CLOSE,
                description = "Interrupt and permanently close a child subagent session.",
                inputSchemaJson = """{"type":"object","properties":{"child_session_id":{"type":"string"},"assignment_id":{"type":"string"},"handle":{"type":"string"},"reason":{"type":"string"}},"additionalProperties":false}""",
                effectKind = "MUTATING",
            ),
            ToolDescriptor(
                name = TOOL_LIST,
                description = "List one-shot child subagent assignments owned by the current session.",
                inputSchemaJson = """{"type":"object","properties":{},"additionalProperties":false}""",
                effectKind = "READ_ONLY",
            ),
        )
    }
}
