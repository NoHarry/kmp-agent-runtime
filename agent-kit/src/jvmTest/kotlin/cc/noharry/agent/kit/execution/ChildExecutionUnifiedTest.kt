@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.kit.execution

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.appserver.core.AppServer
import cc.noharry.agent.appserver.core.AppServerConfig
import cc.noharry.agent.appserver.core.ProfilePermissionPolicy
import cc.noharry.agent.appserver.multiagent.MultiAgentPlugin
import cc.noharry.agent.appserver.multiagent.MultiAgentPluginConfig
import cc.noharry.agent.appserver.multiagent.SwarmProfileConstraint
import cc.noharry.agent.appserver.protocol.ApprovalMode
import cc.noharry.agent.appserver.protocol.ConnectionCeilingDto
import cc.noharry.agent.appserver.protocol.InitializeParams
import cc.noharry.agent.appserver.protocol.SessionCreateParams
import cc.noharry.agent.appserver.protocol.client.AppClient
import cc.noharry.agent.appserver.protocol.transport.InProcessChannels
import cc.noharry.agent.kit.board.BoardMemberState
import cc.noharry.agent.kit.board.BoardService
import cc.noharry.agent.kit.subagent.AgentHostProfileCeiling
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.subagent.AgentPresets
import cc.noharry.agent.kit.subagent.AgentProfileLoader
import cc.noharry.agent.kit.subagent.SubagentToolProvider
import cc.noharry.agent.kit.swarm.BoardStreamObserver
import cc.noharry.agent.kit.swarm.SwarmCoordinator
import cc.noharry.agent.kit.swarm.SwarmMemberSpec
import cc.noharry.agent.kit.swarm.SwarmToolProvider
import cc.noharry.agent.model.WireModelClientFactory
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.ExtensionStream
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.SessionOptions
import cc.noharry.agent.session.TurnExecutionBinding
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolAccess
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolExecutionTrustLevel
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.spi.model.ModelClient
import cc.noharry.agent.spi.model.ModelEvent
import cc.noharry.agent.spi.model.ModelRequest
import cc.noharry.agent.store.AcquireResult
import cc.noharry.agent.store.DurabilityMode
import cc.noharry.agent.store.MemorySessionStore
import cc.noharry.agent.store.OperationId
import cc.noharry.agent.store.PendingEvent
import cc.noharry.agent.store.SessionChange
import cc.noharry.agent.store.StreamId
import cc.noharry.agent.store.TreeId
import cc.noharry.agent.store.WriteAuthority
import cc.noharry.agent.store.file.engine.FlogSessionStore
import cc.noharry.agent.store.file.platform.FlogConfig
import java.io.File
import java.nio.file.Files
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive

/** Phase 2 conformance, security, and `.flog` crash-boundary verification for unified Ring-2 execution. */
class ChildExecutionUnifiedTest {
    @Test
    fun swarmWorkerPlainTextFinalResponseIsNeverDroppedAndAwaitResultsAcksAtomically() = withDiskScope("p2-plain-") { dir, scope ->
        val store = openFlog(dir)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = plainTextSwarmModel(), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL, maxSubagentDepth = 2))
        val root = rt.createSession(SessionOptions(title = "root"))
        val treeId = TreeId(root.id.value)
        val exec = ChildExecutionService(rt, scope)
        val board = BoardService(store, BoardService.contributionSubmitter { _, c -> rt.contributeExtension(root.id, c) })
        val coord = SwarmCoordinator(rt, exec, board, scope, BoardStreamObserver(rt::observeStream))
        val tools = SwarmToolProvider(rt, coord)
        try {
            val member = coord.addMember(treeId, root.id, SwarmMemberSpec("arch", AgentPreset.EXPLORER, "analyze-arch"))
            awaitCondition { coord.status(treeId).parkedCount == 1 }
            val status = coord.status(treeId).members.single()
            assertEquals(AssignmentResultStatus.SUCCEEDED, status.latestResultStatus)
            assertTrue(status.latestResultSummary.orEmpty().contains("Architecture: 3 clean rings."))

            val waitRes = tools.callTool("wait_for_updates", """{"since_seq":0,"timeout_seconds":2}""", ToolCallContext(root.id.value, "c1", "r1"))
            assertTrue(waitRes.success && "Architecture: 3 clean rings." in waitRes.resultJson, waitRes.resultJson)

            val binding = TurnExecutionBinding(
                toolProviders = listOf(tools),
                providerTrustLevels = mapOf(SwarmToolProvider.DEFAULT_PROVIDER_ID to ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY),
            )
            val parentTurn = root.startTurn(TurnInput.text("collect-swarm-results"), binding = binding).await()
            assertEquals(TurnStatus.COMPLETED, parentTurn.status)
            assertTrue("Architecture: 3 clean rings." in parentTurn.finalResponse, parentTurn.finalResponse)
            val ext = rt.scopedExtensions(setOf(SwarmToolProvider.DEFAULT_PROVIDER_ID))
            assertTrue(ext.pendingWork(treeId, ExtensionStream("swarm.delivery")).isEmpty())
            assertEquals(AssignmentState.CONSUMED, exec.snapshot(treeId).assignments["asg:${member.sessionId}"]?.state)
        } finally { coord.shutdown(); exec.shutdown(); rt.shutdown(); store.close() }
    }

    @Test
    fun silentEmptyParkRejectedAndEmptyPlainTurnClassifiedAsMissingResult() = withDiskScope("p2-missing-") { dir, scope ->
        val store = openFlog(dir)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = emptyWorkerModel(), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val root = rt.createSession(SessionOptions(title = "root"))
        val treeId = TreeId(root.id.value)
        val exec = ChildExecutionService(rt, scope)
        val board = BoardService(store, BoardService.contributionSubmitter { _, c -> rt.contributeExtension(root.id, c) })
        lateinit var tools: SwarmToolProvider
        val coord = SwarmCoordinator(
            rt, exec, board, scope,
            wakeBindingFactory = {
                TurnExecutionBinding(toolProviders = listOf(tools), providerTrustLevels = mapOf("swarm" to ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY))
            },
        )
        tools = SwarmToolProvider(rt, coord)
        try {
            val m1 = coord.addMember(treeId, root.id, SwarmMemberSpec("silent-parker", AgentPreset.EXPLORER, "try-silent-park"))
            val m2 = coord.addMember(treeId, root.id, SwarmMemberSpec("empty-finisher", AgentPreset.EXPLORER, "finish-empty"))
            awaitCondition { coord.status(treeId).parkedCount == 2 }
            val byName = coord.status(treeId).members.associateBy { it.name }
            assertEquals(AssignmentResultStatus.SUCCEEDED, byName["silent-parker"]?.latestResultStatus)
            assertTrue(byName["silent-parker"]?.latestResultSummary.orEmpty().contains("recovered-after-report-required"))
            assertEquals(AssignmentResultStatus.MISSING_RESULT, byName["empty-finisher"]?.latestResultStatus)
            assertFalse(byName["empty-finisher"]?.missingResultReason.isNullOrBlank())
            val directSilent = tools.callTool("report_and_park", "{}", ToolCallContext(m2.sessionId, "c-s", "r-s"))
            assertFalse(directSilent.success)
            assertTrue("REPORT_REQUIRED" in directSilent.resultJson, directSilent.resultJson)
            assertEquals(m1.sessionId, byName["silent-parker"]?.sessionId)
        } finally { coord.shutdown(); exec.shutdown(); rt.shutdown(); store.close() }
    }

    @Test
    fun oneShotSubagentAwaitAtomicallyAcksDeliveryViaConsumptionReceipt() = withDiskScope("p2-suback-") { dir, scope ->
        val store = openFlog(dir)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = oneShotFlowModel(), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        val subTools = SubagentToolProvider(rt, exec)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val treeId = TreeId(root.id.value)
            val binding = TurnExecutionBinding(
                toolProviders = listOf(subTools),
                providerTrustLevels = mapOf(SubagentToolProvider.DEFAULT_PROVIDER_ID to ToolExecutionTrustLevel.TRUSTED_FIRST_PARTY),
            )
            val turn = root.startTurn(TurnInput.text("run-oneshot-flow"), binding = binding).await()
            assertEquals(TurnStatus.COMPLETED, turn.status)
            assertTrue("oneshot-answer-42" in turn.finalResponse, turn.finalResponse)
            val ext = rt.scopedExtensions(setOf(SubagentToolProvider.DEFAULT_PROVIDER_ID))
            assertTrue(ext.pendingWork(treeId, ExtensionStream("subagent.delivery")).isEmpty())
            val record = exec.listAssignments(treeId, root.id).single()
            assertEquals(AssignmentState.CONSUMED, record.state)
            assertEquals(AssignmentResultStatus.SUCCEEDED, record.latestResult?.status)
            assertEquals("oneshot-answer-42", record.latestResult?.effectiveOutput())
        } finally { exec.shutdown(); rt.shutdown(); store.close() }
    }

    @Test
    fun humanFriendlyMemberNamesNormalizeWithoutErrorsAndPreserveDisplayName() = withDiskScope("p2-handles-") { dir, scope ->
        val store = openFlog(dir)
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = simpleTextModel("ok"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec = ChildExecutionService(rt, scope)
        val board = BoardService(store, BoardService.contributionSubmitter { tid, c -> rt.contributeExtension(SessionId(tid.value), c) })
        val coord = SwarmCoordinator(rt, exec, board, scope)
        val tools = SwarmToolProvider(rt, coord)
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val treeId = TreeId(root.id.value)
            val r1 = tools.callTool("swarm_add", """{"name":"Architecture & Structure Specialist","preset":"explorer","brief":"b1"}""", ToolCallContext(root.id.value, "c1", "r1"))
            val r2 = tools.callTool("swarm_add", """{"name":"Architecture & Structure Specialist","preset":"explorer","brief":"b2"}""", ToolCallContext(root.id.value, "c2", "r2"))
            val r3 = tools.callTool("swarm_add", """{"name":"中文分析器!!","preset":"explorer","brief":"b3"}""", ToolCallContext(root.id.value, "c3", "r3"))
            assertTrue(r1.success && r2.success && r3.success)
            val j1 = Json.parseToJsonElement(r1.resultJson).jsonObject
            val j2 = Json.parseToJsonElement(r2.resultJson).jsonObject
            val j3 = Json.parseToJsonElement(r3.resultJson).jsonObject
            assertEquals("architecture-structure-specialis", j1["handle"]?.jsonPrimitive?.content)
            assertEquals("Architecture & Structure Specialist", j1["display_name"]?.jsonPrimitive?.content)
            assertEquals("architecture-structure-special-2", j2["handle"]?.jsonPrimitive?.content)
            assertEquals("worker", j3["handle"]?.jsonPrimitive?.content)
            assertEquals("中文分析器!!", j3["display_name"]?.jsonPrimitive?.content)
            assertFailsWith<IllegalArgumentException> { SwarmMemberSpec("coordinator", AgentPreset.WORKER, "nope") }
            awaitCondition { coord.status(treeId).parkedCount == 3 }
        } finally { coord.shutdown(); exec.shutdown(); rt.shutdown(); store.close() }
    }

    @Test
    fun disjointAllowlistsYieldToolAccessNoneAndNestedSwarmToSubagentIsMonotonic() = withDiskScope("p2-perm-") { dir, scope ->
        val disjoint = AgentProfileLoader.resolveProfile(
            AgentPreset.EXPLORER,
            hostCeiling = AgentHostProfileCeiling(allowedTools = setOf("nonexistent_tool")),
        )
        assertTrue(disjoint.restrictToAllowedTools && disjoint.allowedTools.isEmpty())
        assertEquals(ToolAccess.None, disjoint.toToolAccess())
        assertFalse(disjoint.isToolAllowed("read_file"))
        assertEquals(
            ToolAccess.None,
            AgentPresets.forPreset(AgentPreset.EXPLORER).toToolAccess().intersect(ToolAccess.of(tools = setOf("only_other"))),
        )

        verifyNestedSwarmToSubagentMonotonicity(dir, scope)
    }

    private suspend fun verifyNestedSwarmToSubagentMonotonicity(dir: File, scope: CoroutineScope) {
        val shellCalls = AtomicInteger(0)
        val multiAgent = MultiAgentPlugin(MultiAgentPluginConfig(enableSubagentTools = true, enableSwarmTools = true, maxDepth = 2))
        val shellTool = object : ToolProvider {
            override val providerId = "sh"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override suspend fun listTools() = listOf(ToolDescriptor("exec_command", "sh", """{"type":"object"}""", effectKind = "MUTATING"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                shellCalls.incrementAndGet(); return ToolCallResult(true, """{"ok":true}""")
            }
        }
        val store = openFlog(dir)
        val server = AppServer(
            AppServerConfig(
                store = store, clientFactory = WireModelClientFactory { nestedSwarmSubagentModel() },
                profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, shellEnabled = true, fileEditEnabled = true),
                toolProviders = listOf(shellTool), plugins = listOf(multiAgent), maxSubagentDepth = 2,
            ),
        )
        try {
            server.start()
            val (cCh, sCh) = InProcessChannels.pair(capacity = 256)
            server.attach(sCh, "c-mono")
            val client = AppClient(cCh, scope)
            client.initialize(InitializeParams("tui", ceiling = ConnectionCeilingDto(maxApprovalMode = ApprovalMode.APPROVE_ALL, allowShell = false)))
            val sid = client.createSession(SessionCreateParams()).sessionId
            val treeId = TreeId(sid)
            val noShellAuth = multiAgent.deriveSwarmAuthorization(
                treeId, SessionId(sid), AgentPreset.WORKER,
                profileConstraint = SwarmProfileConstraint(allowShell = false),
            )
            assertFalse(noShellAuth.allowShell)
            val m = multiAgent.swarmCoordinator.addMember(treeId, SessionId(sid), SwarmMemberSpec("sw-parent", AgentPreset.WORKER, "spawn-child-shell", authorizationJson = noShellAuth.encodeJson()))
            awaitCondition { multiAgent.swarmCoordinator.status(treeId).members.first { it.memberId == m.memberId }.state == BoardMemberState.PARKED }
            assertEquals(0, shellCalls.get(), "Nested Swarm(allowShell=false)->Subagent must NEVER run shell")
            client.close()
        } finally { server.shutdown(); store.close() }
    }

    @Test
    fun flogCrashRecoveryHandlesAllBoundariesAndReadsLegacy102Subagents() = withDiskScope("p2-crash-") { dir, scope ->
        val modelRuns = AtomicInteger(0)
        val seed = seedCrashBoundariesOnDisk(dir, scope, modelRuns)
        assertEquals(1, modelRuns.get())

        val store2 = openFlog(dir)
        val rt2 = DefaultAgentRuntime(store2, RuntimeConfig(modelClient = countingModel(modelRuns, "recovered-run"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec2 = ChildExecutionService(rt2, scope)
        try {
            exec2.recoverTree(seed.treeId)
            val resNotStarted = assertNotNull(exec2.awaitAssignment(seed.treeId, seed.notStartedId, 5_000L))
            assertEquals(AssignmentResultStatus.SUCCEEDED, resNotStarted.status)
            assertEquals("recovered-run", resNotStarted.effectiveOutput())
            assertEquals(2, modelRuns.get())

            val snap = exec2.snapshot(seed.treeId)
            val finRec = assertNotNull(snap.assignments[seed.finishedBeforeSettleId])
            assertEquals(AssignmentResultStatus.SUCCEEDED, finRec.latestResult?.status)
            assertEquals("pre-crash-done", finRec.latestResult?.effectiveOutput())
            val crashRec = assertNotNull(snap.assignments[seed.midTurnCrashId])
            assertEquals(AssignmentResultStatus.INTERRUPTED, crashRec.latestResult?.status)
            assertEquals("PROCESS_ENDED", crashRec.latestResult?.errorCode)

            val withLegacy = exec2.listAssignments(seed.treeId, seed.rootId, includeLegacy = true)
            val legacy = assertNotNull(withLegacy.firstOrNull { it.childSessionId == "legacy-child-102" })
            assertEquals(AssignmentResultStatus.SUCCEEDED, legacy.latestResult?.status)
            assertEquals("legacy-102-payload", legacy.latestResult?.effectiveOutput())
        } finally { exec2.shutdown(); rt2.shutdown(); store2.close() }
    }

    @Test
    fun idempotentLaunchRetryAvoidsDigestConflictAndCancelLeavesZeroClaimableDeliveries() = withDiskScope("p2-hard-") { dir, scope ->
        val store = openFlog(dir)
        val started = kotlinx.coroutines.CompletableDeferred<Unit>()
        val release = kotlinx.coroutines.CompletableDeferred<Unit>()
        val blockingModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                started.complete(Unit); release.await(); emit(ModelEvent.TextDelta("done")); emit(ModelEvent.Completed)
            }
        }
        val rt = DefaultAgentRuntime(store, RuntimeConfig(modelClient = blockingModel, defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL, dispatcher = Dispatchers.Default))
        val exec = ChildExecutionService(rt, scope, ExecutionConfig(maxConcurrentChildren = 1))
        try {
            val root = rt.createSession(SessionOptions(title = "root"))
            val treeId = TreeId(root.id.value)
            val spec = AssignmentSpec(OperationId("op-idem-1"), root.id, ExecutionMode.ONE_SHOT, "analyst", preset = AgentPreset.EXPLORER, brief = "run", deliveryNamespace = "subagent")
            val first = exec.launchAssignment(spec)
            started.await()
            val retry = exec.launchAssignment(spec)
            assertEquals(first.assignmentId, retry.assignmentId)
            assertEquals("analyst", retry.handle)
            assertFailsWith<IllegalStateException> { exec.launchAssignment(spec.copy(brief = "different-brief")) }

            assertTrue(exec.cancelAssignment(treeId, first.assignmentId, "user-cancelled"))
            val ext = rt.scopedExtensions(setOf("subagent"))
            assertTrue(ext.pendingWork(treeId, ExtensionStream("subagent.delivery")).isEmpty())
            assertEquals(null, exec.claimDeliveryForConsumption(treeId, first.assignmentId, root.id.value, "tok-1"))
            assertEquals(AssignmentState.CANCELLED, exec.snapshot(treeId).assignments[first.assignmentId]?.state)
        } finally { release.complete(Unit); exec.shutdown(); rt.shutdown(); store.close() }
    }

    @Test
    fun oneShotPersistedAuthorizationSurvivesRestartWithoutWideningAndToolOwnershipEnforced() = withDiskScope("p2-authrestart-") { dir, scope ->
        val shellCalls = AtomicInteger(0)
        val probe = object : ToolProvider {
            override val providerId = "sh"
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override suspend fun listTools() = listOf(ToolDescriptor("exec_command", "sh", """{"type":"object"}""", effectKind = "MUTATING"))
            override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult {
                shellCalls.incrementAndGet(); return ToolCallResult(true, """{"ok":true}""")
            }
        }
        val childModel = object : ModelClient {
            override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
            override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
                if ("exec_command" !in allText(request)) { emit(ModelEvent.ToolCall("sh1", "exec_command", "{}")); emit(ModelEvent.Completed) }
                else { emit(ModelEvent.TextDelta("shell-blocked-after-restart")); emit(ModelEvent.Completed) }
            }
        }
        val store1 = openFlog(dir)
        val ma1 = MultiAgentPlugin(MultiAgentPluginConfig(enableSubagentTools = true, enableSwarmTools = true))
        val s1 = AppServer(AppServerConfig(store1, WireModelClientFactory { childModel }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, shellEnabled = false, fileEditEnabled = true), toolProviders = listOf(probe), plugins = listOf(ma1)))
        val (treeId, assignId) = try {
            s1.start()
            val root = s1.agentRuntime.createSession(SessionOptions(title = "r"))
            val tid = TreeId(root.id.value)
            val a = ma1.executionService.launchAssignment(AssignmentSpec(OperationId("op-persist-auth"), root.id, ExecutionMode.ONE_SHOT, "restricted", preset = AgentPreset.WORKER, brief = "try-shell", deliveryNamespace = "subagent", autoLaunch = false))
            assertNotNull(a.authorizationJson)
            tid to a.assignmentId
        } finally { s1.shutdown(); store1.close() }

        val store2 = openFlog(dir)
        val ma2 = MultiAgentPlugin(MultiAgentPluginConfig(enableSubagentTools = true, enableSwarmTools = true))
        val s2 = AppServer(AppServerConfig(store2, WireModelClientFactory { childModel }, profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL, shellEnabled = true, fileEditEnabled = true), toolProviders = listOf(probe), plugins = listOf(ma2)))
        try {
            s2.start()
            ma2.executionService.recoverTree(treeId)
            val res = assertNotNull(ma2.executionService.awaitAssignment(treeId, assignId, 5_000L))
            assertEquals(AssignmentResultStatus.SUCCEEDED, res.status)
            assertEquals(0, shellCalls.get(), "Recovered one-shot subagent must NOT widen allowShell=false on permissive restart")

            val subTools = SubagentToolProvider(s2.agentRuntime, ma2.executionService)
            val sibling = s2.agentRuntime.sessionTree.createChild(cc.noharry.agent.session.CreateChildRequest(OperationId("op-sib"), SessionId(treeId.value))).node.sessionId
            val deniedAwait = subTools.callTool("await_subagent", """{"assignment_id":"$assignId"}""", ToolCallContext(sibling.value, "c1", "r1"))
            assertFalse(deniedAwait.success); assertTrue("UNAUTHORIZED_SUBAGENT_ACCESS" in deniedAwait.resultJson)
            val deniedClose = subTools.callTool("close_subagent", """{"assignment_id":"$assignId"}""", ToolCallContext(sibling.value, "c2", "r2"))
            assertFalse(deniedClose.success); assertTrue("UNAUTHORIZED_SUBAGENT_ACCESS" in deniedClose.resultJson)
            val deniedSwarmAwait = ma2.swarmToolProvider.callTool("await_results", "{}", ToolCallContext(sibling.value, "c3", "r3"))
            assertFalse(deniedSwarmAwait.success); assertTrue("UNAUTHORIZED_AWAIT_RESULTS" in deniedSwarmAwait.resultJson)
        } finally { s2.shutdown(); store2.close() }
    }

    private data class CrashSeed(val treeId: TreeId, val rootId: SessionId, val notStartedId: String, val finishedBeforeSettleId: String, val midTurnCrashId: String)

    private suspend fun seedCrashBoundariesOnDisk(dir: File, scope: CoroutineScope, modelRuns: AtomicInteger): CrashSeed {
        val store1 = openFlog(dir)
        val rt1 = DefaultAgentRuntime(store1, RuntimeConfig(modelClient = countingModel(modelRuns, "pre-crash-done"), defaultApprovalPolicy = ApprovalPolicy.APPROVE_ALL))
        val exec1 = ChildExecutionService(rt1, scope)
        val root = rt1.createSession(SessionOptions(title = "crash-root"))
        val treeId = TreeId(root.id.value)
        // Boundary A: created (autoLaunch=false) before start -> NotStarted on reopen.
        val aNotStarted = exec1.launchAssignment(AssignmentSpec(OperationId("op-a"), root.id, ExecutionMode.ONE_SHOT, "not-started", preset = AgentPreset.WORKER, brief = "run-after-crash", autoLaunch = false))
        // Boundary B: child turn finished on .flog, but AssignmentSettled never committed.
        val aFin = exec1.launchAssignment(AssignmentSpec(OperationId("op-b"), root.id, ExecutionMode.ONE_SHOT, "fin-unsettle", preset = AgentPreset.WORKER, brief = "finish-before-crash", autoLaunch = false))
        val reqFin = ExecutionRecovery.defaultRequestId(aFin.assignmentId, "a1")
        rt1.openSession(SessionId(aFin.childSessionId)).startTurn(TurnInput.text("finish-before-crash"), binding = TurnExecutionBinding(requestId = reqFin)).await()
        // Boundary C: child turn crashed mid-turn (TurnStarted without TurnFinished).
        val aCrash = exec1.launchAssignment(AssignmentSpec(OperationId("op-c"), root.id, ExecutionMode.ONE_SHOT, "mid-crash", preset = AgentPreset.WORKER, brief = "crash-mid-turn", autoLaunch = false))
        val reqCrash = ExecutionRecovery.defaultRequestId(aCrash.assignmentId, "a1")
        val lease = store1.acquire(treeId) as AcquireResult.Acquired
        val auth = WriteAuthority.TreeOwner(treeId, lease.lease.epoch)
        store1.commit(
            treeId,
            SessionChange(
                OperationId("seed-crash-and-legacy"), "seed", auth, DurabilityMode.BARRIER_SYNC,
                events = listOf(
                    PendingEvent(StreamId.forSession(SessionId(aCrash.childSessionId)), "v2.turn.started", """{"turnId":"t-crash","spanId":"sp-1","inputText":"crash","requestId":"$reqCrash"}""", TurnId("t-crash"), "sp-1", 10L),
                    PendingEvent(StreamId.forSession(root.id), "v2.subagent.spawned", """{"childSessionId":"legacy-child-102","callId":"c-old","deliveryId":"del-old-1","label":"old-102"}""", null, null, 20L),
                    PendingEvent(StreamId.forSession(root.id), "v2.subagent.settled", """{"childSessionId":"legacy-child-102","reportKey":"rk-1","status":"COMPLETED","modelPayload":"legacy-102-payload","hostSummary":"legacy-102-payload","deliveryId":"del-old-1"}""", null, null, 21L),
                ),
            ),
        )
        lease.lease.release(); exec1.shutdown(); rt1.shutdown(); store1.close()
        return CrashSeed(treeId, root.id, aNotStarted.assignmentId, aFin.assignmentId, aCrash.assignmentId)
    }

    private fun plainTextSwarmModel(): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val text = allText(request)
            when {
                "analyze-arch" in text -> { emit(ModelEvent.TextDelta("Architecture: 3 clean rings.")); emit(ModelEvent.Completed) }
                "collect-swarm-results" in text && "await_results" !in text -> { emit(ModelEvent.ToolCall("aw1", "await_results", """{"members":["arch"]}""")); emit(ModelEvent.Completed) }
                else -> {
                    val toolOut = request.messages.lastOrNull { it.role == "tool" }?.content.orEmpty()
                    val summary = runCatching { Json.parseToJsonElement(toolOut).jsonObject["results"]?.jsonArray?.firstOrNull()?.jsonObject?.get("output")?.jsonPrimitive?.content }.getOrNull().orEmpty()
                    emit(ModelEvent.TextDelta("Collected: $summary")); emit(ModelEvent.Completed)
                }
            }
        }
    }

    private fun emptyWorkerModel(): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val text = allText(request)
            when {
                "try-silent-park" in text && "REPORT_REQUIRED" !in text -> { emit(ModelEvent.ToolCall("s1", "report_and_park", "{}")) ; emit(ModelEvent.Completed) }
                "try-silent-park" in text -> { emit(ModelEvent.ToolCall("s2", "report_and_park", """{"report":"recovered-after-report-required"}""")); emit(ModelEvent.Completed) }
                else -> emit(ModelEvent.Completed)
            }
        }
    }

    private fun oneShotFlowModel(): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val text = allText(request)
            when {
                "run-oneshot-flow" in text && "spawn_subagent" !in text -> { emit(ModelEvent.ToolCall("sp1", "spawn_subagent", """{"prompt":"compute-42","label":"calc"}""")); emit(ModelEvent.Completed) }
                "run-oneshot-flow" in text && "await_subagent" !in text -> {
                    val cid = Regex(""""child_session_id":"([^"]+)"""").find(text)!!.groupValues[1]
                    emit(ModelEvent.ToolCall("aw1", "await_subagent", """{"child_session_id":"$cid"}""")); emit(ModelEvent.Completed)
                }
                "run-oneshot-flow" in text -> { emit(ModelEvent.TextDelta("Parent got: oneshot-answer-42")); emit(ModelEvent.Completed) }
                else -> { emit(ModelEvent.TextDelta("oneshot-answer-42")); emit(ModelEvent.Completed) }
            }
        }
    }

    private fun nestedSwarmSubagentModel(): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            val text = allText(request)
            when {
                "spawn-child-shell" in text && "spawn_subagent" !in text -> { emit(ModelEvent.ToolCall("ns1", "spawn_subagent", """{"prompt":"try-run-shell","preset":"worker"}""")); emit(ModelEvent.Completed) }
                "spawn-child-shell" in text && "await_subagent" !in text -> {
                    val cid = Regex(""""child_session_id":"([^"]+)"""").find(text)!!.groupValues[1]
                    emit(ModelEvent.ToolCall("na1", "await_subagent", """{"child_session_id":"$cid"}""")); emit(ModelEvent.Completed)
                }
                "spawn-child-shell" in text -> { emit(ModelEvent.ToolCall("np1", "report_and_park", """{"report":"nested-checked"}""")); emit(ModelEvent.Completed) }
                "try-run-shell" in text && "exec_command" !in text -> { emit(ModelEvent.ToolCall("sh1", "exec_command", "{}")); emit(ModelEvent.Completed) }
                else -> { emit(ModelEvent.TextDelta("shell-denied-ok")); emit(ModelEvent.Completed) }
            }
        }
    }

    private fun simpleTextModel(reply: String): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { emit(ModelEvent.TextDelta(reply)); emit(ModelEvent.Completed) }
    }

    private fun countingModel(counter: AtomicInteger, reply: String): ModelClient = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe()
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow { counter.incrementAndGet(); emit(ModelEvent.TextDelta(reply)); emit(ModelEvent.Completed) }
    }

    private fun allText(request: ModelRequest): String =
        request.messages.joinToString("\n") { listOfNotNull(it.content, it.toolName, it.toolArgumentsJson).joinToString(" ") }

    private fun openFlog(dir: File): FlogSessionStore =
        FlogSessionStore(dir.absolutePath, FlogConfig(defaultDurability = DurabilityMode.BARRIER_SYNC))

    private fun withDiskScope(prefix: String, block: suspend (File, CoroutineScope) -> Unit) = runBlocking {
        val dir = Files.createTempDirectory(prefix).toFile()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        try { block(dir, scope) } finally { scope.cancel(); dir.deleteRecursively() }
    }

    private suspend fun awaitCondition(timeoutMs: Long = 8_000L, predicate: suspend () -> Boolean) {
        val end = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < end) { if (predicate()) return; delay(20L) }
        error("Condition not satisfied within ${timeoutMs}ms.")
    }
}
