@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    cc.noharry.agent.appserver.AppServerPluginApi::class,
)

package cc.noharry.agent.appserver

import cc.noharry.agent.ApprovalPolicy
import cc.noharry.agent.appserver.core.*
import cc.noharry.agent.appserver.multiagent.*
import cc.noharry.agent.appserver.protocol.*
import cc.noharry.agent.appserver.protocol.client.AppClient
import cc.noharry.agent.appserver.protocol.jsonrpc.JsonRpcException
import cc.noharry.agent.appserver.protocol.jsonrpc.ProtocolJson
import cc.noharry.agent.appserver.protocol.transport.InProcessChannels
import cc.noharry.agent.kit.board.BoardMemberState
import cc.noharry.agent.kit.execution.*
import cc.noharry.agent.model.WireModelClientFactory
import cc.noharry.agent.session.*
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.model.*
import cc.noharry.agent.store.*
import cc.noharry.agent.store.file.engine.FlogSessionStore
import java.nio.file.Files
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.serialization.json.*
import org.junit.Assert.*
import org.junit.Test

/** Faults are injected at the SessionStore boundary, with real Ring-1 admission and RPC dispatch. */
internal class LaunchTestStore(private val delegate: SessionStore = MemorySessionStore()) : SessionStore by delegate {
    val failures = ConcurrentLinkedQueue<String>()
    val onIntent = AtomicBoolean()
    var afterIntentRead: (suspend () -> Unit)? = null
    var onSummary: (suspend (SessionId) -> Unit)? = null
    var onCommit: (suspend (SessionChange) -> Unit)? = null

    override suspend fun commit(treeId: TreeId, change: SessionChange): CommitResult {
        onCommit?.invoke(change)
        if (change.events.any { it.type == failures.peek() }) {
            failures.remove()
            return CommitResult.StoreBusy
        }
        val result = delegate.commit(treeId, change)
        if (change.events.any { it.type == "ext.swarm.launch.intent" }) onIntent.set(true)
        return result
    }

    override suspend fun getSummary(sessionId: SessionId, includeDeleted: Boolean): SessionSummaryRecord? {
        onSummary?.invoke(sessionId)
        return delegate.getSummary(sessionId, includeDeleted)
    }

    override suspend fun loadEvents(
        treeId: TreeId, streamId: StreamId, afterSeq: Long, turnId: TurnId?, limit: Int?,
    ): List<StoredEvent> {
        val events = delegate.loadEvents(treeId, streamId, afterSeq, turnId, limit)
        if (streamId == StreamId.forSession(SessionId(treeId.value)) && onIntent.compareAndSet(true, false)) {
            afterIntentRead?.invoke()
        }
        return events
    }
}

internal class Phase3Host(
    val store: LaunchTestStore = LaunchTestStore(),
    limit: Int = 6,
    val now: AtomicLong = AtomicLong(10_000L),
    config: MultiAgentPluginConfig = MultiAgentPluginConfig(enableSwarmTools = true),
    durableCapacity: Int = 256,
) {
    val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    val plugin = MultiAgentPlugin(config)
    val entered = CompletableDeferred<Unit>()
    val release = CompletableDeferred<Unit>()
    val calls = AtomicInteger()
    private val model = object : ModelClient {
        override val providerConcurrency = ProviderConcurrencyDeclaration.threadSafe(8)
        override fun complete(request: ModelRequest): Flow<ModelEvent> = flow {
            calls.incrementAndGet()
            if (request.messages.any { "hold-worker" in it.content }) {
                entered.complete(Unit)
                release.await()
            }
            if (request.messages.any { "fail-worker" in it.content }) error("intentional worker failure")
            emit(ModelEvent.UsageDelta(inputTokens = 7, outputTokens = 3))
            emit(ModelEvent.TextDelta("ok"))
            emit(ModelEvent.Completed)
        }
    }
    val server = AppServer(AppServerConfig(
        store, WireModelClientFactory { model }, plugins = listOf(plugin), nowMillis = now::get,
        profilePolicy = ProfilePermissionPolicy(ApprovalPolicy.APPROVE_ALL),
        maxConcurrentSubagents = limit, durableChannelCapacity = durableCapacity,
    ))
    lateinit var client: AppClient
    lateinit var sid: String
    val tree get() = TreeId(sid)
    val root get() = SessionId(sid)
    val toolContext get() = ToolCallContext(sid, "round4", "probe")

    fun run(existing: String? = null, body: suspend Phase3Host.() -> Unit) = runBlocking {
        server.start()
        val (local, remote) = InProcessChannels.pair(capacity = 256)
        server.attach(remote, "round4")
        client = AppClient(local, scope)
        try {
            withTimeout(15_000L) {
                client.initialize(InitializeParams("tui"))
                sid = existing ?: client.createSession().sessionId
                body()
            }
        } finally {
            release.complete(Unit)
            client.close()
            scope.cancel()
            server.shutdown()
        }
    }

    fun launch(id: String? = "stable", count: Int = 1, deadline: Long? = null) = SwarmLaunchParams(
        sid, "coordinate", List(count) { SwarmLaunchMemberSpecDto("worker$it", brief = "brief $it") },
        requestId = id, deadlineMillis = deadline,
    )

    suspend fun expectRejection(params: SwarmLaunchParams): JsonRpcException {
        val error = runCatching { client.swarmLaunch(params) }.exceptionOrNull()
        assertTrue("Expected a failed launch, got $error", error is JsonRpcException)
        return error as JsonRpcException
    }

    suspend fun records() = plugin.swarmLaunchExt.read(tree, SwarmLaunchManager.LAUNCH_STREAM).records
    suspend fun assignments() = plugin.executionService.snapshot(tree).assignments.values.toList()
    suspend fun oneShot(brief: String, autoLaunch: Boolean = true) = plugin.executionService.launchAssignment(
        AssignmentSpec(OperationId("test:$brief"), root, ExecutionMode.ONE_SHOT, brief, brief = brief, autoLaunch = autoLaunch),
    )
}

class Phase3LaunchTransactionTest {
    @Test
    fun rejectedReceiptPreservesGenerationAndCoordinatorAcrossRealFlogRestart() {
        val dir = Files.createTempDirectory("launch-receipt").toFile()
        var sid = ""
        var original = ""
        var worker = ""
        try {
            val first = FlogSessionStore(dir.absolutePath)
            try {
                Phase3Host(LaunchTestStore(first)).run {
                    sid = this.sid
                    store.failures += "ext.swarm.launch.receipt"
                    expectRejection(launch())
                    val request = "swarm:launch:coord:$sid:stable:g0"
                    val outcomes = server.agentRuntime.turnOutcomes
                    while (outcomes.resolveRequest(root, request) !is TurnLookup.Finished) delay(10)
                    original = (outcomes.resolveRequest(root, request) as TurnLookup.Finished).outcome.turnId.value
                    while (plugin.boardService.snapshot(tree).members.values.single().state != BoardMemberState.PARKED) delay(10)
                    worker = plugin.boardService.snapshot(tree).members.keys.single()
                    assertEquals(listOf("launch.intent"), records().map { it.eventType })
                    assertEquals(2, calls.get())
                }
            } finally { runBlocking { first.close() } }
            val second = FlogSessionStore(dir.absolutePath)
            try {
                Phase3Host(LaunchTestStore(second)).run(sid) {
                    val resumed = client.swarmLaunch(launch())
                    assertEquals(original, resumed.turnId)
                    assertEquals(listOf(worker), resumed.launchedMemberIds)
                    assertEquals(resumed, client.swarmLaunch(launch()))
                    assertEquals(0, calls.get())
                    assertEquals(listOf("launch.intent", "launch.receipt"), records().map { it.eventType })
                }
            } finally { runBlocking { second.close() } }
        } finally { dir.deleteRecursively() }
    }

    @Test
    fun failedRegistrationCancelsUnregisteredChildBeforeCompensationAndRetry() = Phase3Host().run {
        store.failures += "ext.board.member.registered"
        expectRejection(launch())
        val orphan = assignments().single()
        assertEquals(AssignmentState.CANCELLED, orphan.state)
        assertEquals(SessionLifecycle.CLOSED, server.agentRuntime.sessionTree.inspect(SessionId(orphan.childSessionId)).lifecycle)
        assertTrue(plugin.boardService.snapshot(tree).members.isEmpty())
        assertEquals("launch.compensated", records().last().eventType)
        assertEquals(1, client.swarmLaunch(launch()).launchedMemberIds.size)
        assertEquals(1, assignments().count { it.state != AssignmentState.CANCELLED })
        assertEquals(1, Json.parseToJsonElement(records().last().payloadJson).jsonObject.getValue("attemptGen").jsonPrimitive.int)
    }

    @Test
    fun failedCompensationPersistenceSurfacesAndNextRetryReconcilesBeforeCreating() = Phase3Host().run {
        store.failures += "ext.board.member.registered"
        store.failures += "ext.swarm.launch.compensated"
        val err = expectRejection(launch())
        assertTrue(err.message.orEmpty().contains("launch.compensated"))
        assertEquals("launch.aborting", records().last().eventType)
        assertEquals(AssignmentState.CANCELLED, assignments().single().state)
        client.swarmLaunch(launch())
        assertEquals(
            listOf("launch.intent", "launch.aborting", "launch.compensated", "launch.intent", "launch.receipt"),
            records().map { it.eventType },
        )
        assertEquals(1, assignments().count { it.state != AssignmentState.CANCELLED })
    }

    @Test
    fun orphanCancellationFailureLeavesRollbackPendingUntilRetry() = Phase3Host().run {
        store.failures += "ext.board.member.registered"
        store.failures += "ext.execution.assignment.cancelled"
        expectRejection(launch())
        assertEquals("launch.aborting", records().last().eventType)
        assertEquals(AssignmentState.CREATED, assignments().single().state)
        client.swarmLaunch(launch())
        assertEquals(AssignmentState.CANCELLED, assignments().first().state)
        assertEquals(1, assignments().count { it.state != AssignmentState.CANCELLED })
    }

    @Test
    fun nextAnonymousLaunchReconcilesAnInterruptedRollbackBeforeCreatingWorkers() = Phase3Host(limit = 1).run {
        store.failures += "ext.board.member.registered"
        store.failures += "ext.execution.assignment.cancelled"
        expectRejection(launch(id = null))
        assertEquals("launch.aborting", records().last().eventType)
        assertEquals(1, client.swarmLaunch(launch(id = null)).launchedMemberIds.size)
        assertEquals(AssignmentState.CANCELLED, assignments().first().state)
        assertEquals(2, assignments().map { it.originOperationId }.distinct().size)
        assertEquals(
            listOf("launch.intent", "launch.aborting", "launch.compensated", "launch.intent", "launch.receipt"),
            records().map { it.eventType },
        )
    }

    @Test
    fun anonymousLaunchCleansOnlyItsOwnAssignmentsWhenSwarmAddInterleaves() = Phase3Host().run {
        val gate = CompletableDeferred<Unit>()
        val resume = CompletableDeferred<Unit>()
        store.afterIntentRead = { gate.complete(Unit); resume.await(); error("lookup interrupted") }
        val failed = scope.async { expectRejection(launch(id = null, count = 0)) }
        try {
            gate.await()
            val added = plugin.swarmToolProvider.callTool("swarm_add", """{"name":"independent","brief":"hold-worker"}""", toolContext)
            assertTrue(added.success)
            entered.await()
        } finally { resume.complete(Unit) }
        failed.await()
        assertEquals(AssignmentState.RUNNING, assignments().single().state)
        assertFalse(plugin.boardService.snapshot(tree).members.values.single().state == BoardMemberState.CLOSED)
        release.complete(Unit)
    }

    @Test
    fun runtimeChildCapacityAndOverlappingOneShotAreCheckedBeforeIntent() = Phase3Host(limit = 1).run {
        expectRejection(launch(count = 2))
        assertTrue(records().isEmpty())
        assertTrue(assignments().isEmpty())
        val child = oneShot("hold-worker")
        entered.await()
        expectRejection(launch())
        assertTrue(records().isEmpty())
        assertEquals(child.assignmentId, assignments().single().assignmentId)
        release.complete(Unit)
    }

    @Test
    fun rejectedChildTurnAfterPreflightCannotProduceReceipt() = Phase3Host().run {
        val failOnce = AtomicBoolean()
        store.onCommit = { change ->
            if (change.events.any { it.type == "ext.execution.attempt.started" }) failOnce.set(true)
        }
        store.onSummary = { id ->
            if (id != root && failOnce.compareAndSet(true, false)) error("child admission unavailable")
        }
        expectRejection(launch())
        assertEquals("launch.compensated", records().last().eventType)
        assertEquals(AssignmentState.CANCELLED, assignments().single().state)
        assertEquals(0, calls.get())
    }

    @Test
    fun expiryDuringCoordinatorSessionOpenRejectsBeforeModelExecution() = Phase3Host().run {
        val opening = AtomicBoolean()
        store.afterIntentRead = { opening.set(true) }
        store.onSummary = { id -> if (id == root && opening.compareAndSet(true, false)) now.addAndGet(3000) }
        expectRejection(launch(count = 0, deadline = 1000L))
        assertEquals(0, calls.get())
        val intent = Json.parseToJsonElement(records().first().payloadJson).jsonObject
        assertEquals(11000L, intent.getValue("deadlineEpochMillis").jsonPrimitive.long)
        assertEquals("launch.compensated", records().last().eventType)
    }

    @Test
    fun retryCannotRefreshAnExpiredPersistedIntent() = Phase3Host().run {
        val params = launch(count = 0, deadline = 1000L)
        val intent = buildJsonObject {
            put("sessionId", sid); put("requestId", "stable"); put("attemptGen", 0)
            put("fingerprint", ProtocolJson.encodeToString(SwarmLaunchParams.serializer(), params))
            put("deadlineEpochMillis", now.get() - 1)
        }
        val write = ExtensionWrite(SwarmLaunchManager.LAUNCH_STREAM, "swarm", "launch.intent", intent.toString())
        plugin.swarmLaunchExt.commit(tree, ExtensionBatch(OperationId("seed"), events = listOf(write)))
        expectRejection(params)
        assertEquals(0, calls.get())
        assertEquals("launch.compensated", records().last().eventType)
    }
}
