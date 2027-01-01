@file:OptIn(
    cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class,
    cc.noharry.agent.appserver.AppServerPluginApi::class,
)

package cc.noharry.agent.appserver

import cc.noharry.agent.TurnInput
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.Usage
import cc.noharry.agent.appserver.core.ConnectionCeiling
import cc.noharry.agent.appserver.core.ServerConnectionSession
import cc.noharry.agent.appserver.multiagent.MultiAgentPluginConfig
import cc.noharry.agent.appserver.plugin.*
import cc.noharry.agent.appserver.protocol.*
import cc.noharry.agent.appserver.protocol.client.AppClient
import cc.noharry.agent.appserver.protocol.jsonrpc.JsonRpcMessage
import cc.noharry.agent.appserver.protocol.jsonrpc.JsonRpcNotification
import cc.noharry.agent.appserver.protocol.transport.InProcessChannels
import cc.noharry.agent.appserver.protocol.transport.MessageChannel
import cc.noharry.agent.kit.board.BoardMutationResult
import cc.noharry.agent.kit.board.BoardService
import cc.noharry.agent.kit.execution.AssignmentResultStatus
import cc.noharry.agent.kit.execution.ChildBindingRequest
import cc.noharry.agent.kit.execution.ExecutionNamespaces
import cc.noharry.agent.kit.subagent.AgentPresets
import cc.noharry.agent.kit.trajectory.TrajectoryProjector
import cc.noharry.agent.session.*
import cc.noharry.agent.store.CommitResult
import cc.noharry.agent.store.DeliveryId
import cc.noharry.agent.store.OperationId
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.first
import kotlinx.serialization.json.*
import org.junit.Assert.*
import org.junit.Test

class Phase3DeliveryAndLifecycleTest {
    private suspend fun Phase3Host.install(
        grant: PluginGrant, registration: (PluginRegistrar) -> Unit = {},
    ): PluginRuntimeBridge {
        lateinit var captured: PluginRuntimeBridge
        val probe = object : AppServerPlugin {
            override val pluginId = "probe"
            override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) {
                captured = runtimeBridge
                registration(registrar)
            }
        }
        assertTrue(server.installPlugin(probe, grant))
        return captured
    }

    @Test
    fun boundTokenCannotStartTurnAfterSuccessfulBackgroundDrain() = Phase3Host().run {
        val bridge = install(PluginGrant(true, setOf(PluginCapability.TURN_EXECUTION)))
        val session = bridge.scopedRuntime!!.openSession(root)
        val request = PluginTurnBindingRequest(ConnectionCeiling(), targetSessionId = root)
        val token = bridge.captureTurnBinding(request)
        assertTrue(server.prepareForBackground())
        val denied = runCatching { session.startTurn(TurnInput.text("background"), binding = token) }
        assertTrue(denied.isFailure)
        assertEquals(0, calls.get())
        server.resumeFromBackground()
        val handle = session.startTurn(TurnInput.text("hold-worker"), binding = bridge.captureTurnBinding(request))
        entered.await()
        assertTrue(server.prepareForBackground())
        assertEquals(TurnStatus.INTERRUPTED, handle.await().status)
        assertEquals(0, server.leaseAwareStore.activeLeaseCount())
    }

    @Test
    fun shutdownWaitsForPreparationAndRunsTeardownOnlyOnce() = Phase3Host().run {
        val inHook = AtomicInteger()
        val maximum = AtomicInteger()
        val invocations = AtomicInteger()
        val hook = object : HostBackgroundLifecycleHook {
            override suspend fun prepareForBackground() {
                maximum.accumulateAndGet(inHook.incrementAndGet(), ::maxOf)
                try {
                    if (invocations.incrementAndGet() == 1) {
                        entered.complete(Unit)
                        release.await()
                    }
                } finally { inHook.decrementAndGet() }
            }
        }
        install(PluginGrant(true, setOf(PluginCapability.SUPERVISOR))) { it.addBackgroundLifecycleHook(hook) }
        val prepare = scope.async { server.prepareForBackground() }
        entered.await()
        val stopping = scope.async(start = CoroutineStart.UNDISPATCHED) { server.shutdown() }
        val second = scope.async(start = CoroutineStart.UNDISPATCHED) { server.shutdown() }
        assertFalse(stopping.isCompleted)
        assertFalse(second.isCompleted)
        release.complete(Unit)
        prepare.await()
        stopping.await()
        second.await()
        assertEquals(1, maximum.get())
        assertEquals(2, invocations.get())
    }

    @Test
    fun scopedWritesRequireAnExplicitTransitionGrantAndChildrenCanOnlyEnqueue() = Phase3Host().run {
        val base = setOf(PluginCapability.EXTENSION_STORAGE, PluginCapability.SESSION_TREE)
        val storage = install(PluginGrant(true, base, setOf("audit"))).scopedRuntime!!
        val stream = ExtensionStream("audit")
        val ext = storage.scopedExtensions(setOf("audit"))
        val id = DeliveryId("test-work")
        val enqueue = WorkMutation.Enqueue(id, stream, "test", "{}")
        val enqueued = ext.commit(tree, ExtensionBatch(OperationId("enq"), work = listOf(enqueue)))
        assertTrue(enqueued is CommitResult.Committed)
        val change = ExtensionBatch(OperationId("cancel"), work = listOf(WorkMutation.Cancel(id)))
        assertTrue(runCatching { ext.commit(tree, change) }.exceptionOrNull()?.message.orEmpty().contains("WORK_TRANSITIONS"))
        assertTrue(server.uninstallPlugin("probe"))
        val transitions = install(PluginGrant(true, base + PluginCapability.WORK_TRANSITIONS, setOf("audit"))).scopedRuntime!!
        val create = CreateChildRequest(OperationId("child"), root, contribution = ChildContribution { change })
        assertTrue(runCatching { transitions.sessionTree.createChild(create) }.isFailure)
        assertTrue(transitions.scopedExtensions(setOf("audit")).commit(tree, change) is CommitResult.Committed)
    }

    @Test
    fun transientDurableParentReadFailureCannotProduceAnExecutableBinding() = Phase3Host().run {
        val record = oneShot("parent-read", autoLaunch = false)
        val once = AtomicBoolean(true)
        store.onSummary = { id -> if (id == root && once.compareAndSet(true, false)) error("durable parent unavailable") }
        val req = ChildBindingRequest(tree, record, "a1", "parent-read", AgentPresets.forPreset(record.preset))
        val attempt = runCatching { plugin.authBridge.buildChildBinding(req) }
        assertTrue(attempt.exceptionOrNull()?.message.orEmpty().contains("durable parent unavailable"))
        assertFalse(once.get())
        assertEquals(0, calls.get())
    }

    @Test
    fun omittedRecipientBroadcastsAndExplicitInvalidRecipientsNeverWrite() = Phase3Host().run {
        for (raw in listOf("\"  \"", "\"@\"", "\"\"", "null", "[]", "false", "\"unknown\"")) {
            val result = plugin.swarmToolProvider.callTool("post_message", """{"text":"hidden","directed_to":$raw}""", toolContext)
            assertFalse("Accepted $raw", result.success)
        }
        assertTrue(plugin.boardService.snapshot(tree).messages.isEmpty())
        assertTrue(plugin.swarmToolProvider.callTool("post_message", """{"text":"broadcast"}""", toolContext).success)
        assertNull(plugin.boardService.snapshot(tree).messages.single().directedTo)
    }

    @Test
    fun mailboxFirstWriteMigratesLegacySequenceBeforeCommitting() = Phase3Host().run {
        val legacy = BoardService(store, BoardService.contributionSubmitter { _, contribution ->
            server.contributeExtension(root, contribution)
        })
        val first = legacy.postMessage(tree, "coordinator", "legacy") as BoardMutationResult.Applied
        assertEquals(1L, first.assignedSeq)
        val mail = plugin.boardService.postMail(tree, "mail", "sender", topic = "topic", body = "new") as BoardMutationResult.Applied
        assertEquals(3L, mail.assignedSeq)
        val snap = plugin.boardService.fullReplaySnapshot(tree)
        assertEquals(1L, snap.messages.single().seq)
        assertEquals("legacy", snap.messages.single().body)
        assertEquals("new", snap.mail.single().body)
    }

    @Test
    fun taskOnlyBoardEmitsFirstCommitToSubscriber() = Phase3Host().run {
        client.subscribe(sid)
        val notice = scope.async(start = CoroutineStart.UNDISPATCHED) {
            client.notificationsOf(ServerNotifications.BOARD_UPDATED).first { it.task != null }
        }
        val task = plugin.swarmToolProvider.callTool("board_task_create", """{"title":"first","task_id":"t1"}""", toolContext)
        assertTrue(task.success)
        assertEquals("t1", notice.await().task?.taskId)
        assertEquals(1L, notice.await().headSeq)
    }

    @Test
    fun lateRunningSnapshotCanNeverRegressAParkedRoster() {
        val first = CompletableDeferred<Unit>()
        val unblock = CompletableDeferred<Unit>()
        val cfg = MultiAgentPluginConfig(enableSwarmTools = true, onSwarmActivityStarted = {
            if (first.complete(Unit)) unblock.await()
        })
        Phase3Host(config = cfg).run {
            val observations = CopyOnWriteArrayList<SwarmRosterChangedNotification>()
            client.subscribe(sid)
            val collector = scope.launch(start = CoroutineStart.UNDISPATCHED) {
                client.notificationsOf(ServerNotifications.SWARM_ROSTER_CHANGED).collect { observations += it }
            }
            val adding = scope.async {
                plugin.swarmToolProvider.callTool("swarm_add", """{"name":"late","brief":"hold-worker"}""", toolContext)
            }
            try {
                first.await()
                entered.await()
                release.complete(Unit)
                while (observations.none { it.member.state == SwarmMemberStateDto.PARKED }) delay(5)
                unblock.complete(Unit)
                assertTrue(adding.await().success)
                client.swarmClose(SwarmCloseParams(sid))
                while (observations.lastOrNull()?.member?.state != SwarmMemberStateDto.CLOSED) delay(5)
                assertTrue(observations.zipWithNext().all { (a, b) ->
                    a.headSeq <= b.headSeq && a.member.generation <= b.member.generation
                })
            } finally { unblock.complete(Unit); collector.cancel() }
        }
    }

    @Test
    fun typedExecutionProjectionAccountsForSuccessFailureCancellationUsageAndLegacyOverlap() = Phase3Host().run {
        val success = oneShot("successful")
        val exec = plugin.executionService
        assertEquals(AssignmentResultStatus.SUCCEEDED, exec.awaitAssignment(tree, success.assignmentId)?.status)
        val failure = oneShot("fail-worker")
        assertEquals(AssignmentResultStatus.FAILED, exec.awaitAssignment(tree, failure.assignmentId)?.status)
        val cancel = oneShot("cancel-worker", autoLaunch = false)
        assertTrue(exec.cancelAssignment(tree, cancel.assignmentId))
        val summary = Json.parseToJsonElement(client.exportMetrics(sid).metricsJson).jsonObject.getValue("subagents").jsonObject
        val keys = listOf("count", "completed", "failed", "cancelled", "totalInput", "totalOutput")
        assertEquals(listOf(3, 1, 1, 1, 7, 3), keys.map { summary.getValue(it).jsonPrimitive.int })
        val duplicate = JournalEntry.LegacySubagent(
            seq = 1, recordedAtEpochMillis = 1, kind = "settled", childSessionId = SessionId(success.childSessionId),
            status = TurnStatus.COMPLETED, usage = Usage(100, 100),
        )
        val journal = object : ExecutionJournal by server.agentRuntime.executionJournal {
            override suspend fun read(sessionId: SessionId, afterSeq: Long, limit: Int) = JournalPage(listOf(duplicate), 1, false)
        }
        val ext = server.agentRuntime.scopedExtensions(setOf(ExecutionNamespaces.EXECUTION))
        val metrics = TrajectoryProjector().projectJournal(journal, tree, root, extensions = ext).subagents
        assertEquals(3, metrics.count)
        assertEquals(1, metrics.completed)
        assertEquals(7, metrics.totalInputTokens)
    }

    @Test
    fun failedWireDoesNotAcknowledgeCurrentOrQueuedExtensionNotices() = Phase3Host().run {
        val conn = ServerConnectionSession("failed", {
            entered.complete(Unit)
            release.await()
            error("wire closed")
        }, { _, _ -> null }, scope, durableCapacity = 1)
        try {
            val deliveries = (1L..3L).map { seq ->
                scope.async(start = CoroutineStart.UNDISPATCHED) {
                    conn.deliverConfirmed(JsonRpcNotification("board/updated", JsonPrimitive(seq)))
                }
            }
            entered.await()
            assertTrue(deliveries.none { it.isCompleted })
            release.complete(Unit)
            assertTrue(deliveries.awaitAll().none { it })
            assertEquals(0L, conn.metrics().sentDurable)
        } finally { conn.close() }
    }

    @Test
    fun failedSubscriberReconnectsWithoutDuplicatingConfirmedDeliveryToHealthyPeer() = Phase3Host().run {
        val bridge = install(PluginGrant(true, setOf(PluginCapability.NOTIFICATIONS)))
        val method = ServerNotifications.BOARD_UPDATED
        val (local, remote) = InProcessChannels.pair()
        val broken = object : MessageChannel by remote {
            override suspend fun send(message: JsonRpcMessage) {
                if (message is JsonRpcNotification && message.method == method.name) error("wire closed")
                remote.send(message)
            }
        }
        server.attach(broken, "reused")
        val failed = AppClient(local, scope)
        val received = CopyOnWriteArrayList<Long>()
        client.subscribe(sid)
        scope.launch(start = CoroutineStart.UNDISPATCHED) {
            client.notificationsOf(method).collect { received += it.headSeq }
        }
        suspend fun send(seq: Long) = bridge.deliverNotification(setOf(root), method, BoardUpdatedNotification(sid, sid, seq), "board")
        try {
            failed.initialize(InitializeParams("tui"))
            failed.subscribe(sid)
            assertFalse(send(1L))
            while (server.connectionMetrics("reused") != null) delay(5L)
        } finally { failed.close() }
        val (nextLocal, nextRemote) = InProcessChannels.pair()
        server.attach(nextRemote, "reused")
        val next = AppClient(nextLocal, scope)
        val retried = CopyOnWriteArrayList<Long>()
        try {
            next.initialize(InitializeParams("tui"))
            next.subscribe(sid)
            scope.launch(start = CoroutineStart.UNDISPATCHED) {
                next.notificationsOf(method).collect { retried += it.headSeq }
            }
            assertTrue(send(1L))
            assertTrue(send(2L))
            while (received.lastOrNull() != 2L || retried.lastOrNull() != 2L) delay(5L)
            assertEquals(listOf(1L, 2L), received.toList())
            assertEquals(received.toList(), retried.toList())
        } finally { next.close() }
    }

    @Test
    fun journalOverflowKeepsExtensionNoticesInOrderForOneSubscriber() = verifyDelivery(false)

    @Test
    fun journalOverflowKeepsExtensionNoticesInOrderForBothSubscribers() = verifyDelivery(true)

    private fun verifyDelivery(includeFast: Boolean) = Phase3Host(durableCapacity = 1).run {
        val (local, remote) = InProcessChannels.pair(capacity = 64)
        val blocked = object : MessageChannel by remote {
            override suspend fun send(message: JsonRpcMessage) {
                if (message is JsonRpcNotification && message.method == ServerNotifications.BOARD_UPDATED.name) {
                    entered.complete(Unit)
                    release.await()
                }
                remote.send(message)
            }
        }
        server.attach(blocked, "slow")
        val slow = AppClient(local, scope)
        val slowSeqs = CopyOnWriteArrayList<Long>()
        val fastSeqs = CopyOnWriteArrayList<Long>()
        try {
            slow.initialize(InitializeParams("tui"))
            slow.subscribe(sid)
            if (includeFast) client.subscribe(sid)
            scope.launch(start = CoroutineStart.UNDISPATCHED) {
                slow.notificationsOf(ServerNotifications.BOARD_UPDATED).collect { slowSeqs += it.headSeq }
            }
            scope.launch(start = CoroutineStart.UNDISPATCHED) {
                client.notificationsOf(ServerNotifications.BOARD_UPDATED).collect { fastSeqs += it.headSeq }
            }
            val first = scope.async { client.swarmPost(SwarmPostParams(sid, "one")) }
            entered.await()
            if (includeFast) while (fastSeqs.isEmpty()) delay(5)
            assertFalse(first.isCompleted)
            client.startTurn(TurnStartParams(sid, "fill journal queue"))
            while (server.connectionMetrics("slow")!!.durableOverflows == 0L) delay(5)
            release.complete(Unit)
            first.await()
            client.swarmPost(SwarmPostParams(sid, "two"))
            slow.subscribe(sid)
            client.swarmPost(SwarmPostParams(sid, "three"))
            while (slowSeqs.size < 3 || (includeFast && fastSeqs.size < 3)) delay(5)
            assertEquals(listOf(1L, 2L, 3L), slowSeqs.toList())
            if (includeFast) assertEquals(slowSeqs.toList(), fastSeqs.toList())
        } finally { release.complete(Unit); slow.close() }
    }
}
