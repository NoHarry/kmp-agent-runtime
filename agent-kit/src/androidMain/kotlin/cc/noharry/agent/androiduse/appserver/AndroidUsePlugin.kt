package cc.noharry.agent.androiduse.appserver

import android.content.Context
import cc.noharry.agent.TurnStatus
import cc.noharry.agent.androiduse.AndroidUseAccessibility
import cc.noharry.agent.androiduse.AndroidUseLease
import cc.noharry.agent.androiduse.AndroidUseOptions
import cc.noharry.agent.androiduse.AndroidUseToolProvider
import cc.noharry.agent.appserver.plugin.AppServerPlugin
import cc.noharry.agent.appserver.plugin.HostTurnLifecycleHook
import cc.noharry.agent.appserver.plugin.PluginRegistrar
import cc.noharry.agent.appserver.plugin.PluginRuntimeBridge
import cc.noharry.agent.appserver.protocol.AndroidUseState
import cc.noharry.agent.appserver.protocol.CapabilityRequests
import cc.noharry.agent.appserver.protocol.Empty
import cc.noharry.agent.appserver.protocol.ExperimentalAppServerApi
import cc.noharry.agent.appserver.protocol.FlagParams
import cc.noharry.agent.appserver.protocol.ServerFeatures
import cc.noharry.agent.appserver.protocol.jsonrpc.ProtocolJson
import cc.noharry.agent.appserver.rpc.ExtensionRoute
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.session.TurnId
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.spi.ProviderConcurrencyDeclaration
import cc.noharry.agent.spi.ToolCallContext
import cc.noharry.agent.spi.ToolCallResult
import cc.noharry.agent.spi.ToolDescriptor
import cc.noharry.agent.spi.ToolInitializeContext
import cc.noharry.agent.spi.ToolInitializeResult
import cc.noharry.agent.spi.ToolPrefetchProvider
import cc.noharry.agent.spi.ToolPrefetchRequest
import cc.noharry.agent.spi.ToolPrefetchTrace
import cc.noharry.agent.spi.mcp.McpClientProvider
import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull

/**
 * Canonical Android screen-use plugin bridging `:agent-kit` [AndroidUseToolProvider] and
 * `CapabilityRequests.SET_ANDROID_USE` onto [cc.noharry.agent.appserver.core.AppServer].
 */
@ExperimentalAppServerApi
object AndroidUsePlugin : AppServerPlugin {
    override val pluginId: String = "android-use"
    override val trustedPublisher: String = AppServerPlugin.FIRST_PARTY_PUBLISHER
    override val isSigned: Boolean = true
    const val TOOL_SERVER_ID: String = "android_use"

    @Volatile
    private var boundContext: Context? = null

    @Volatile
    internal var running: Boolean = false
        private set

    fun bindContext(context: Context) {
        boundContext = context.applicationContext ?: context
    }

    override suspend fun register(registrar: PluginRegistrar, runtimeBridge: PluginRuntimeBridge) {
        running = true
        registrar.addFeatureFlag(ServerFeatures.ANDROID_USE)
        boundContext?.let { ctx ->
            val delegate = AndroidUseToolProvider(ctx, options = AndroidUseOptions(screenshots = true, smartScreenshots = true))
            registrar.addToolProvider(DynamicAndroidUseToolProvider(ctx, delegate))
            registrar.addTurnLifecycleHook(AndroidUseLeaseReleaseHook)
            registrar.addExtensionRoute(
                ExtensionRoute(CapabilityRequests.SET_ANDROID_USE.name, ownerId = pluginId) { raw, _ ->
                    val params = ProtocolJson.decodeFromJsonElement(FlagParams.serializer(), raw!!)
                    saveAndroidUseEnabled(ctx, params.on)
                    ProtocolJson.encodeToJsonElement(Empty.serializer(), Empty)
                },
            )
            applyAndroidUseSwitch(ctx)
        }
    }

    override suspend fun onShutdown() {
        running = false
    }
}

@ExperimentalAppServerApi
fun loadAndroidUseEnabled(context: Context): Boolean =
    (context.applicationContext ?: context).getSharedPreferences(PREFS, Context.MODE_PRIVATE).getBoolean(KEY_ENABLED, true)

@ExperimentalAppServerApi
fun saveAndroidUseEnabled(context: Context, enabled: Boolean) {
    val app = context.applicationContext ?: context
    app.getSharedPreferences(PREFS, Context.MODE_PRIVATE).edit().putBoolean(KEY_ENABLED, enabled).apply()
    applyAndroidUseSwitch(app, enabled)
}

internal fun applyAndroidUseSwitch(context: Context, enabled: Boolean = loadAndroidUseEnabled(context)): Boolean = when {
    !AndroidUsePlugin.running -> false
    enabled -> AndroidUseAccessibility.enable(context)
    else -> AndroidUseAccessibility.disable(context)
}

internal fun androidUseReady(context: Context): Boolean =
    AndroidUsePlugin.running && loadAndroidUseEnabled(context) && AndroidUseAccessibility.isConnected()

internal fun androidUseState(context: Context): AndroidUseState = when {
    !AndroidUsePlugin.running || !loadAndroidUseEnabled(context) -> AndroidUseState.OFF
    AndroidUseAccessibility.isConnected() -> AndroidUseState.CONNECTED
    AndroidUseAccessibility.isEnabled(context) -> AndroidUseState.WAITING
    else -> AndroidUseState.FAILED
}

@ExperimentalAppServerApi
suspend fun repairAndroidUse(context: Context, gapMillis: Long = 1_000L, waitMillis: Long = 5_000L): Boolean = repairLock.withLock {
    if (AndroidUseAccessibility.isConnected()) return@withLock true
    if (AndroidUseAccessibility.isEnabled(context) && !AndroidUseAccessibility.disable(context)) return@withLock false
    delay(gapMillis)
    if (!AndroidUseAccessibility.enable(context)) return@withLock false
    withTimeoutOrNull(waitMillis) {
        while (!AndroidUseAccessibility.isConnected()) delay(200L)
        true
    } ?: false
}

private val repairLock = Mutex()
private const val PREFS = "app_server_android_use"
private const val KEY_ENABLED = "enabled"

/**
 * Registers unconditionally on startup and gates exposure dynamically on [androidUseReady] so late
 * [cc.noharry.agent.androiduse.AndroidUseAccessibilityService] binding or runtime toggles work without restart.
 */
@OptIn(ExperimentalAgentRuntimeApi::class, ExperimentalAppServerApi::class)
internal class DynamicAndroidUseToolProvider(
    private val context: Context,
    private val delegate: AndroidUseToolProvider,
) : McpClientProvider, ToolPrefetchProvider {
    override val serverId: String = delegate.serverId
    override val displayName: String = delegate.displayName
    override val providerConcurrency: ProviderConcurrencyDeclaration = delegate.providerConcurrency
    override val remotePrefetchEnabled: Boolean get() = delegate.remotePrefetchEnabled

    override suspend fun initialize(context: ToolInitializeContext): ToolInitializeResult =
        if (androidUseReady(this.context)) delegate.initialize(context) else ToolInitializeResult.failed(NOT_READY_MESSAGE)

    override suspend fun listTools(): List<ToolDescriptor> =
        if (androidUseReady(this.context)) delegate.listTools() else emptyList()

    override fun localToolNames(request: ToolPrefetchRequest): List<String> =
        if (androidUseReady(this.context)) delegate.localToolNames(request) else emptyList()

    override suspend fun prefetchTools(request: ToolPrefetchRequest, trace: ToolPrefetchTrace): List<String> =
        if (androidUseReady(this.context)) delegate.prefetchTools(request, trace) else emptyList()

    override suspend fun callTool(toolName: String, argumentsJson: String, context: ToolCallContext): ToolCallResult =
        if (androidUseReady(this.context)) {
            delegate.callTool(toolName, argumentsJson, context)
        } else {
            ToolCallResult(
                success = false,
                resultJson = """{"ok":false,"code":"SERVICE_NOT_CONNECTED","message":"$NOT_READY_MESSAGE"}""",
            )
        }
}

private const val NOT_READY_MESSAGE = "Android Use is disabled or its accessibility service is not connected."

@ExperimentalAppServerApi
private object AndroidUseLeaseReleaseHook : HostTurnLifecycleHook {
    override suspend fun afterTurn(sessionId: SessionId, turnId: TurnId, status: TurnStatus) {
        AndroidUseLease.process.releaseSession(sessionId.value)
    }

    override suspend fun beforeSessionDelete(sessionId: SessionId) {
        AndroidUseLease.process.releaseSession(sessionId.value)
    }
}
