package cc.noharry.agent.appserver

import cc.noharry.agent.appserver.plugin.AppServerPlugin
import cc.noharry.agent.appserver.plugin.PluginGrant
import cc.noharry.agent.appserver.protocol.ExperimentalAppServerApi

/**
 * Platform-exact registry of first-party plugins compiled into `:agent-kit`.
 * Verified strictly by exact runtime class identity (never by an implementable interface or mutable metadata),
 * so external Kotlin or Java classes cannot spoof first-party trust on JVM, Android, or iOS.
 */
@OptIn(ExperimentalAppServerApi::class)
internal expect fun resolveBuiltInPluginGrant(plugin: AppServerPlugin): PluginGrant?
