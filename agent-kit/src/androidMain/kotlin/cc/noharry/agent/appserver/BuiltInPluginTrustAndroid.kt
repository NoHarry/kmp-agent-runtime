package cc.noharry.agent.appserver

import cc.noharry.agent.appserver.models.CoreModelsPlugin
import cc.noharry.agent.appserver.models.ModelsPlugin
import cc.noharry.agent.appserver.multiagent.MultiAgentPlugin
import cc.noharry.agent.appserver.plugin.AppServerPlugin
import cc.noharry.agent.appserver.plugin.PluginGrant
import cc.noharry.agent.appserver.protocol.ExperimentalAppServerApi

@OptIn(ExperimentalAppServerApi::class)
internal actual fun resolveBuiltInPluginGrant(plugin: AppServerPlugin): PluginGrant? = when {
    plugin.javaClass === CoreModelsPlugin::class.java -> PluginGrant(trustedFirstParty = true)
    plugin.javaClass === ModelsPlugin::class.java -> PluginGrant(trustedFirstParty = true)
    plugin.javaClass === MultiAgentPlugin::class.java -> PluginGrant(
        trustedFirstParty = true,
        grantedCapabilities = MultiAgentPlugin.REQUIRED_CAPABILITIES,
        allowedExtensionNamespaces = MultiAgentPlugin.EXTENSION_NAMESPACES,
    )
    else -> null
}
