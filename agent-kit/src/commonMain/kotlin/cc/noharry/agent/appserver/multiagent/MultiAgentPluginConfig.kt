@file:OptIn(cc.noharry.agent.spi.ExperimentalAgentRuntimeApi::class)

package cc.noharry.agent.appserver.multiagent

import cc.noharry.agent.appserver.protocol.ExperimentalAppServerApi
import cc.noharry.agent.kit.subagent.AgentHostProfileCeiling
import cc.noharry.agent.kit.subagent.AgentPreset
import cc.noharry.agent.kit.subagent.AgentProfilePolicy
import cc.noharry.agent.kit.swarm.SwarmWorkspaceProvisioner
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.store.TreeId

/** Configuration for the first-party pluggable [MultiAgentPlugin] (one-shot subagents + persistent swarm). */
@ExperimentalAppServerApi
data class MultiAgentPluginConfig(
    val enableSubagentTools: Boolean = true,
    val enableSwarmTools: Boolean = false,
    val maxActiveMembers: Int = 6,
    val maxDepth: Int = 1,
    val maxConcurrentChildren: Int = 6,
    val stallTimeoutMillis: Long = 120_000L,
    val defaultLifetimeMillis: Long? = null,
    val defaultPerWakeDeadlineMillis: Long? = null,
    val defaultMaxWakes: Int = SwarmAuthorization.DEFAULT_MAX_WAKES,
    val hostProfileCeiling: AgentHostProfileCeiling? = null,
    val workspaceProvisioner: SwarmWorkspaceProvisioner? = null,
    val subagentPolicyInterceptor: (suspend (SessionId, AgentPreset, AgentProfilePolicy) -> AgentProfilePolicy)? = null,
    val swarmProfileLoader: (suspend (name: String?, preset: AgentPreset) -> Pair<String?, String?>)? = null,
    val onSubagentChildCreated: (suspend (parentSessionId: SessionId, childSessionId: SessionId, policy: AgentProfilePolicy) -> Unit)? = null,
    val onSwarmActivityStarted: (suspend (TreeId) -> Unit)? = null,
) {
    init {
        require(maxActiveMembers >= 1) { "maxActiveMembers must be >= 1." }
        require(maxDepth in 0..SwarmAuthorization.HARD_MAX_DEPTH) { "maxDepth must be in 0..${SwarmAuthorization.HARD_MAX_DEPTH}." }
        require(maxConcurrentChildren >= 1) { "maxConcurrentChildren must be >= 1." }
        require(stallTimeoutMillis >= 1L) { "stallTimeoutMillis must be >= 1." }
        require(defaultLifetimeMillis == null || defaultLifetimeMillis >= 1L) { "defaultLifetimeMillis must be >= 1." }
        require(defaultPerWakeDeadlineMillis == null || defaultPerWakeDeadlineMillis > 0L) { "defaultPerWakeDeadlineMillis must be positive." }
        require(defaultMaxWakes >= 1) { "defaultMaxWakes must be >= 1." }
    }
}
