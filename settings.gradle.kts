// guide:start repositories
pluginManagement {
    repositories {
        google()
        mavenCentral()
        gradlePluginPortal()
    }
}

dependencyResolutionManagement {
    repositoriesMode.set(RepositoriesMode.FAIL_ON_PROJECT_REPOS)
    repositories {
        google()
        mavenCentral()
    }
}
// guide:end repositories

// -PsamplesFromMavenLocal: the samples build against what publishToMavenLocal wrote, as an app would; cc.noharry comes
// from there only.
if (providers.gradleProperty("samplesFromMavenLocal").orNull.let { it != null && it != "false" }) {
    dependencyResolutionManagement.repositories.exclusiveContent {
        forRepository { dependencyResolutionManagement.repositories.mavenLocal() }
        filter { includeGroup("cc.noharry") }
    }
}

rootProject.name = "kmp-agent-runtime"

// Locked 4 published modules (3 KMP libraries + 1 BOM = 16 Maven Central coordinates):
// 1. Ring-1 pure-KMP runtime: contracts/SPIs, SessionStore + .flog engine, and microkernel (JVM, Android, iOS).
include(":agent-runtime")
// 2. Ring-2 KMP capability kit: model adapters/catalog, MCP, VFS, skills, coding, swarm, memory, compaction, ACP, A2A, Android use, QuickJS, and AppServer host/plugin kernel.
include(":agent-kit")
// 3. Standalone App Server JSON-RPC v3 protocol & AppClient (zero runtime/OkHttp dependency, KMP).
include(":agent-app-protocol")
// 4. One BOM version for all 3 libraries.
include(":agent-bom")

// Samples (not published).
include(":samples:quickstart-jvm")
include(":samples:acp-jvm")
include(":samples:bench-jvm")
include(":samples:minimal")
include(":samples:extensions")
include(":samples:quickstart-android")
// Apps on the app server.
include(":samples:agent-app-sample")
include(":samples:agent-app-sample-notes")
include(":samples:agent-app-sample-timer")
include(":samples:agent-app-sample-habits")
