# KMP Agent Runtime

[![CI](https://github.com/NoHarry/kmp-agent-runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/NoHarry/kmp-agent-runtime/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/cc.noharry/agent-runtime)](https://central.sonatype.com/namespace/cc.noharry)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)
[![Kotlin](https://img.shields.io/badge/kotlin-2.4-7F52FF?logo=kotlin&logoColor=white)](https://kotlinlang.org)
[![Platforms](https://img.shields.io/badge/KMP-JVM%20%7C%20Android%2026%2B%20%7C%20iOS-3DDC84)](https://kotlinlang.org/docs/multiplatform.html)

**English** | [中文](README.zh-CN.md)

**An embeddable Kotlin Multiplatform agent runtime (agent harness) for JVM, Android, and iOS.** It runs a full
coroutine-native agent loop inside your app's process: durable `.flog` sessions with zero SQLite and zero custom
cinterops, a sandboxed virtual workspace, first-party and remote MCP tools, skills, subagents and swarms, approval
policies, context compaction, and multi-provider streaming model adapters.

## What you get

- **Pure-KMP Ring-1 microkernel (`:agent-api`, `:agent-runtime`).** Coroutine-native `AgentRuntime` / `AgentSession` /
  `TurnHandle` contracts with streaming, thinking, bounded parallel read-only tool execution, prompt caching, automatic
  context-overflow compaction retry, hooks, budgets, and per-provider concurrency limits.
- **Zero-SQLite durable sessions (`:agent-store`).** Pure-Kotlin `.flog` binary frame engine (`FlogSessionStore`) with
  CRC32C frame integrity, CAS blob staging, per-tree locking, and crash-safe tail recovery — plus `MemorySessionStore`
  for ephemeral runs and tests.
- **Standalone model adapters (`:agent-models`).** 9 wire protocols (OpenAI Chat & Responses, Anthropic Messages,
  Google Generative AI & Vertex, Azure OpenAI, Codex Responses, Bedrock Converse Stream with pure-KMP SigV4) and 40+
  built-in vendor definitions with strict origin-scoped credential isolation.
- **Composable Ring-2 capabilities (`:agent-kit`).** MCP `2026-07-28` & Legacy `2025` (Streamable HTTP, OAuth 2.1,
  Elicitation, Tasks), VFS/SAF workspace & Myers unified diff, coding harness verification, subagents and shared-board
  Swarm coordination, Markdown memory, tiered compaction, ACP, A2A (`compileOnly` official SDK), Android Use, and
  QuickJS (`compileOnly` Zipline).
- **Decoupled App Server (`:agent-app-protocol`, `:agent-app-server`, experimental).** JSON-RPC v3 server/client
  (`AppServer`, `AppClient`, `{Jvm,Android,Ios}AppServerHost`), plugin kernel, multi-layer permission intersection,
  Plan Mode, parent-proxied approvals/questions, and dual-channel streaming.

## Modules (8 published coordinates, 36 Maven Central artifacts)

| Module | Role |
|---|---|
| `cc.noharry:agent-bom` | Version alignment BOM for all 7 KMP libraries |
| `cc.noharry:agent-api` | Stable coroutine-native `AgentRuntime` / `AgentSession` / `TurnHandle` contracts & SPIs |
| `cc.noharry:agent-store` | `SessionStore` SPI, `MemorySessionStore`, and pure-Kotlin `.flog` `FlogSessionStore` |
| `cc.noharry:agent-runtime` | Pure-`commonMain` Ring-1 runtime (`DefaultAgentRuntime`, `RuntimeConfig`) |
| `cc.noharry:agent-models` | Standalone KMP wire adapters & embedded vendor catalog |
| `cc.noharry:agent-kit` | Ring-2 capabilities (MCP, VFS, coding, subagents/swarm, compaction, ACP, A2A, Android Use) |
| `cc.noharry:agent-app-protocol` | Experimental JSON-RPC v3 protocol & `AppClient` |
| `cc.noharry:agent-app-server` | Experimental `AppServer`, `AppServerPlugin` kernel & platform hosts |

Each KMP library publishes root metadata plus `-jvm`, `-android`, `-iosarm64`, and `-iossimulatorarm64` artifacts
(35 KMP + 1 BOM = 36 coordinates, all built natively on Linux and macOS).

## Install

> **Release status:** The latest published Maven Central release is `0.6.1` (legacy 0.x API). The `1.0.0` pure-KMP
> architecture lives on `main` as `1.0.0-SNAPSHOT` — publish locally with `./gradlew publishToMavenLocal` or consume
> via `includeBuild("../kmp-agent-runtime")` until `1.0.0` ships to Maven Central. See [CHANGELOG.md](CHANGELOG.md).

```kotlin
dependencies {
    implementation(platform("cc.noharry:agent-bom:1.0.0-SNAPSHOT"))
    implementation("cc.noharry:agent-runtime") // JVM, Android (minSdk 26+), iOS
    implementation("cc.noharry:agent-models")  // OpenAI, Anthropic, Gemini, Bedrock, ...
    // implementation("cc.noharry:agent-kit")  // optional: MCP, VFS, Swarm, ACP, Android Use
}
```

Requirements: **Kotlin 2.4+**, **JDK 17**, **Android `minSdk = 26`** (no `coreLibraryDesugaring` needed).

## Quick start

```kotlin
import cc.noharry.agent.TurnInput
import cc.noharry.agent.model.OpenAiModelClient
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.TurnEvent
import cc.noharry.agent.store.file.engine.FlogSessionStore
import kotlinx.coroutines.runBlocking

fun main() = runBlocking {
    val store = FlogSessionStore("./agent-sessions") // or MemorySessionStore()
    val runtime = DefaultAgentRuntime(
        store = store,
        config = RuntimeConfig(
            modelClient = OpenAiModelClient(
                apiKeyProvider = { System.getenv("OPENAI_API_KEY") ?: error("Set OPENAI_API_KEY") },
                model = "gpt-4o-mini",
                stream = true,
            ),
        ),
    )
    try {
        val session = runtime.createSession()
        session.startTurn(TurnInput.text("Summarize this runtime in one sentence.")).events.collect { event ->
            if (event is TurnEvent.ItemDelta && event.itemId.value.endsWith(".msg")) {
                print(event.text)
            }
        }
    } finally {
        runtime.shutdown()
        store.close()
    }
}
```

See runnable samples in `samples/`: `minimal`, `quickstart-jvm`, `quickstart-android`, `extensions`, `acp-jvm`,
`bench-jvm`, and the `agent-app-sample*` host apps (documented in [agent-app-server/README.md](agent-app-server/README.md)).

## Building from source

Clone this repository next to your project and let Gradle resolve `cc.noharry:agent-*` from source:

```kotlin
// settings.gradle.kts of your project
includeBuild("../kmp-agent-runtime")
```

To run the full CI suite (source rules, layering, doc parity, ABI validation, JVM/Android/iOS KLIBs, unit tests, and
samples):

```bash
./gradlew ciCheck
cd tools && python3 -m unittest discover -s tests
```

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).

## Showcase

[Bothy](https://github.com/NoHarry/bothy) is a multi-platform open-source agent assistant (Desktop TUI/GUI, Android,
and iOS) built directly on KMP Agent Runtime 1.0.

## License

[MIT](LICENSE). Third-party code keeps its own licenses; see [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
