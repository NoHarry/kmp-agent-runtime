# KMP Agent Runtime: agent map

Embeddable Kotlin Multiplatform agent runtime (`jvm`, `android`, `iosArm64`, `iosSimulatorArm64`; Kotlin `2.4.21`, JDK 17, Android `minSdk = 26`, pure-Kotlin `.flog` session storage engine, zero SQLite and zero custom cinterops).

## Layout

- **Core KMP (4 published modules = 3 KMP libraries + 1 BOM = 16 Maven coordinates)**: `agent-runtime` (pure-KMP Ring-1 runtime: canonical coroutine-native `AgentRuntime`/`AgentSession`/`TurnHandle` contracts & SPIs, pure-Kotlin `SessionStore` + `.flog` binary frame engine `FlogSessionStore` + thin OS durability adapters, and `DefaultAgentRuntime`/`RuntimeConfig` microkernel, zero SQLite/AndroidX/cinterop; absorbed retired `agent-api`, `agent-store`, `agent-store-file`, `agent-runtime-android`), `agent-kit` (Ring-2 composable pure-KMP capabilities + model adapters + AppServer: 9 model wire protocols + 40+ `pi-ai`-aligned providers + embedded `services.json`, MCP `2026-07-28`/OAuth/Tasks, VFS/SAF, transports, `kit/{skills,web,workspace}`, coding, board/mailbox/swarm, Markdown memory, tiered compaction, `TrajectoryProjector` + `MetricsExportV1`, canonical ACP [acp.md](docs/design/acp.md), A2A with `compileOnly` official SDK, Android screen use, QuickJS exec with `compileOnly` Zipline, and experimental `AppServer` + `AppServerPlugin` kernel + `{Jvm,Android,Ios}AppServerHost`; [host guide](agent-kit/README.md); absorbed retired `agent-models`, `agent-app-models`, `agent-app-server`, `agent-acp`, `agent-a2a`, `agent-android-use`, `agent-exec-js`), `agent-app-protocol` (standalone experimental JSON-RPC protocol v3 & `AppClient`, zero runtime/OkHttp dependency for thin UI/TUI/remote clients), `agent-bom` (`1.0.0-SNAPSHOT`: 16 Maven coordinates = 15 KMP + 1 BOM on both Linux and macOS — Linux natively compiles and publishes all 6 `iosArm64`/`iosSimulatorArm64` KLIBs, while iOS simulator test execution `iosSimulatorArm64Test` requires macOS). **Cross-repo ownership**: Bothy's first-party plugins (including its device tools) live as source modules in the Bothy app repo, never here.
- **Samples (not published)**: `samples/` — `quickstart-jvm`, `acp-jvm`, `bench-jvm`, `minimal`, `extensions`, `quickstart-android`, `agent-app-sample`, `agent-app-sample-notes`, `agent-app-sample-timer`, `agent-app-sample-habits`.
- **Tooling & specs**: `buildSrc/` (Gradle gates, self-tested on build), `tools/` ([tools/README.md](tools/README.md)), `docs/design/` — active: [acp.md](docs/design/acp.md), [app-server-split.md](docs/design/app-server-split.md), [plugin-packages.md](docs/design/plugin-packages.md), [flog-storage-engine.md](docs/design/flog-storage-engine.md), [kernel-v2.md](docs/design/kernel-v2.md), [behavioral-contracts.md](docs/design/behavioral-contracts.md), [cutover-checklist.md](docs/design/cutover-checklist.md); historical 0.5.0/0.6.0 archive: `public-api-redesign*.md`, `log-as-source*.md`.

## Irreducible Rules & Pitfalls

- **External vendor truth (`services.json`)**: Every model fact or price in `agent-kit`'s `services.json` must come from the official vendor page cited beside it; if no official page states a value, omit it so the server default applies.
- **Default visibility & hygiene**: New AppServer declarations under `cc.noharry.agent.appserver.*` in `agent-kit` default to `internal` (public API is tiered in `agent-kit/api/agent-app-server-levels.txt`); keep `agent-runtime` free of AndroidX/SQLite/cinterop and keep `agent-app-protocol` free of runtime/kit dependencies; never commit `local.properties`, keys, secrets, or build output.
- **Compatibility intent**: Breaking public API changes need a `CHANGELOG.md` note alongside `./gradlew apiDump`. `.flog` binary wire format changes must preserve CRC32C frame integrity and forward/backward compatibility per [flog-storage-engine.md](docs/design/flog-storage-engine.md). Host-visible messages default to English and remain replaceable.
- **Robolectric protocol tests**: Full-server Robolectric tests (`TimerAgentTest`, `HabitsAgentTest`, `HostApprovalsTest`) run on the main thread and must pump the paused main looper with `idleFor` while waiting. Use a fresh `Application` per test with `AppServerTesting.reset()` before and after (stop runs, close owned clients, cancel scopes first); keep shared-server scenarios in one test method so Robolectric resource resets do not leave obsolete resources.

## Commands

```bash
./gradlew ciCheck                     # source rules, layering, doc parity, KMP/ABI/iOS KLIB gates, unit tests, samples
./gradlew apiDump                     # regenerate ABI dumps and agent-app-server-levels.txt (needs python3)
./gradlew publishToMavenLocal         # publish 1.0.0-SNAPSHOT locally (all 16 coordinates on Linux & macOS; iOS simulator tests require macOS)
ANDROID_SERIAL=<serial> ./gradlew :agent-runtime:connectedAndroidDeviceTest
```

Mechanically enforced by `ciCheck` (see [CONTRIBUTING.md](CONTRIBUTING.md)): file/function limits (zero `legacy-long-functions.txt` exemptions), `SessionStore` conversation-log boundaries, non-sample stdout, Android ICU regex bare `}`, explicit `providerConcurrency`, `cc.noharry.agent.*` package prefix, `@InternalAppServerApi` test-only boundary, module dependency layering, `ANDROID_SERIAL` guard, root `LC_NUMERIC=C`, doc/`.gitleaks.toml` parity, KMP ABI/API levels, and native iOS KLIB compilation across all 3 libraries.
