# Contributing

Thanks for helping. Issues and pull requests are welcome.

## Build and check

You need JDK 17, the Android SDK (point `sdk.dir` at it in `local.properties`, which is never committed) and Python 3
as `python3` on the `PATH`: `apiCheck` and `apiDump` run `tools/app-server-api/api_dump.py`, and fail with a message
saying so when `python3` is missing. Some of the app server's tests also use `python3` and `openssl` where they are
installed (below).

```bash
./gradlew ciCheck
```

runs what CI runs:

- **Source rules** (`checkSourceRules`): a file has at most 1000 lines, a function at most 50, non-sample main
  sources never print to stdout, regex literals escape bare `}` for Android ICU, first-party providers declare
  `providerConcurrency` explicitly, module sources stay under `cc.noharry.agent.*`, and `@InternalAppServerApi` stays
  out of main sources outside `agent-kit`'s `cc.noharry.agent.appserver.*` packages. Split a long function rather than raising a limit.
  `ConversationFileRules` also rejects parallel conversation file/database access in the runtime and app server;
  drivers, checked imports and workspace/cache code have reviewed per-file exceptions. Conversation data goes through
  the log API.
- **API compatibility** (`apiCheck`): the public API of every published module but the BOM is recorded in its
  `api/*.api` (the Android modules' from their release classes, Kotlin and Java).
  The AppServer surface in `agent-kit` is also listed by who may use each declaration (a host, a plugin module, another module's tests)
  in `agent-kit/api/agent-app-server-levels.txt`, which `tools/app-server-api/api_dump.py` writes and checks (Python 3). When you
  change it on purpose, run `./gradlew apiDump`, commit the new dump, and note any breaking change in `CHANGELOG.md`.
- **The session log's record catalogue** (`logCatalogCheck`): the record codecs of `agent-runtime`, and the schema of
  the session log's database, match `agent-runtime/log/log-catalog.txt`. Within a log format a record type only gains optional fields and new types are
  added; after an intended change run `./gradlew logCatalogDump` and commit the file (`AGENTS.md` has the rule).
- **The app server's layering and module boundaries** (`checkAppServerLayering`): its core names no external/retired
  plugin packages and no model service or its models (`checkCoreServiceNames`). The same gate verifies `:agent-runtime`
  depends on no kit/protocol module and carries zero SQLite/AndroidX/cinterop dependencies
  (`checkRuntimeExternalHygiene`), `:agent-app-protocol` depends on neither `:agent-runtime` nor `:agent-kit`
  (`checkProtocolDependencies`), and `:agent-kit` keeps Zipline/QuickJS and the official A2A SDK `compileOnly`
  with zero runtime leak (`checkKitNoQuickJsLeak`).
- **Doc and `.gitleaks.toml` parity** (`checkDocParity`): verifies active docs' relative Markdown links resolve, no
  deleted/retired module paths drift back in, `settings.gradle.kts` stays in sync, and `.gitleaks.toml` path allowlists
  match existing files.
- **Android API level**: Android `minSdk` is 26. Android/KMP Android libraries run lint (`lintAndroidMain`),
  whose errors (such as `NewApi`) fail.
- **Unit tests** of every module, the samples' included, and the samples' builds. `:agent-kit`'s JVM tests run again
  without the optional official A2A SDK (`testWithoutOfficialSdk`). Some of the app server's tests run
  `tools/agent-plugin/agentplugin.py` where `python3` and `openssl` are installed.

CI also publishes every artifact to the local Maven repository, then builds, tests and runs `samples/extensions`
against the published `agent-runtime` and the BOM, and builds the apps on the app server against the published
`agent-kit` and `agent-app-protocol`, including the two apps' offline tests
(`./gradlew publishToMavenLocal`, then the
same tasks with `-PsamplesFromMavenLocal`), so published dependency metadata that leaves out what a host needs fails
there.

Device tests (`ANDROID_SERIAL=<serial> ./gradlew :agent-runtime:connectedAndroidDeviceTest`,
`ANDROID_SERIAL=<serial> ./gradlew :agent-kit:connectedAndroidDeviceTest`) require an explicit `ANDROID_SERIAL`
(enforced by a Gradle guard; pass `-PallowImplicitDevice=true` only when intentional). `./gradlew :agent-kit:realServiceTest` runs the model services themselves, each whose
key is in the environment (`AGENT_E2E_<SERVICE>_KEY`; see the host guide's "Model services"); it is never part of
`ciCheck`.

## Rules of the codebase

- All 3 library modules (`agent-runtime`, `agent-kit`, and `agent-app-protocol`) are KMP modules (`jvm`, `android`,
  `iosArm64`, `iosSimulatorArm64`), paired with `agent-bom` (4 published modules / 16 Maven Central coordinates total;
  absorbed retired `agent-api`, `agent-store`, `agent-store-file`, `agent-runtime-android`, `agent-models`,
  `agent-app-models`, `agent-app-server`, `agent-acp`, `agent-a2a`, `agent-android-use`, and `agent-exec-js`).
- `:agent-runtime` carries zero `:agent-kit` / `:agent-app-protocol` edges and zero SQLite/AndroidX/cinterop
  dependencies. `:agent-app-protocol` carries zero `:agent-runtime` / `:agent-kit` edges so thin clients never pull
  the runtime or HTTP stack. `:agent-kit` keeps both `app.cash.zipline:zipline` (QuickJS) and the official A2A Java SDK
  `compileOnly`.
- Every first-party `ToolProvider`, `McpClientProvider`, `ModelClient`, and `ExecEngine` declares its
  `providerConcurrency` explicitly, even where the default would do; `checkSourceRules` enforces it.
- Messages a host may show its users have English defaults and a way to replace them (see `McpClientMessages`).
- The conversation API and main SPI are stable from 0.5.0. Advanced API may carry `@ExperimentalAgentRuntimeApi`; keep the quick-start path free of it.

## Tools

`tools/` holds Python helpers for working on the runtime: legacy Format 3/4 diagnostic log reports (`session_latency.py`,
`session_cache.py`), the probe analyzer (`bench_analyze`), A2A interop runners (`tools/a2a`), the app server's plugin
package maker (`tools/agent-plugin`), and its API listing by level (`tools/app-server-api`). Only the listing is needed
to build: `apiCheck` and `apiDump` run it with `python3`. Their tests: `cd tools && python -m unittest discover -s tests`.
For `.flog` durability and recovery verification on a real Android device or emulator before a release, run
`ANDROID_SERIAL=<serial> ./gradlew :agent-runtime:connectedAndroidDeviceTest` (`tools/power-loss/` is archived from the
historical retired pre-1.0 SQLite `agent-runtime-android` storage engine).

## Releasing

Push a tag `vX.Y.Z`: the release workflow checks the build and uploads `X.Y.Z` to the Maven Central Portal, where it
waits for a manual Publish. Then date `CHANGELOG.md`'s entry, set `RELEASED_VERSION` in `gradle.properties` to the release (the version the
READMEs and the host guide name) and move `VERSION_NAME` on to the next snapshot. The README's Maven Central badge follows the release by itself. Tags `v*` cannot be moved or deleted (a
ruleset): to tag a failed release again, disable that ruleset first.
