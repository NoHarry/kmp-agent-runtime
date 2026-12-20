# KMP Agent Runtime

[![CI](https://github.com/NoHarry/kmp-agent-runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/NoHarry/kmp-agent-runtime/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/cc.noharry/agent-runtime)](https://central.sonatype.com/namespace/cc.noharry)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)
[![Kotlin](https://img.shields.io/badge/kotlin-2.4-7F52FF?logo=kotlin&logoColor=white)](https://kotlinlang.org)
[![Platforms](https://img.shields.io/badge/KMP-JVM%20%7C%20Android%2026%2B%20%7C%20iOS-3DDC84)](https://kotlinlang.org/docs/multiplatform.html)

[English](README.md) | **中文**

**面向 JVM、Android 与 iOS 的可嵌入 Kotlin Multiplatform agent 运行时（agent harness）。** 它在你的应用进程内运行完整的协程原生 agent 循环：零 SQLite、零自定义 cinterop 的纯 Kotlin `.flog` 持久化会话、沙箱虚拟工作区、本地与远程 MCP 工具、skill、子 agent 与 Swarm 协作、审批策略、上下文压缩，以及多协议流式模型适配层。

## 核心能力

- **纯 KMP Ring-1 微内核（`:agent-api`、`:agent-runtime`）。** 协程原生 `AgentRuntime` / `AgentSession` / `TurnHandle` 契约，支持流式输出、思考过程、有界只读工具并行、Prompt 缓存、上下文超限自动压缩重试、生命周期 hook、预算控制与按 provider 并发限流。
- **零 SQLite 持久化引擎（`:agent-store`）。** 纯 Kotlin 二进制 `.flog` 帧引擎（`FlogSessionStore`），自带 CRC32C 校验、CAS 大对象存储、按会话树加锁与崩溃尾部恢复；同时提供内存实现 `MemorySessionStore`。
- **独立模型适配层（`:agent-models`）。** 支持 9 种模型协议（OpenAI Chat / Responses、Anthropic Messages、Google Generative AI / Vertex、Azure OpenAI、Codex Responses、纯 KMP AWS SigV4 Bedrock Converse Stream）及 40+ 内置厂商配置，严格按源隔离凭证。
- **可组合 Ring-2 能力套件（`:agent-kit`）。** MCP `2026-07-28` 与 Legacy `2025`（Streamable HTTP、OAuth 2.1、Elicitation、Tasks）、VFS/SAF 工作区与 Myers unified diff、编码验证账本、子 agent 与共享公告板 Swarm、Markdown 记忆、分层压缩、ACP、A2A（`compileOnly` 官方 SDK）、Android Use 以及 QuickJS（`compileOnly` Zipline）。
- **解耦应用服务层（`:agent-app-protocol`、`:agent-app-server`，实验性）。** JSON-RPC v3 服务端与客户端（`AppServer`、`AppClient`、`{Jvm,Android,Ios}AppServerHost`）、插件内核、多层权限交集、Plan Mode、子代理审批/提问父级代理与双通道流式推送。

## 发布模块（8 个模块，36 个 Maven Central 坐标）

| 模块 | 职责 |
|---|---|
| `cc.noharry:agent-bom` | 统一对齐全部 7 个 KMP 库的版本 |
| `cc.noharry:agent-api` | 稳定的协程原生 `AgentRuntime` / `AgentSession` / `TurnHandle` 契约与扩展 SPI |
| `cc.noharry:agent-store` | `SessionStore` SPI、`MemorySessionStore` 与纯 Kotlin `.flog` `FlogSessionStore` |
| `cc.noharry:agent-runtime` | 纯 `commonMain` Ring-1 运行时（`DefaultAgentRuntime`、`RuntimeConfig`） |
| `cc.noharry:agent-models` | 独立 KMP 模型协议适配层与内置厂商目录 |
| `cc.noharry:agent-kit` | Ring-2 能力（MCP、VFS、编码、子 agent / Swarm、压缩、ACP、A2A、Android Use） |
| `cc.noharry:agent-app-protocol` | 实验性 JSON-RPC v3 协议与 `AppClient` |
| `cc.noharry:agent-app-server` | 实验性 `AppServer`、`AppServerPlugin` 插件内核与多端宿主 |

每个 KMP 库均发布根坐标及 `-jvm`、`-android`、`-iosarm64`、`-iossimulatorarm64` 平台产物（35 KMP + 1 BOM = 36 坐标，Linux 与 macOS 均可原生编译发布）。

## 安装

> **版本说明：** Maven Central 上最新已发布版本为 `0.6.1`（旧 0.x API）。`1.0.0` 纯 KMP 架构目前在 `main` 分支上以 `1.0.0-SNAPSHOT` 迭代；在 `1.0.0` 正式发版前，可通过 `./gradlew publishToMavenLocal` 或 `includeBuild("../kmp-agent-runtime")` 引入。完整变更与迁移说明见 [CHANGELOG.md](CHANGELOG.md)。

```kotlin
dependencies {
    implementation(platform("cc.noharry:agent-bom:1.0.0-SNAPSHOT"))
    implementation("cc.noharry:agent-runtime") // JVM、Android (minSdk 26+)、iOS
    implementation("cc.noharry:agent-models")  // OpenAI、Anthropic、Gemini、Bedrock 等
    // implementation("cc.noharry:agent-kit")  // 可选：MCP、VFS、Swarm、ACP、Android Use
}
```

环境要求：**Kotlin 2.4+**、**JDK 17**、**Android `minSdk = 26`**（无需 `coreLibraryDesugaring`）。

## 快速开始

```kotlin
import cc.noharry.agent.TurnInput
import cc.noharry.agent.model.OpenAiModelClient
import cc.noharry.agent.runtime.DefaultAgentRuntime
import cc.noharry.agent.runtime.RuntimeConfig
import cc.noharry.agent.session.TurnEvent
import cc.noharry.agent.store.file.engine.FlogSessionStore
import kotlinx.coroutines.runBlocking

fun main() = runBlocking {
    val store = FlogSessionStore("./agent-sessions") // 或 MemorySessionStore()
    val runtime = DefaultAgentRuntime(
        store = store,
        config = RuntimeConfig(
            modelClient = OpenAiModelClient(
                apiKeyProvider = { System.getenv("OPENAI_API_KEY") ?: error("请设置 OPENAI_API_KEY") },
                model = "gpt-4o-mini",
                stream = true,
            ),
        ),
    )
    try {
        val session = runtime.createSession()
        session.startTurn(TurnInput.text("用一句话概括这个运行时的特点。")).events.collect { event ->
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

更多可运行示例见 `samples/`：`minimal`、`quickstart-jvm`、`quickstart-android`、`extensions`、`acp-jvm`、`bench-jvm` 以及 `agent-app-sample*` 宿主示例（详见 [agent-app-server/README.md](agent-app-server/README.md)）。

## 从源码构建

将本仓库 clone 到你的工程旁边，用复合构建直接解析 `cc.noharry:agent-*`：

```kotlin
// 你工程的 settings.gradle.kts
includeBuild("../kmp-agent-runtime")
```

运行完整 CI 门禁（源码规则、模块分层、文档一致性、ABI 校验、JVM/Android/iOS KLIB、单元测试与示例构建）：

```bash
./gradlew ciCheck
cd tools && python3 -m unittest discover -s tests
```

开发规范与安全报告见 [CONTRIBUTING.md](CONTRIBUTING.md) 和 [SECURITY.md](SECURITY.md)。

## 示例应用

[Bothy](https://github.com/NoHarry/bothy) 是直接构建在 KMP Agent Runtime 1.0 上的多端开源 agent 助手（桌面 TUI/GUI、Android、iOS）。

## 许可证

[MIT](LICENSE)。第三方代码沿用各自许可证，见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。
