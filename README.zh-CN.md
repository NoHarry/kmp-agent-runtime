# KMP Agent Runtime

[![CI](https://github.com/NoHarry/kmp-agent-runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/NoHarry/kmp-agent-runtime/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/cc.noharry/agent-runtime)](https://central.sonatype.com/namespace/cc.noharry)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)
[![Kotlin](https://img.shields.io/badge/kotlin-2.4-7F52FF?logo=kotlin&logoColor=white)](https://kotlinlang.org)
[![Platforms](https://img.shields.io/badge/KMP-JVM%20%7C%20Android%2026%2B%20%7C%20iOS-3DDC84)](https://kotlinlang.org/docs/multiplatform.html)

[English](README.md) | **中文**

**面向 JVM、Android 与 iOS 的可嵌入 Kotlin Multiplatform agent 运行时（agent harness）。** 它在你的应用进程内运行完整的协程原生 agent 循环：零 SQLite、零自定义 cinterop 的纯 Kotlin `.flog` 持久化会话、沙箱虚拟工作区、本地与远程 MCP 工具、skill、子 agent 与 Swarm 协作、审批策略、上下文压缩，以及多协议流式模型适配层。

## 核心能力

- **纯 KMP Ring-1 微内核与 `.flog` 持久化引擎（`:agent-runtime`）。** 协程原生 `AgentRuntime` / `AgentSession` / `TurnHandle` 契约与扩展 SPI，内置纯 Kotlin 二进制 `.flog` 帧引擎（`FlogSessionStore`，CRC32C 校验、CAS 大对象、按会话树加锁与崩溃尾部恢复）及 `MemorySessionStore`，零 SQLite、零 AndroidX、零自定义 cinterop。
- **Ring-2 能力套件、模型适配层与 App Server（`:agent-kit`）。** 9 种模型协议与 40+ 内置厂商配置（严格按源隔离凭证）、MCP `2026-07-28` / Legacy `2025`（Streamable HTTP、OAuth 2.1、Elicitation、Tasks）、VFS/SAF 工作区与 Myers unified diff、编码验证账本、子 agent 与共享公告板 Swarm、Markdown 记忆、分层压缩、ACP、A2A（`compileOnly` 官方 SDK）、Android Use、QuickJS（`compileOnly` Zipline），以及实验性 `AppServer`、`AppServerPlugin` 插件内核与 `{Jvm,Android,Ios}AppServerHost`。
- **独立轻量客户端协议（`:agent-app-protocol`，实验性）。** JSON-RPC v3 协议 DTO 与 `AppClient`，零 runtime/OkHttp 依赖，供桌面 TUI/GUI 与移动端瘦客户端单独引用。

## 发布模块（4 个模块，16 个 Maven Central 坐标）

| 模块 | 职责 |
|---|---|
| `cc.noharry:agent-bom` | 统一对齐全部 3 个 KMP 库的版本 |
| `cc.noharry:agent-runtime` | Ring-1 契约/SPI、`.flog` 存储引擎与纯 KMP `DefaultAgentRuntime` |
| `cc.noharry:agent-kit` | 模型适配与目录、Ring-2 能力（MCP、VFS、编码、Swarm、ACP、A2A、Android Use）与实验性 `AppServer` 宿主 |
| `cc.noharry:agent-app-protocol` | 独立实验性 JSON-RPC v3 协议与 `AppClient`（零 runtime/OkHttp 依赖） |

每个 KMP 库均发布根坐标及 `-jvm`、`-android`、`-iosarm64`、`-iossimulatorarm64` 平台产物（15 KMP + 1 BOM = 16 坐标，Linux 与 macOS 均可原生编译发布）。

## 安装

> **版本说明：** Maven Central 上最新已发布版本为 `0.6.1`（旧 0.x API）。`1.0.0` 纯 KMP 架构目前在 `main` 分支上以 `1.0.0-SNAPSHOT` 迭代；在 `1.0.0` 正式发版前，可通过 `./gradlew publishToMavenLocal` 或 `includeBuild("../kmp-agent-runtime")` 引入。完整变更与迁移说明见 [CHANGELOG.md](CHANGELOG.md)。

```kotlin
dependencies {
    implementation(platform("cc.noharry:agent-bom:1.0.0-SNAPSHOT"))
    implementation("cc.noharry:agent-runtime") // JVM、Android (minSdk 26+)、iOS（契约 + .flog + 内核）
    implementation("cc.noharry:agent-kit")     // 模型协议、MCP、VFS、Swarm、ACP、AppServer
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

更多可运行示例见 `samples/`：`minimal`、`quickstart-jvm`、`quickstart-android`、`extensions`、`acp-jvm`、`bench-jvm` 以及 `agent-app-sample*` 宿主示例（详见 [agent-kit/README.md](agent-kit/README.md)）。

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
