package cc.noharry.agent.androiduse

import android.app.Application
import android.app.KeyguardManager
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.graphics.Bitmap
import android.graphics.Color
import android.graphics.Rect
import android.os.Bundle
import android.os.PowerManager
import android.view.accessibility.AccessibilityNodeInfo
import androidx.test.core.app.ApplicationProvider
import cc.noharry.agent.androiduse.appserver.AndroidUsePlugin
import cc.noharry.agent.androiduse.appserver.DynamicAndroidUseToolProvider
import cc.noharry.agent.androiduse.appserver.saveAndroidUseEnabled
import cc.noharry.agent.appserver.plugin.HostTurnLifecycleHook
import cc.noharry.agent.appserver.plugin.PluginRegistrar
import cc.noharry.agent.appserver.plugin.PluginRuntimeBridge
import cc.noharry.agent.appserver.protocol.ExperimentalAppServerApi
import cc.noharry.agent.appserver.rpc.ExtensionRoute
import cc.noharry.agent.session.CompactionStrategy
import cc.noharry.agent.session.CompletionHook
import cc.noharry.agent.session.ContextContributor
import cc.noharry.agent.session.ExtensionContribution
import cc.noharry.agent.session.SessionId
import cc.noharry.agent.spi.ExperimentalAgentRuntimeApi
import cc.noharry.agent.spi.ToolPrefetchRequest
import cc.noharry.agent.spi.ToolProvider
import cc.noharry.agent.store.CommitResult
import java.io.File
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import org.robolectric.Shadows
import org.robolectric.annotation.Config

@RunWith(RobolectricTestRunner::class)
@Config(sdk = [30], application = Application::class)
class AndroidUseEnhancementsTest {
    private val app: Application = ApplicationProvider.getApplicationContext()

    private data class CaseResult(
        val id: String,
        val group: String,
        val name: String,
        val passed: Boolean,
        val detail: String,
        val toolCalls: Int = 1,
    )

    @Test
    fun benchmarkAllTwelveScenariosPassAfterEnhancements() = runTest {
        val results = listOf(
            runA1StandardTap(),
            runA2StandardEditText(),
            runA3SystemBarGuard(),
            runA4LoopDetection(),
            runB1CustomInputClipboardFallback(),
            runB2OneShotSubmit(),
            runB3AppendText(),
            runB4FlagSecureBlackScreen(),
            runB5LockAndScreenOffDetection(),
            runB6CrossLocaleAppAliases(),
            runB7TwoFingerPinch(),
            runB8TextTapWithOemBadge(),
        )
        val outPath = System.getenv("BOTHY_ANDROID_USE_BENCH_OUT").orEmpty()
        if (outPath.isNotBlank()) writeReport(File(outPath), "after", results)
        val failed = results.filterNot { it.passed }
        assertTrue("Expected 12/12 scenarios to pass, failed: $failed", failed.isEmpty())
    }

    @Test
    fun pinchRefusesWhenFingerEntersProtectedSystemBarOrScaleInvalid() = runTest {
        val device = FakeDevice().apply { systemAreas = listOf(PixelRect(0, 0, 2560, 120)) }
        val provider = newProvider(device)
        val obsId = provider.callTool(ANDROID_OBSERVE, "{}", TEST_CONTEXT).observation().text("observationId")!!

        val blocked = provider.callTool(ANDROID_ACTION, """{"observationId":"$obsId","action":"pinch","x":400,"y":20,"scale":2.0}""", TEST_CONTEXT)
        assertEquals(SYSTEM_AREA_BLOCKED, blocked.json().text("code"))

        val invalidScale = provider.callTool(ANDROID_ACTION, """{"observationId":"$obsId","action":"pinch","x":400,"y":300,"scale":1.0}""", TEST_CONTEXT)
        assertEquals(ARGUMENT_INVALID, invalidScale.json().text("code"))
    }

    @Test
    @Suppress("DEPRECATION")
    fun clipboardRestoredEvenOnPasteFailureAndPasswordNeverAppendedInPlaintext() {
        val clipboard = app.getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
        clipboard.setPrimaryClip(ClipData.newPlainText("orig", "secret-clipboard"))
        val failingNode = AccessibilityNodeInfo.obtain().apply {
            isEditable = false
            isClickable = true
        }
        Shadows.shadowOf(failingNode).setOnPerformActionListener { action, _ -> action == AccessibilityNodeInfo.ACTION_FOCUS }
        assertFalse(performEnhancedTextInput(app, failingNode, "新输入"))
        assertEquals("secret-clipboard", clipboard.primaryClip?.getItemAt(0)?.text?.toString())

        val pwdNode = AccessibilityNodeInfo.obtain().apply {
            isEditable = true
            isPassword = true
            text = "oldpass"
        }
        var applied = ""
        Shadows.shadowOf(pwdNode).setOnPerformActionListener { action, args: Bundle? ->
            if (action == AccessibilityNodeInfo.ACTION_SET_TEXT) {
                applied = args?.getCharSequence(AccessibilityNodeInfo.ACTION_ARGUMENT_SET_TEXT_CHARSEQUENCE)?.toString().orEmpty()
                true
            } else {
                action == AccessibilityNodeInfo.ACTION_FOCUS
            }
        }
        assertTrue(performEnhancedTextInput(app, pwdNode, "new", TextInputOptions(append = true)))
        assertEquals("new", applied)
    }

    @Test
    fun nonBlackFrameIsNotFlaggedAsSecureScreenAndNormalBlackFrameIs() {
        val black = ByteArray(SIGNATURE_WIDTH * SIGNATURE_HEIGHT) { 0 }
        val lit = ByteArray(SIGNATURE_WIDTH * SIGNATURE_HEIGHT) { 120.toByte() }
        assertTrue(isBlackFrameSignature(black))
        assertFalse(isBlackFrameSignature(lit))
        assertFalse(isBlackFrameSignature(ByteArray(16) { 0 }))
    }

    @Test
    fun packageTokenDisambiguationAndAmbiguousLabelFormatting() {
        val calendars = listOf(
            LauncherApp("Calendar", "com.google.android.calendar", ".AllInOneCalendarActivity"),
            LauncherApp("Calendar", "com.simplemobiletools.calendar.pro", ".activities.SplashActivity"),
        )
        assertEquals(
            listOf("com.simplemobiletools.calendar.pro"),
            matchLauncherAppsWithAliases(calendars, "Simple Calendar Pro").map { it.packageName },
        )
        assertEquals(
            listOf("com.google.android.calendar"),
            matchLauncherAppsWithAliases(calendars, "Google Calendar").map { it.packageName },
        )
        val tied = matchLauncherAppsWithAliases(calendars, "Calendar")
        assertEquals(2, tied.size)
        assertEquals(
            listOf("Calendar (com.google.android.calendar)", "Calendar (com.simplemobiletools.calendar.pro)"),
            formatAmbiguousLabels(tied),
        )
        val distinct = listOf(
            LauncherApp("QQ音乐", "com.tencent.qqmusic", ".Main"),
            LauncherApp("酷我音乐", "cn.kuwo.player", ".Main"),
        )
        assertEquals(listOf("QQ音乐", "酷我音乐"), formatAmbiguousLabels(distinct))
    }

    @Test
    fun leaseReleaseSessionAllowsImmediateHandoffWhileKeepingActiveProtection() {
        val lease = AndroidUseLease(idleMillis = 10_000L)
        assertTrue(lease.acquire("s1", "r1", nowMillis = 1_000L))
        assertFalse(lease.acquire("s2", "r2", nowMillis = 2_000L))
        lease.releaseSession("s1")
        assertTrue(lease.acquire("s2", "r2", nowMillis = 2_000L))
    }

    @OptIn(ExperimentalAppServerApi::class, ExperimentalAgentRuntimeApi::class)
    @Test
    fun dynamicProviderGatesToolsOnLateAccessibilityBinding() = runTest {
        val delegate = newProvider(FakeDevice())
        val dynamic = DynamicAndroidUseToolProvider(app, delegate)
        val fakeService = AndroidUseAccessibilityService()
        val req = ToolPrefetchRequest(input = "open calendar", tools = emptyList(), context = TEST_CONTEXT, maxTools = 4)
        try {
            AndroidUsePlugin.bindContext(app)
            saveAndroidUseEnabled(app, true)
            assertTrue(dynamic.listTools().isEmpty())
            assertTrue(dynamic.localToolNames(req).isEmpty())
            assertFalse(dynamic.callTool(ANDROID_OBSERVE, "{}", TEST_CONTEXT).success)

            AndroidUsePlugin.register(NoOpPluginRegistrar, NoOpPluginRuntimeBridge)
            AndroidUseServiceHolder.attach(fakeService)
            assertEquals(listOf(ANDROID_OBSERVE, ANDROID_ACTION), dynamic.listTools().map { it.name })
            assertEquals(listOf(ANDROID_OBSERVE, ANDROID_ACTION), dynamic.localToolNames(req))
            assertTrue(dynamic.callTool(ANDROID_OBSERVE, "{}", TEST_CONTEXT).success)

            saveAndroidUseEnabled(app, false)
            assertTrue(dynamic.listTools().isEmpty())
        } finally {
            AndroidUseServiceHolder.detach(fakeService)
            saveAndroidUseEnabled(app, true)
            AndroidUsePlugin.onShutdown()
        }
    }

    @Test
    fun invalidBooleanOptionsAndMissingTextTargetReturnExpectedErrors() = runTest {
        val device = FakeDevice()
        val provider = newProvider(device)
        val obsId = provider.callTool(ANDROID_OBSERVE, "{}", TEST_CONTEXT).observation().text("observationId")!!

        val badSubmit = provider.callTool(ANDROID_ACTION, """{"observationId":"$obsId","action":"input_text","text":"hi","submit":"yes"}""", TEST_CONTEXT)
        assertEquals(ARGUMENT_INVALID, badSubmit.json().text("code"))

        val badAppend = provider.callTool(ANDROID_ACTION, """{"observationId":"$obsId","action":"input_text","text":"hi","append":1}""", TEST_CONTEXT)
        assertEquals(ARGUMENT_INVALID, badAppend.json().text("code"))

        val missing = provider.callTool(ANDROID_ACTION, """{"observationId":"$obsId","action":"tap","text":"不存在的按钮"}""", TEST_CONTEXT)
        assertEquals(ELEMENT_NOT_FOUND, missing.json().text("code"))
    }

    private suspend fun runA1StandardTap(): CaseResult {
        val device = FakeDevice()
        device.onSettle = {
            device.customNodes = listOf(
                device.node(1, text = "下一首", bounds = PixelRect(2200, 300, 2400, 400), clickable = true),
                device.node(2, text = "夜曲", bounds = PixelRect(100, 300, 600, 380)),
                device.node(3, description = "暂停", bounds = PixelRect(1900, 300, 2100, 400), inClickableContext = true),
                device.node(5, text = "搜索", bounds = PixelRect(100, 100, 800, 180), editable = true),
            )
        }
        val provider = newProvider(device)
        val obsId = provider.callTool(ANDROID_OBSERVE, "{}", TEST_CONTEXT).observation().text("observationId")!!
        val next = provider.callTool(ANDROID_ACTION, """{"observationId":"$obsId","action":"tap","elementId":"e2"}""", TEST_CONTEXT)
        val ok = next.success && next.json().bool("changed") && next.images.isEmpty()
        return CaseResult("A1", "core", "Standard tap + smart screenshot skip", ok, "success=${next.success}, changed=${next.json().bool("changed")}, images=${next.images.size}")
    }

    @Suppress("DEPRECATION")
    private fun runA2StandardEditText(): CaseResult {
        val node = AccessibilityNodeInfo.obtain().apply {
            isEditable = true
            setBoundsInScreen(Rect(0, 0, 500, 100))
        }
        var applied = ""
        Shadows.shadowOf(node).setOnPerformActionListener { action, args: Bundle? ->
            if (action == AccessibilityNodeInfo.ACTION_SET_TEXT) {
                applied = args?.getCharSequence(AccessibilityNodeInfo.ACTION_ARGUMENT_SET_TEXT_CHARSEQUENCE)?.toString().orEmpty()
                true
            } else {
                action == AccessibilityNodeInfo.ACTION_FOCUS
            }
        }
        val ok = performEnhancedTextInput(app, node, "hello") && applied == "hello"
        return CaseResult("A2", "core", "Standard EditText ACTION_SET_TEXT", ok, "applied='$applied'")
    }

    private suspend fun runA3SystemBarGuard(): CaseResult {
        val device = FakeDevice().apply { systemAreas = listOf(PixelRect(0, 0, 2560, 100)) }
        val provider = newProvider(device)
        val obsId = provider.callTool(ANDROID_OBSERVE, "{}", TEST_CONTEXT).observation().text("observationId")!!
        val res = provider.callTool(ANDROID_ACTION, """{"observationId":"$obsId","action":"swipe","x":200,"y":10,"toX":200,"toY":400}""", TEST_CONTEXT)
        val code = res.json().text("code")
        return CaseResult("A3", "core", "System bar swipe protection", !res.success && code == SYSTEM_AREA_BLOCKED, "code=$code")
    }

    private suspend fun runA4LoopDetection(): CaseResult {
        val device = FakeDevice()
        val provider = newProvider(device)
        val obsId = provider.callTool(ANDROID_OBSERVE, "{}", TEST_CONTEXT).observation().text("observationId")!!
        val res = provider.callTool(ANDROID_ACTION, """{"observationId":"$obsId","action":"tap","elementId":"e2"}""", TEST_CONTEXT)
        val hint = res.json().text("progressHint")
        val ok = hint == ProgressHint.NO_PROGRESS.wireName && res.images.isNotEmpty()
        return CaseResult("A4", "core", "No-progress loop detection + screenshot escalation", ok, "progressHint=$hint, images=${res.images.size}")
    }

    @Suppress("DEPRECATION")
    private fun runB1CustomInputClipboardFallback(): CaseResult {
        val clipboard = app.getSystemService(Context.CLIPBOARD_SERVICE) as ClipboardManager
        clipboard.setPrimaryClip(ClipData.newPlainText("orig", "keep-me"))
        val node = AccessibilityNodeInfo.obtain().apply {
            isEditable = false
            isClickable = true
            setBoundsInScreen(Rect(10, 10, 500, 100))
        }
        var pasted = ""
        Shadows.shadowOf(node).setOnPerformActionListener { action, _: Bundle? ->
            when (action) {
                AccessibilityNodeInfo.ACTION_SET_TEXT -> false
                AccessibilityNodeInfo.ACTION_CLICK, AccessibilityNodeInfo.ACTION_FOCUS -> true
                AccessibilityNodeInfo.ACTION_PASTE -> {
                    pasted = clipboard.primaryClip?.getItemAt(0)?.text?.toString().orEmpty()
                    true
                }
                else -> false
            }
        }
        val inputOk = performEnhancedTextInput(app, node, "深圳天气")
        val restored = clipboard.primaryClip?.getItemAt(0)?.text?.toString()
        val ok = inputOk && pasted == "深圳天气" && restored == "keep-me"
        return CaseResult("B1", "hard", "Non-editable Chinese input clipboard fallback", ok, "pasted='$pasted', clipboardRestored='$restored'")
    }

    @Suppress("DEPRECATION")
    private suspend fun runB2OneShotSubmit(): CaseResult {
        val node = AccessibilityNodeInfo.obtain().apply { isEditable = true }
        val actions = mutableListOf<Int>()
        Shadows.shadowOf(node).setOnPerformActionListener { action, _ -> actions += action; true }
        val imeOk = performEnhancedTextInput(app, node, "深圳天气", TextInputOptions(submit = true)) &&
            AccessibilityNodeInfo.AccessibilityAction.ACTION_IME_ENTER.id in actions

        val device = FakeDevice()
        val provider = newProvider(device)
        val obsId = provider.callTool(ANDROID_OBSERVE, "{}", TEST_CONTEXT).observation().text("observationId")!!
        val res = provider.callTool(
            ANDROID_ACTION,
            """{"observationId":"$obsId","action":"input_text","elementId":"e1","text":"深圳天气","submit":true}""",
            TEST_CONTEXT,
        )
        val ok = imeOk && res.success && device.calls.contains("text:5:深圳天气:submit")
        return CaseResult("B2", "hard", "One-shot input_text with submit=true (IME Enter)", ok, "imeEnterFired=$imeOk, calls=${device.calls.filter { it.startsWith("text:") }}", toolCalls = 1)
    }

    @Suppress("DEPRECATION")
    private suspend fun runB3AppendText(): CaseResult {
        val node = AccessibilityNodeInfo.obtain().apply {
            isEditable = true
            text = "明天记得"
        }
        var applied = ""
        Shadows.shadowOf(node).setOnPerformActionListener { action, args: Bundle? ->
            if (action == AccessibilityNodeInfo.ACTION_SET_TEXT) {
                applied = args?.getCharSequence(AccessibilityNodeInfo.ACTION_ARGUMENT_SET_TEXT_CHARSEQUENCE)?.toString().orEmpty()
                true
            } else {
                action == AccessibilityNodeInfo.ACTION_FOCUS
            }
        }
        val nodeOk = performEnhancedTextInput(app, node, "带伞", TextInputOptions(append = true)) && applied == "明天记得带伞"
        val device = FakeDevice()
        val provider = newProvider(device)
        val obsId = provider.callTool(ANDROID_OBSERVE, "{}", TEST_CONTEXT).observation().text("observationId")!!
        val res = provider.callTool(ANDROID_ACTION, """{"observationId":"$obsId","action":"input_text","elementId":"e1","text":"带伞","append":true}""", TEST_CONTEXT)
        val ok = nodeOk && res.success && device.calls.contains("text:5:带伞:append")
        return CaseResult("B3", "hard", "input_text append=true preserves existing draft", ok, "applied='$applied'")
    }

    private suspend fun runB4FlagSecureBlackScreen(): CaseResult {
        val blackBmp = Bitmap.createBitmap(64, 64, Bitmap.Config.ARGB_8888).apply { eraseColor(Color.BLACK) }
        val blackSig = ByteArray(SIGNATURE_WIDTH * SIGNATURE_HEIGHT) { 0 }
        blackBmp.recycle()
        val detectedBlack = isBlackFrameSignature(blackSig)
        val device = FakeDevice().apply { secureBlackFrame = detectedBlack }
        val provider = newProvider(device)
        val obs = provider.callTool(ANDROID_OBSERVE, """{"includeScreenshot":"always"}""", TEST_CONTEXT).observation()
        val ok = detectedBlack && obs["secureScreen"]?.toString() == "true" && obs.text("screenshot") == SCREENSHOT_SECURE_BLACK
        return CaseResult("B4", "hard", "FLAG_SECURE black-frame detection", ok, "secureScreen=${obs["secureScreen"]}, note=${obs.text("screenshot")}")
    }

    @Suppress("DEPRECATION")
    private suspend fun runB5LockAndScreenOffDetection(): CaseResult {
        val km = app.getSystemService(Context.KEYGUARD_SERVICE) as KeyguardManager
        val pm = app.getSystemService(Context.POWER_SERVICE) as PowerManager
        Shadows.shadowOf(km).setKeyguardLocked(true)
        Shadows.shadowOf(pm).setIsInteractive(false)
        val status = readDeviceScreenStatus(app)
        val device = FakeDevice().apply {
            screenOff = status.screenOff
            screenLocked = status.screenLocked
        }
        val obs = newProvider(device).callTool(ANDROID_OBSERVE, "{}", TEST_CONTEXT).observation()
        val ok = status.screenOff && status.screenLocked &&
            obs["screenOff"]?.toString() == "true" && obs["screenLocked"]?.toString() == "true"
        return CaseResult("B5", "hard", "Locked / screen-off state reporting", ok, "screenOff=${obs["screenOff"]}, screenLocked=${obs["screenLocked"]}")
    }

    private fun runB6CrossLocaleAppAliases(): CaseResult {
        val englishApps = listOf(
            LauncherApp("WeChat", "com.tencent.mm", ".ui.LauncherUI"),
            LauncherApp("Alipay", "com.eg.android.AlipayGphone", ".AlipayLogin"),
            LauncherApp("bilibili", "tv.danmaku.bili", ".MainActivityV2"),
            LauncherApp("AMap", "com.autonavi.minimap", ".SplashActivity"),
            LauncherApp("Camera", "com.oplus.camera", ".Camera"),
        )
        val queries = listOf("微信", "支付宝", "B站", "高德", "相机")
        val hits = queries.count { q -> matchLauncherAppsWithAliases(englishApps, q).size == 1 }
        return CaseResult("B6", "hard", "Cross-locale CN/EN app alias launch (5 apps)", hits == queries.size, "matched=$hits/${queries.size}")
    }

    private suspend fun runB7TwoFingerPinch(): CaseResult {
        val device = FakeDevice()
        val provider = newProvider(device)
        val obsId = provider.callTool(ANDROID_OBSERVE, "{}", TEST_CONTEXT).observation().text("observationId")!!
        val res = provider.callTool(ANDROID_ACTION, """{"observationId":"$obsId","action":"pinch","x":400,"y":300,"scale":2.0}""", TEST_CONTEXT)
        val paths = device.lastMultiPaths.orEmpty()
        val gesture = AccessibilityAndroidUseDevice(app).gestureOf(0, paths)
        val ok = res.success && paths.size == 2 && gesture.strokeCount == 2 &&
            paths[0].end.x < paths[0].start.x && paths[1].end.x > paths[1].start.x
        return CaseResult("B7", "hard", "Two-finger pinch zoom gesture", ok, "strokeCount=${gesture.strokeCount}, finger0=${paths[0].start.x}->${paths[0].end.x}, finger1=${paths[1].start.x}->${paths[1].end.x}")
    }

    private suspend fun runB8TextTapWithOemBadge(): CaseResult {
        val device = FakeDevice().apply {
            customNodes = listOf(
                node(1, text = "设置说明", bounds = PixelRect(100, 100, 500, 180), clickable = false),
                node(2, description = "\"设置\"有 1 条通知", bounds = PixelRect(100, 220, 300, 420), clickable = true),
            )
        }
        val provider = newProvider(device)
        val obsId = provider.callTool(ANDROID_OBSERVE, "{}", TEST_CONTEXT).observation().text("observationId")!!
        val res = provider.callTool(ANDROID_ACTION, """{"observationId":"$obsId","action":"tap","text":"设置"}""", TEST_CONTEXT)
        val ok = res.success && device.calls.contains("click:2") && res.json()["target"]?.toString()?.contains("e1") == true
        return CaseResult("B8", "hard", "Text-targeted tap with OEM badge tolerance", ok, "success=${res.success}, clicked=${device.calls.filter { it.startsWith("click:") }}")
    }

    private fun newProvider(device: FakeDevice): AndroidUseToolProvider =
        AndroidUseToolProvider(device, AndroidUsePresenter.None, AndroidUseOptions(), AndroidUseLease()) { 1_000L }

    private fun writeReport(file: File, stage: String, results: List<CaseResult>) {
        file.parentFile?.mkdirs()
        val core = results.filter { it.group == "core" }
        val hard = results.filter { it.group == "hard" }
        val payload = buildJsonObject {
            put("stage", stage)
            put("totalPassed", results.count { it.passed })
            put("totalCases", results.size)
            put("corePassed", core.count { it.passed })
            put("coreTotal", core.size)
            put("hardPassed", hard.count { it.passed })
            put("hardTotal", hard.size)
            put("cases", buildJsonArray {
                results.forEach { c ->
                    add(buildJsonObject {
                        put("id", c.id)
                        put("group", c.group)
                        put("name", c.name)
                        put("passed", c.passed)
                        put("toolCalls", c.toolCalls)
                        put("detail", c.detail)
                    })
                }
            })
        }
        file.writeText(payload.toString())
    }
}

@OptIn(ExperimentalAppServerApi::class)
private object NoOpPluginRegistrar : PluginRegistrar {
    override fun addToolProvider(provider: ToolProvider) = Unit
    override fun addCompletionHook(hook: CompletionHook) = Unit
    override fun addCompletionHookFactory(factory: () -> CompletionHook) = Unit
    override fun addContextContributor(contributor: ContextContributor) = Unit
    override fun setCompactionStrategy(strategy: CompactionStrategy) = Unit
    override fun addExtensionRoute(route: ExtensionRoute) = Unit
    override fun addTurnLifecycleHook(hook: HostTurnLifecycleHook) = Unit
    override fun addFeatureFlag(feature: String) = Unit
}

@OptIn(ExperimentalAppServerApi::class)
private object NoOpPluginRuntimeBridge : PluginRuntimeBridge {
    override suspend fun contributeExtension(sessionId: SessionId, contribution: ExtensionContribution): CommitResult =
        error("unused in test")
}
