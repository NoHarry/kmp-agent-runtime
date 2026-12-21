package cc.noharry.agent.androiduse

import android.app.KeyguardManager
import android.content.ClipData
import android.content.ClipboardManager
import android.content.Context
import android.os.Build
import android.os.Bundle
import android.os.PowerManager
import android.view.accessibility.AccessibilityNodeInfo
import kotlin.math.abs
import kotlin.math.max
import kotlin.math.min
import kotlin.math.roundToInt

/** Extra text-input modifiers for `input_text`. */
internal data class TextInputOptions(
    val append: Boolean = false,
    val submit: Boolean = false,
)

/** Power and keyguard status of the Android display. */
internal data class DeviceScreenStatus(
    val screenOff: Boolean = false,
    val screenLocked: Boolean = false,
)

/** Reads interactive/lock state safely across API 26+. */
internal fun readDeviceScreenStatus(context: Context): DeviceScreenStatus {
    val powerOff = runCatching {
        val pm = context.getSystemService(Context.POWER_SERVICE) as? PowerManager
        pm != null && !pm.isInteractive
    }.getOrDefault(false)
    val locked = runCatching {
        val km = context.getSystemService(Context.KEYGUARD_SERVICE) as? KeyguardManager
        km != null && km.isKeyguardLocked
    }.getOrDefault(false)
    return DeviceScreenStatus(screenOff = powerOff, screenLocked = locked)
}

/**
 * True when a captured grayscale signature represents an all-black (or near-zero luminance) frame,
 * the standard Android symptom of a `FLAG_SECURE` banking/payment/password window.
 */
internal fun isBlackFrameSignature(signature: ByteArray?): Boolean {
    if (signature == null || signature.size < MIN_BLACK_FRAME_SAMPLES) return false
    var darkCount = 0
    for (byte in signature) {
        if ((byte.toInt() and 0xFF) <= BLACK_LUMA_THRESHOLD) darkCount += 1
    }
    return darkCount * 100 >= signature.size * BLACK_FRAME_PERCENT
}

/**
 * Sets text via `ACTION_SET_TEXT` first; when the node is custom-drawn (`!isEditable`) or rejects
 * `ACTION_SET_TEXT`, falls back to focus + temporary clipboard `ACTION_PASTE` while preserving the
 * user's original clipboard. Optionally triggers `ACTION_IME_ENTER` on API 30+ when `submit = true`.
 */
internal fun performEnhancedTextInput(
    context: Context,
    node: AccessibilityNodeInfo,
    text: String,
    options: TextInputOptions = TextInputOptions(),
): Boolean {
    val existing = if (node.isPassword) "" else node.text?.toString().orEmpty()
    val desired = if (options.append) existing + text else text
    val setOk = if (node.isEditable) tryDirectSetText(node, desired) else false
    val ok = setOk || tryClipboardPaste(context, node, text, existing, options.append)
    if (ok && options.submit && Build.VERSION.SDK_INT >= Build.VERSION_CODES.R) {
        node.performAction(AccessibilityNodeInfo.AccessibilityAction.ACTION_IME_ENTER.id)
    }
    return ok
}

private fun tryDirectSetText(node: AccessibilityNodeInfo, desired: String): Boolean {
    node.performAction(AccessibilityNodeInfo.ACTION_FOCUS)
    val args = Bundle().apply {
        putCharSequence(AccessibilityNodeInfo.ACTION_ARGUMENT_SET_TEXT_CHARSEQUENCE, desired)
    }
    return node.performAction(AccessibilityNodeInfo.ACTION_SET_TEXT, args)
}

private fun tryClipboardPaste(
    context: Context,
    node: AccessibilityNodeInfo,
    text: String,
    existing: String,
    append: Boolean,
): Boolean {
    val clipboard = runCatching { context.getSystemService(Context.CLIPBOARD_SERVICE) as? ClipboardManager }.getOrNull()
        ?: return false
    val previousClip = runCatching { clipboard.primaryClip }.getOrNull()
    val focused = node.performAction(AccessibilityNodeInfo.ACTION_FOCUS) ||
        (node.isClickable && node.performAction(AccessibilityNodeInfo.ACTION_CLICK))
    if (!focused && !node.isEditable) return false
    return try {
        prepareSelectionForPaste(node, existing.length, append)
        clipboard.setPrimaryClip(ClipData.newPlainText(CLIP_LABEL, text))
        node.performAction(AccessibilityNodeInfo.ACTION_PASTE)
    } finally {
        restoreClipboard(clipboard, previousClip)
    }
}

private fun prepareSelectionForPaste(node: AccessibilityNodeInfo, existingLength: Int, append: Boolean) {
    if (existingLength <= 0) return
    val args = Bundle().apply {
        putInt(AccessibilityNodeInfo.ACTION_ARGUMENT_SELECTION_START_INT, if (append) existingLength else 0)
        putInt(AccessibilityNodeInfo.ACTION_ARGUMENT_SELECTION_END_INT, existingLength)
    }
    node.performAction(AccessibilityNodeInfo.ACTION_SET_SELECTION, args)
}

private fun restoreClipboard(clipboard: ClipboardManager, previousClip: ClipData?) {
    runCatching {
        if (previousClip != null) {
            clipboard.setPrimaryClip(previousClip)
        } else if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
            clipboard.clearPrimaryClip()
        }
    }
}

/**
 * Resolves apps via exact/substring launcher labels first, then falls back to common CN/EN package
 * aliases (e.g. "微信" -> `com.tencent.mm`, "B站" -> `tv.danmaku.bili`, "相机" -> brand camera packages).
 */
internal fun matchLauncherAppsWithAliases(apps: List<LauncherApp>, query: String): List<LauncherApp> {
    val direct = matchLauncherApps(apps, query)
    if (direct.size == 1) return direct
    if (direct.size > 1) return disambiguateByPackage(direct, query)
    val aliasPackages = resolveAppAliasPackages(query)
    if (aliasPackages.isEmpty()) return emptyList()
    return apps.filter { it.packageName in aliasPackages }.distinctBy { it.packageName }
}

/** Appends `(packageName)` when multiple ambiguous candidates share the same display label. */
internal fun formatAmbiguousLabels(matches: List<LauncherApp>): List<String> {
    val labelCounts = matches.groupingBy { it.label.lowercase() }.eachCount()
    return matches.map { app ->
        if ((labelCounts[app.label.lowercase()] ?: 0) > 1) "${app.label} (${app.packageName})" else app.label
    }
}

private fun disambiguateByPackage(matches: List<LauncherApp>, query: String): List<LauncherApp> {
    val tokens = queryTokens(query)
    if (tokens.isEmpty()) return matches
    val scored = matches.map { app -> app to countPackageTokenHits(app.packageName, tokens) }
    val best = scored.maxOf { it.second }
    if (best <= 0) return matches
    val winners = scored.filter { it.second == best }.map { it.first }
    return if (winners.size == 1) winners else matches
}

private fun queryTokens(raw: String): List<String> {
    val out = ArrayList<String>()
    val buf = StringBuilder()
    for (ch in raw.lowercase()) {
        if (ch.isLetterOrDigit()) {
            buf.append(ch)
        } else if (buf.isNotEmpty()) {
            if (buf.length >= MIN_DISAMBIG_TOKEN_LEN) out += buf.toString()
            buf.setLength(0)
        }
    }
    if (buf.length >= MIN_DISAMBIG_TOKEN_LEN) out += buf.toString()
    return out.distinct()
}

private fun countPackageTokenHits(packageName: String, tokens: List<String>): Int {
    val lowerPkg = packageName.lowercase()
    return tokens.count { token -> lowerPkg.contains(token) }
}

internal fun resolveAppAliasPackages(query: String): Set<String> =
    APP_ALIAS_PACKAGES[query.trim().lowercase()].orEmpty()

internal fun isCameraQuery(query: String): Boolean =
    query.trim().lowercase() in CAMERA_QUERIES

/**
 * Ranks visible observed elements by text/desc/hint match quality (`exact > prefix > substring`) with
 * OEM notification-badge tolerance (e.g. ColorOS `"设置"有 1 条通知`) and clickability preference.
 */
internal fun findElementByText(observation: Observation, query: String): ObservedElement? {
    val wanted = normalizeMatchLabel(query)
    if (wanted.isEmpty()) return null
    return observation.elements
        .mapNotNull { element -> scoreTextMatch(element, observation.jsonDescriptionActions, wanted)?.let { element to it } }
        .maxWithOrNull(compareBy<Pair<ObservedElement, TextMatchScore>>({ it.second.tier }, { it.second.clickable }, { it.second.enabled }, { -it.second.labelLength }))
        ?.first
}

private data class TextMatchScore(
    val tier: Int,
    val clickable: Int,
    val enabled: Int,
    val labelLength: Int,
)

private fun scoreTextMatch(
    element: ObservedElement,
    jsonDescriptionActions: Boolean,
    wanted: String,
): TextMatchScore? {
    val node = element.node
    val labels = listOf(
        redactedNodeText(node),
        redactedNodeDescription(node, jsonDescriptionActions),
        redactedNodeHint(node),
    ).map(::normalizeMatchLabel).filter { it.isNotEmpty() }
    var bestTier = 0
    var bestLen = Int.MAX_VALUE
    for (label in labels) {
        val tier = when {
            label == wanted -> TIER_EXACT
            label.startsWith(wanted) -> TIER_PREFIX
            label.contains(wanted) -> TIER_SUBSTRING
            else -> 0
        }
        if (tier > bestTier || (tier == bestTier && tier > 0 && label.length < bestLen)) {
            bestTier = tier
            bestLen = label.length
        }
    }
    if (bestTier == 0) return null
    val clickable = if (node.clickable || node.inClickableContext) 1 else 0
    val enabled = if (node.enabled) 1 else 0
    return TextMatchScore(bestTier, clickable, enabled, bestLen)
}

private fun normalizeMatchLabel(raw: String): String =
    raw.trim().replace("\"", "").replace("“", "").replace("”", "").lowercase()

/**
 * Builds two symmetrical opposing finger [GesturePath]s for a pinch zoom gesture centered at `(cx, cy)`.
 * `scale > 1.0` spreads fingers outward (zoom in); `0 < scale < 1.0` pinches fingers inward (zoom out).
 */
internal fun buildPinchPaths(
    viewport: AndroidUseViewport,
    cx: Int,
    cy: Int,
    scale: Double,
    durationMs: Long,
): Pair<GesturePath, GesturePath> {
    val maxHalfX = min(cx, (viewport.logicalWidth - 1) - cx).coerceAtLeast(1)
    val baseHalf = (min(viewport.logicalWidth, viewport.logicalHeight) * PINCH_BASE_RATIO).roundToInt().coerceIn(MIN_PINCH_HALF_PX, maxHalfX)
    val startHalf = if (scale > 1.0) max(MIN_PINCH_HALF_PX, (baseHalf / scale).roundToInt()) else baseHalf
    val endHalf = if (scale > 1.0) min(maxHalfX, (startHalf * scale).roundToInt()) else max(MIN_PINCH_HALF_PX, (baseHalf * scale).roundToInt())
    val safeStart = startHalf.coerceIn(1, maxHalfX)
    val safeEnd = endHalf.coerceIn(1, maxHalfX)
    val adjustedEnd = if (abs(safeEnd - safeStart) < MIN_PINCH_DELTA_PX) {
        if (scale > 1.0) min(maxHalfX, safeStart + MIN_PINCH_DELTA_PX) else max(1, safeStart - MIN_PINCH_DELTA_PX)
    } else {
        safeEnd
    }
    val finger0 = GesturePath.swipe(cx - safeStart, cy, cx - adjustedEnd, cy, durationMs)
    val finger1 = GesturePath.swipe(cx + safeStart, cy, cx + adjustedEnd, cy, durationMs)
    return finger0 to finger1
}

internal const val SCREENSHOT_SECURE_BLACK =
    "attached (black frame: likely FLAG_SECURE protected page — ask the user to enter passwords or payments manually)"
internal const val DEFAULT_PINCH_MILLIS = 300L
internal const val MIN_PINCH_MILLIS = 100L
internal const val MAX_PINCH_MILLIS = 2_000L
internal const val MIN_PINCH_SCALE = 0.1
internal const val MAX_PINCH_SCALE = 5.0

private const val CLIP_LABEL = "android_use"
private const val MIN_BLACK_FRAME_SAMPLES = 256
private const val BLACK_LUMA_THRESHOLD = 4
private const val BLACK_FRAME_PERCENT = 99
private const val TIER_EXACT = 3
private const val TIER_PREFIX = 2
private const val TIER_SUBSTRING = 1
private const val PINCH_BASE_RATIO = 0.25
private const val MIN_PINCH_HALF_PX = 24
private const val MIN_PINCH_DELTA_PX = 16
private const val MIN_DISAMBIG_TOKEN_LEN = 2

private val CAMERA_PACKAGES = setOf(
    "com.oplus.camera",
    "com.android.camera",
    "com.huawei.camera",
    "com.sec.android.app.camera",
    "com.google.android.GoogleCamera",
    "com.android.camera2",
)
private val CAMERA_QUERIES = setOf("相机", "拍照", "camera")

private val APP_ALIAS_PACKAGES: Map<String, Set<String>> = mapOf(
    "微信" to setOf("com.tencent.mm"),
    "wechat" to setOf("com.tencent.mm"),
    "weixin" to setOf("com.tencent.mm"),
    "支付宝" to setOf("com.eg.android.AlipayGphone"),
    "alipay" to setOf("com.eg.android.AlipayGphone"),
    "qq" to setOf("com.tencent.mobileqq"),
    "抖音" to setOf("com.ss.android.ugc.aweme"),
    "douyin" to setOf("com.ss.android.ugc.aweme"),
    "tiktok" to setOf("com.ss.android.ugc.aweme", "com.zhiliaoapp.musically"),
    "淘宝" to setOf("com.taobao.taobao"),
    "taobao" to setOf("com.taobao.taobao"),
    "京东" to setOf("com.jingdong.app.mall"),
    "jd" to setOf("com.jingdong.app.mall"),
    "拼多多" to setOf("com.xunmeng.pinduoduo"),
    "pinduoduo" to setOf("com.xunmeng.pinduoduo"),
    "美团" to setOf("com.sankuai.meituan"),
    "meituan" to setOf("com.sankuai.meituan"),
    "高德" to setOf("com.autonavi.minimap"),
    "高德地图" to setOf("com.autonavi.minimap"),
    "amap" to setOf("com.autonavi.minimap"),
    "百度地图" to setOf("com.baidu.BaiduMap"),
    "baidumap" to setOf("com.baidu.BaiduMap"),
    "b站" to setOf("tv.danmaku.bili"),
    "哔哩哔哩" to setOf("tv.danmaku.bili"),
    "bilibili" to setOf("tv.danmaku.bili"),
    "小红书" to setOf("com.xingin.xhs"),
    "xiaohongshu" to setOf("com.xingin.xhs"),
    "rednote" to setOf("com.xingin.xhs"),
    "微博" to setOf("com.sina.weibo"),
    "weibo" to setOf("com.sina.weibo"),
    "网易云音乐" to setOf("com.netease.cloudmusic"),
    "netease" to setOf("com.netease.cloudmusic"),
    "qq音乐" to setOf("com.tencent.qqmusic"),
    "设置" to setOf("com.android.settings"),
    "settings" to setOf("com.android.settings"),
    "浏览器" to setOf("com.android.chrome"),
    "chrome" to setOf("com.android.chrome"),
    "日历" to setOf("com.google.android.calendar", "com.android.calendar"),
    "calendar" to setOf("com.google.android.calendar", "com.android.calendar"),
    "时钟" to setOf("com.google.android.deskclock", "com.android.deskclock"),
    "闹钟" to setOf("com.google.android.deskclock", "com.android.deskclock"),
    "clock" to setOf("com.google.android.deskclock", "com.android.deskclock"),
    "计算器" to setOf("com.google.android.calculator", "com.android.calculator2"),
    "calculator" to setOf("com.google.android.calculator", "com.android.calculator2"),
    "相机" to CAMERA_PACKAGES,
    "拍照" to CAMERA_PACKAGES,
    "camera" to CAMERA_PACKAGES,
)
