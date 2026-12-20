import org.gradle.api.DefaultTask
import org.gradle.api.file.DirectoryProperty
import org.gradle.api.file.RegularFileProperty
import org.gradle.api.tasks.CacheableTask
import org.gradle.api.tasks.InputFile
import org.gradle.api.tasks.OutputDirectory
import org.gradle.api.tasks.PathSensitive
import org.gradle.api.tasks.PathSensitivity
import org.gradle.api.tasks.TaskAction

@CacheableTask
abstract class GenerateServicesCatalogTask : DefaultTask() {
    @get:InputFile
    @get:PathSensitive(PathSensitivity.NONE)
    abstract val catalogFile: RegularFileProperty

    @get:OutputDirectory
    abstract val outputDirectory: DirectoryProperty

    init {
        group = "build"
        description = "Generates an embedded Kotlin representation of services.json for all KMP targets."
    }

    @TaskAction
    fun generate() {
        val text = catalogFile.get().asFile.readText(Charsets.UTF_8)
        val chunks = splitChunks(text, MAX_CHUNK_CHARS)
        val root = outputDirectory.get().asFile
        root.deleteRecursively()
        val targetDir = root.resolve("cc/noharry/agent/models").apply { mkdirs() }
        targetDir.resolve("EmbeddedServicesCatalog.kt").writeText(renderSource(chunks), Charsets.UTF_8)
    }

    private fun renderSource(chunks: List<String>): String = buildString {
        appendLine("package cc.noharry.agent.models")
        appendLine()
        appendLine("import cc.noharry.agent.spi.InternalAgentRuntimeApi")
        appendLine()
        appendLine("/** Generated at build time from `services.json` so JVM, Android, and iOS share one catalog. */")
        appendLine("@InternalAgentRuntimeApi")
        appendLine("object EmbeddedServicesCatalog {")
        appendLine("    const val RESOURCE: String = \"cc/noharry/agent/appserver/models/services.json\"")
        appendLine("    val json: String by lazy {")
        appendLine("        buildString {")
        chunks.indices.forEach { idx -> appendLine("            append(CHUNK_$idx)") }
        appendLine("        }")
        appendLine("    }")
        appendLine()
        chunks.forEachIndexed { idx, chunk ->
            append("    private const val CHUNK_").append(idx).append(" = \"")
            appendEscaped(this, chunk)
            appendLine("\"")
        }
        appendLine("}")
    }

    private fun splitChunks(text: String, maxChars: Int): List<String> {
        val out = mutableListOf<String>()
        var index = 0
        while (index < text.length) {
            var end = minOf(index + maxChars, text.length)
            if (end < text.length && text[end - 1].isHighSurrogate()) end--
            out += text.substring(index, end)
            index = end
        }
        return out
    }

    private fun appendEscaped(out: StringBuilder, text: String) {
        for (ch in text) {
            when {
                ch == '\\' -> out.append("\\\\")
                ch == '"' -> out.append("\\\"")
                ch == '$' -> out.append("\\$")
                ch == '\n' -> out.append("\\n")
                ch == '\r' -> out.append("\\r")
                ch == '\t' -> out.append("\\t")
                ch < ' ' -> out.append("\\u").append(ch.code.toString(16).padStart(4, '0'))
                else -> out.append(ch)
            }
        }
    }

    private companion object {
        const val MAX_CHUNK_CHARS = 4_000
    }
}
