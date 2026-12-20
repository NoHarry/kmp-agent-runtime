plugins {
    id("org.jetbrains.kotlin.multiplatform")
    id("com.android.kotlin.multiplatform.library")
    id("org.jetbrains.kotlin.plugin.serialization")
    id("com.vanniktech.maven.publish.base")
}

description = "Ring-2 KMP capability kit, model adapters/catalog, and AppServer host/plugin kernel (JVM, Android, iOS): " +
    "9 model wire protocols + embedded services.json, MCP, VFS, skills, web, workspace, coding, board/mailbox/swarm, " +
    "Markdown memory, tiered compaction, trajectory export, ACP, A2A (compileOnly SDK), Android screen use, QuickJS exec " +
    "(compileOnly Zipline), and experimental AppServer + {Jvm,Android,Ios}AppServerHost."

val officialA2aSdk = listOf("a2a-java-sdk-client", "a2a-java-sdk-http-client-android")
    .map { "org.a2aproject.sdk:$it:1.1.0.Final" }

val generateEmbeddedServicesCatalog = tasks.register<GenerateServicesCatalogTask>("generateEmbeddedServicesCatalog") {
    catalogFile.set(layout.projectDirectory.file("src/commonMain/resources/cc/noharry/agent/appserver/models/services.json"))
    outputDirectory.set(layout.buildDirectory.dir("generated/source/servicesCatalog"))
}

kotlin {
    jvmToolchain(17)
    applyDefaultHierarchyTemplate()
    compilerOptions {
        optIn.add("cc.noharry.agent.appserver.protocol.ExperimentalAppServerApi")
        optIn.add("cc.noharry.agent.appserver.InternalAppServerApi")
        optIn.add("cc.noharry.agent.appserver.AppServerPluginApi")
        optIn.add("cc.noharry.agent.spi.ExperimentalAgentRuntimeApi")
        optIn.add("cc.noharry.agent.spi.InternalAgentRuntimeApi")
    }

    jvm()
    android {
        namespace = "cc.noharry.agent.kit"
        compileSdk = ANDROID_COMPILE_SDK
        minSdk = ANDROID_MIN_SDK
        androidResources {
            enable = true
        }
        optimization {
            consumerKeepRules.publish = true
            consumerKeepRules.files.add(file("consumer-proguard-rules.pro"))
        }
        withHostTest {
            isIncludeAndroidResources = true
        }
        withDeviceTest {
            instrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
        }
    }
    iosArm64()
    iosSimulatorArm64()

    sourceSets {
        val jvmAndAndroidMain by creating {
            dependsOn(commonMain.get())
        }
        jvmMain {
            dependsOn(jvmAndAndroidMain)
            resources.srcDir("src/jvmAndAndroidMain/resources")
        }
        androidMain {
            dependsOn(jvmAndAndroidMain)
            resources.srcDir("src/jvmAndAndroidMain/resources")
        }

        commonMain {
            kotlin.srcDir(generateEmbeddedServicesCatalog)
            dependencies {
                api(project(":agent-runtime"))
                api(project(":agent-app-protocol"))
                api("org.jetbrains.kotlinx:kotlinx-coroutines-core:$COROUTINES_VERSION")
                api("org.jetbrains.kotlinx:kotlinx-serialization-json:$SERIALIZATION_VERSION")
                implementation("com.squareup.okio:okio:$OKIO_VERSION")
            }
        }
        jvmAndAndroidMain.dependencies {
            implementation("com.squareup.okhttp3:okhttp:$OKHTTP_VERSION")
            officialA2aSdk.forEach { sdk ->
                compileOnly(sdk) { exclude(group = "org.a2aproject.sdk", module = "a2a-java-sdk-common") }
            }
        }
        androidMain.dependencies {
            implementation("androidx.annotation:annotation:1.9.1")
            implementation("androidx.documentfile:documentfile:1.0.1")
            implementation("org.jetbrains.kotlinx:kotlinx-coroutines-android:$COROUTINES_VERSION")
            // compileOnly: Android/car apps pay ZERO QuickJS native .so bloat unless they explicitly add Zipline.
            compileOnly("app.cash.zipline:zipline:1.16.0")
        }
        commonTest.dependencies {
            implementation(kotlin("test"))
            implementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:$COROUTINES_VERSION")
        }
        jvmTest.dependencies {
            officialA2aSdk.forEach { sdk ->
                implementation(sdk) { exclude(group = "org.a2aproject.sdk", module = "a2a-java-sdk-common") }
            }
            implementation("junit:junit:4.13.2")
            implementation("com.squareup.okhttp3:mockwebserver:$OKHTTP_VERSION")
        }
        getByName("androidHostTest").dependencies {
            implementation("junit:junit:4.13.2")
            implementation("org.robolectric:robolectric:4.12.2")
            implementation("androidx.test:core:1.5.0")
            implementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:$COROUTINES_VERSION")
            implementation("app.cash.zipline:zipline:1.16.0")
            officialA2aSdk.forEach { sdk ->
                implementation(sdk) { exclude(group = "org.a2aproject.sdk", module = "a2a-java-sdk-common") }
            }
        }
        getByName("androidDeviceTest").dependencies {
            implementation("junit:junit:4.13.2")
            implementation("androidx.test:runner:1.5.2")
            implementation("androidx.test.ext:junit:1.1.5")
            implementation("app.cash.zipline:zipline:1.16.0")
        }
    }
}

// Share the 9 vendored org.a2aproject.sdk common Java sources across JVM and Android compilations.
tasks.withType<JavaCompile>().matching { it.name == "compileJvmMainJava" }.configureEach {
    source(fileTree("src/jvmAndAndroidMain/java"))
}
tasks.withType<JavaCompile>().matching { it.name == "compileJvmTestJava" }.configureEach {
    source(fileTree("src/jvmTest/java"))
}
tasks.withType<JavaCompile>().matching { it.name == "compileAndroidMainJavaWithJavac" }.configureEach {
    source(fileTree("src/jvmAndAndroidMain/java"))
}
kotlin.sourceSets.named("jvmMain") {
    kotlin.srcDir("src/jvmAndAndroidMain/java")
}
kotlin.sourceSets.named("androidMain") {
    kotlin.srcDir("src/jvmAndAndroidMain/java")
}
kotlin.sourceSets.named("jvmTest") {
    kotlin.srcDir("src/jvmTest/java")
}

configurations.matching { it.name.endsWith("HostTestRuntimeClasspath") }.configureEach {
    resolutionStrategy.dependencySubstitution {
        substitute(module("app.cash.zipline:zipline")).using(module("app.cash.zipline:zipline-jvm:1.16.0"))
    }
}

tasks.withType<Test>().configureEach {
    inputs.file("README.md").withPropertyName("hostGuide")
    inputs.file("../tools/agent-plugin/README.md").withPropertyName("packageToolGuide")
    inputs.file("../build.gradle.kts").withPropertyName("guideRootBuild")
    inputs.file("../settings.gradle.kts").withPropertyName("guideRootSettings")
    inputs.file("../gradle.properties").withPropertyName("guideVersion")
    inputs.files(
        fileTree("../samples") { include("agent-app-sample*/build.gradle.kts", "agent-app-sample*/src/**", "agent-app-sample*/package/**") },
    ).withPropertyName("guideSamples")
}

val apiLevelsScript = rootProject.file("tools/app-server-api/api_dump.py")
val apiLevelsCheck = tasks.register<Exec>("apiLevelsCheck") {
    group = "verification"
    description = "The app server public API by level matches api/agent-app-server-levels.txt."
    inputs.files(apiLevelsScript, "api/agent-app-server-levels.txt").withPathSensitivity(PathSensitivity.RELATIVE)
    inputs.files(fileTree("src") { include("*Main/kotlin/cc/noharry/agent/appserver/**/*.kt", "*Main/kotlin/cc/noharry/agent/androiduse/appserver/**/*.kt") })
        .withPathSensitivity(PathSensitivity.RELATIVE)
    inputs.files(
        rootProject.file("agent-app-protocol/src/commonMain/kotlin/cc/noharry/agent/appserver/protocol/client/AppClient.kt"),
    ).withPathSensitivity(PathSensitivity.RELATIVE)
    doFirst(RequirePython3)
    commandLine("python3", apiLevelsScript.path)
}
val apiLevelsDump = tasks.register<Exec>("apiLevelsDump") {
    group = "other"
    doFirst(RequirePython3)
    commandLine("python3", apiLevelsScript.path, "--write")
}
tasks.named("apiCheck") { dependsOn(apiLevelsCheck) }
tasks.named("apiDump") { dependsOn(apiLevelsDump) }

// Verify A2A direct client + server + ACP work cleanly without the optional official A2A Java SDK on the classpath.
val withoutOfficialSdk = tasks.register<Test>("testWithoutOfficialSdk") {
    group = "verification"
    description = "Runs JVM tests excluding official A2A client tests on a classpath without the official A2A Java SDK."
    val jvmTestTask = tasks.named<Test>("jvmTest")
    testClassesDirs = files(jvmTestTask.map { it.testClassesDirs })
    classpath = files(jvmTestTask.map { it.classpath }).filter { "org.a2aproject.sdk" !in it.path }
    filter.excludeTestsMatching("cc.noharry.agent.a2a.official.*")
    filter.excludeTestsMatching("org.a2aproject.*")
    systemProperty("agent.withoutOfficialSdk", "true")
}
tasks.named("check") { dependsOn(withoutOfficialSdk) }
