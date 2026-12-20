plugins {
    id("org.jetbrains.kotlin.multiplatform")
    id("com.android.kotlin.multiplatform.library")
    id("org.jetbrains.kotlin.plugin.serialization")
    id("com.vanniktech.maven.publish.base")
}

description = "Pure-KMP Ring-1 agent runtime: contracts/SPIs, SessionStore/.flog frame-log storage engine, and coroutine-native microkernel (JVM, Android, iOS)."

kotlin {
    jvmToolchain(17)
    applyDefaultHierarchyTemplate()
    compilerOptions {
        optIn.add("cc.noharry.agent.spi.ExperimentalAgentRuntimeApi")
        optIn.add("cc.noharry.agent.spi.InternalAgentRuntimeApi")
    }

    jvm()
    android {
        namespace = "cc.noharry.agent.runtime"
        compileSdk = ANDROID_COMPILE_SDK
        minSdk = ANDROID_MIN_SDK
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
        jvmMain.get().dependsOn(jvmAndAndroidMain)
        androidMain.get().dependsOn(jvmAndAndroidMain)

        commonMain.dependencies {
            api("org.jetbrains.kotlinx:kotlinx-coroutines-core:$COROUTINES_VERSION")
            api("org.jetbrains.kotlinx:kotlinx-serialization-json:$SERIALIZATION_VERSION")
            implementation("com.squareup.okio:okio:$OKIO_VERSION")
        }
        commonTest.dependencies {
            implementation(kotlin("test"))
            implementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:$COROUTINES_VERSION")
        }
        jvmTest.dependencies {
            implementation("junit:junit:4.13.2")
        }
        getByName("androidHostTest").dependencies {
            implementation("junit:junit:4.13.2")
        }
        getByName("androidDeviceTest").dependencies {
            implementation("androidx.test:runner:1.5.2")
            implementation("androidx.test.ext:junit:1.1.5")
            implementation("androidx.test:core:1.5.0")
            implementation("org.jetbrains.kotlinx:kotlinx-coroutines-test:$COROUTINES_VERSION")
        }
    }
}
