plugins {
    `java-platform`
    id("com.vanniktech.maven.publish")
}

description = "One version for every KMP Agent Runtime module."

dependencies {
    constraints {
        listOf(
            ":agent-runtime",
            ":agent-kit",
            ":agent-app-protocol",
        ).forEach { api(project(it)) }
    }
}
