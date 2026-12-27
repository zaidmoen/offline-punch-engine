// Native clock client on the official PowerSync Kotlin SDK. Built for the JVM here (same multiplatform library as
// Android), so it runs in a container without the Android SDK. The `clock.client` package is the code an Android
// app would ship; `clock.scenarios` is the verification harness.
plugins {
    kotlin("jvm") version "2.3.0"
    application
}
java { sourceCompatibility = JavaVersion.VERSION_17; targetCompatibility = JavaVersion.VERSION_17 }
kotlin { compilerOptions { jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17) } }
dependencies {
    implementation("com.powersync:core:1.16.3")
    implementation("org.json:json:20240303")
    implementation("org.postgresql:postgresql:42.7.4")  // location demo only: shows/edits authoritative rows
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.2")
    testImplementation(kotlin("test"))   // pure unit tests (no stack): acknowledgement contract
}
tasks.test { useJUnitPlatform() }
application {
    mainClass.set("clock.scenarios.MainKt")
    applicationName = "clock-client"
}
