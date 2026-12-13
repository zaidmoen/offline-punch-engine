// Runs the official PowerSync Kotlin SDK (JVM target of the same multiplatform library used on Android)
// against the local self-hosted PowerSync service and the punch write API. Option B evidence only.
plugins {
    kotlin("jvm")
    application
}
java { sourceCompatibility = JavaVersion.VERSION_17; targetCompatibility = JavaVersion.VERSION_17 }
kotlin { compilerOptions { jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17) } }
dependencies {
    implementation(project(":sync-core"))
    implementation("com.powersync:core:1.16.3")
    implementation("org.json:json:20240303")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.10.2")
}
application { mainClass.set("com.example.punchsync.powersync.MainKt") }
tasks.register("printSdkJars") {
    doLast { configurations["runtimeClasspath"].resolve().forEach { println(it) } }
}
