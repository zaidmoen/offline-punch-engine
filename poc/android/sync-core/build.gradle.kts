// Pure Kotlin/JVM sync engine. Android uses the same sources with AndroidSqlDriver and Keystore storage.
plugins { kotlin("jvm") }
java { sourceCompatibility = JavaVersion.VERSION_17; targetCompatibility = JavaVersion.VERSION_17 }
kotlin { compilerOptions { jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17) } }
dependencies {
    // org.json is part of the Android framework; JVM consumers (tests, powersync-check) add the jar.
    compileOnly("org.json:json:20240303")
    testImplementation("org.json:json:20240303")
    testImplementation(kotlin("test"))
    testImplementation("org.xerial:sqlite-jdbc:3.47.1.0") // real SQLite for tests (Android uses framework SQLite)
}
tasks.test {
    useJUnitPlatform()
    environment("API_URL", System.getenv("API_URL") ?: "")
    testLogging { events("passed", "skipped", "failed"); showStandardStreams = true; exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL }
}
