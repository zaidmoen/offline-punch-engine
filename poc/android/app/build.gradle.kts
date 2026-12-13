// Android application shell around :sync-core. Requires ANDROID_HOME (see poc/android/README.md).
plugins {
    id("com.android.application")
    kotlin("android")
}

android {
    namespace = "com.example.punchsync.android"
    compileSdk = 35
    defaultConfig {
        applicationId = "com.example.punchsync"
        minSdk = 26
        targetSdk = 35
    }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
}
kotlin { compilerOptions { jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17) } }

dependencies {
    implementation(project(":sync-core"))
    implementation("androidx.work:work-runtime-ktx:2.10.0")
    // Option B only (PowerSync): implementation("com.powersync:core:1.16.3")
}
