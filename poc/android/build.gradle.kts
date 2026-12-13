plugins {
    kotlin("jvm") version "2.3.0" apply false
    kotlin("android") version "2.3.0" apply false
    // Declared here (not applied) so the Kotlin and Android plugins share one classloader.
    id("com.android.application") version "8.7.3" apply false
}
