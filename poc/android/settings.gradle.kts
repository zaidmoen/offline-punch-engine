rootProject.name = "punch-sync-android"
pluginManagement { repositories { gradlePluginPortal(); google(); mavenCentral() } }
dependencyResolutionManagement { repositories { google(); mavenCentral() } }
// JVM modules: build and test anywhere (CI, Docker). See README for commands.
include("sync-core", "powersync-check")
// Android application module needs the Android SDK (ANDROID_HOME). Not built in this environment.
if (System.getenv("ANDROID_HOME") != null) include("app")
