// PULSE Flink jobs (Java 21). One jar per job; the same jar runs at every tier.
pluginManagement {
    repositories {
        // Plugin dependencies that are plain libraries resolve from the Maven Central mirror first (see below).
        maven("https://maven-central.storage-download.googleapis.com/maven2/")
        gradlePluginPortal()
    }
}

dependencyResolutionManagement {
    repositories {
        // Google's mirror of Maven Central first: in the build environment repo1.maven.org returned
        // intermittent 404s (measured 2026-11-30, see docs/environment.md). Both serve identical content.
        maven("https://maven-central.storage-download.googleapis.com/maven2/")
        mavenCentral()
    }
}

rootProject.name = "pulse-flink"

include("common")
include("jobs:features")
include("jobs:temporal-policy")
include("jobs:sla-timers")
include("jobs:iceberg-sink")
include("spikes")
