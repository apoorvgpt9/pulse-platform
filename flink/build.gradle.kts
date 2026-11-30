import net.ltgt.gradle.errorprone.errorprone

plugins {
    java
    alias(libs.plugins.spotless) apply false
    alias(libs.plugins.errorprone) apply false
    alias(libs.plugins.shadow) apply false
}

val catalog = extensions.getByType<VersionCatalogsExtension>().named("libs")

subprojects {
    apply(plugin = "java-library")
    apply(plugin = "com.diffplug.spotless")
    apply(plugin = "net.ltgt.errorprone")

    group = "io.pulse"
    version = "0.1.0"

    extensions.configure<JavaPluginExtension> {
        toolchain { languageVersion.set(JavaLanguageVersion.of(21)) }
    }

    dependencies {
        "errorprone"(catalog.findLibrary("errorprone-core").get())
        "testImplementation"(platform(catalog.findLibrary("junit-bom").get()))
        "testImplementation"("org.junit.jupiter:junit-jupiter")
        "testRuntimeOnly"("org.junit.platform:junit-platform-launcher")
        "testImplementation"(catalog.findLibrary("assertj").get())
    }

    tasks.withType<JavaCompile>().configureEach {
        options.encoding = "UTF-8"
        options.release.set(21)
        options.compilerArgs.addAll(listOf("-Xlint:all,-serial,-processing,-options,-this-escape", "-parameters"))
        options.errorprone {
            disableWarningsInGeneratedCode.set(true)
            excludedPaths.set(".*/build/generated/.*")
        }
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
        maxHeapSize = "1g"
        testLogging { events("failed"); exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL }
        systemProperty("pulse.repo.root", rootProject.projectDir.parentFile.absolutePath)
    }

    extensions.configure<com.diffplug.gradle.spotless.SpotlessExtension> {
        java {
            target("src/**/*.java")
            googleJavaFormat(catalog.findVersion("googleJavaFormat").get().requiredVersion)
            removeUnusedImports()
            trimTrailingWhitespace()
            endWithNewline()
        }
    }
}
