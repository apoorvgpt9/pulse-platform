// Shared code for every PULSE Flink job: Avro contracts (generated from ../schemas/avro),
// registry-aware serde, watermark strategies, feature-definition loading and OpenTelemetry helpers.
val avroTools: Configuration by configurations.creating

dependencies {
    compileOnlyApi(libs.flink.streaming.java)       // provided by the Flink cluster at runtime
    compileOnlyApi(libs.slf4j.api)
    api(libs.flink.connector.kafka)
    api(libs.flink.connector.base)           // the Kafka connector expects it from the job jar
    api(libs.flink.avro)
    api(libs.avro)
    api(libs.jackson.databind)
    api(libs.jackson.yaml)
    api(libs.otel.api)
    // spans per hop (Tracing): the JDK HTTP sender instead of OkHttp (no Kotlin runtime, no extra threads)
    implementation(libs.otel.sdk)
    implementation(libs.otel.exporter.otlp) {
        exclude(group = "io.opentelemetry", module = "opentelemetry-exporter-sender-okhttp")
    }
    implementation(libs.otel.exporter.sender.jdk)

    testImplementation(libs.flink.streaming.java)
    testImplementation(libs.flink.clients)
    testImplementation(libs.flink.test.utils)
    testRuntimeOnly(libs.log4j.slf4j.impl)
    testRuntimeOnly(libs.log4j.core)

    avroTools("org.apache.avro:avro-tools:${libs.versions.avro.get()}")
}

// Avro SpecificRecord generation. The list of *reader* schemas (one version per record) lives in
// schemas/avro/reader-schemas.txt so that several versions of a record never collide here.
val schemaRoot = rootProject.file("../schemas/avro")
val readerList = file("${schemaRoot}/reader-schemas.txt")
val generatedAvro = layout.buildDirectory.dir("generated/avro")

val generateAvro by tasks.registering(JavaExec::class) {
    description = "Generate Java classes from the reader Avro schemas."
    inputs.dir(schemaRoot).optional()
    outputs.dir(generatedAvro)
    classpath = avroTools
    mainClass.set("org.apache.avro.tool.Main")
    onlyIf { readerList.exists() }
    doFirst {
        val files = readerList.readLines().map { it.trim() }.filter { it.isNotEmpty() && !it.startsWith("#") }
            .map { "${schemaRoot}/$it" }
        args = listOf("compile", "-string", "schema") + files + listOf(generatedAvro.get().asFile.absolutePath)
    }
}

sourceSets["main"].java.srcDir(generatedAvro)

// The contracts travel inside every job jar: /avro/<topic>/vN.avsc (AvroCodec.bundled).
tasks.named<ProcessResources>("processResources") {
    from(schemaRoot) {
        include("**/*.avsc")
        into("avro")
    }
    // ... and so do the feature definitions (FeatureSet.bundled; ADR 0025)
    from(rootProject.file("../config/features")) {
        include("*.yaml")
        into("features")
    }
}
tasks.named("compileJava") { dependsOn(generateAvro) }
