// Shared code for every PULSE Flink job: Avro contracts (generated from ../schemas/avro),
// registry-aware serde, watermark strategies, feature-definition loading and OpenTelemetry helpers.

// The SpecificRecord generator (src/avroCodegen) runs on avro-compiler alone. It is a build tool:
// its source set is never part of a job jar.
val avroCodegen: SourceSet by sourceSets.creating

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

    "avroCodegenImplementation"(libs.avro.compiler)
}

// Avro SpecificRecord generation. The list of *reader* schemas (one version per record) lives in
// schemas/avro/reader-schemas.txt so that several versions of a record never collide here.
val schemaRoot = rootProject.file("../schemas/avro")
val readerList = file("${schemaRoot}/reader-schemas.txt")
val generatedAvro = layout.buildDirectory.dir("generated/avro")

val generateAvro by tasks.registering(JavaExec::class) {
    description = "Generate Java classes from the reader Avro schemas (avro-compiler, strings as String)."
    inputs.dir(schemaRoot).optional()
    outputs.dir(generatedAvro)
    classpath = avroCodegen.runtimeClasspath
    mainClass.set("io.pulse.flink.codegen.AvroCodegen")
    onlyIf { readerList.exists() }
    doFirst {
        val files = readerList.readLines().map { it.trim() }.filter { it.isNotEmpty() && !it.startsWith("#") }
            .map { "${schemaRoot}/$it" }
        args = listOf(generatedAvro.get().asFile.absolutePath) + files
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
