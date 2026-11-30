// Phase 0 spikes and micro-benchmarks. Not part of the product; kept so the measurements are reproducible.
plugins {
    alias(libs.plugins.shadow)
}

dependencies {
    implementation(project(":common"))
    implementation(libs.iceberg.flink.runtime)
    implementation(libs.iceberg.aws.bundle)
    compileOnly(libs.hadoop.client.api)      // provided: Flink loads org.apache.hadoop.* parent-first from lib/
    compileOnly(libs.hadoop.client.runtime)
    compileOnly(libs.flink.streaming.java)
    compileOnly(libs.flink.table.api.java.bridge)
    compileOnly(libs.slf4j.api)
}

tasks.shadowJar {
    archiveClassifier.set("")
    mergeServiceFiles()
    isZip64 = true
}
tasks.build { dependsOn(tasks.shadowJar) }
