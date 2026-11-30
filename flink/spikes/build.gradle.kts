// Phase 0 spikes and micro-benchmarks. Not part of the product; kept so the measurements are reproducible.
plugins {
    alias(libs.plugins.shadow)
}

dependencies {
    implementation(project(":common"))
    implementation(libs.iceberg.flink.runtime)
    implementation(libs.iceberg.aws.bundle)
    implementation(libs.hadoop.client.api)
    implementation(libs.hadoop.client.runtime)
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
