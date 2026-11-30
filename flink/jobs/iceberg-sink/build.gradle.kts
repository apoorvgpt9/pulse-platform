plugins {
    alias(libs.plugins.shadow)
}

dependencies {
    implementation(project(":common"))
    implementation(project(":jobs:features"))   // the backfill runs the same feature pipeline (ADR 0001 C1)
    implementation(libs.iceberg.flink.runtime)
    implementation(libs.iceberg.aws.bundle)
    compileOnly(libs.hadoop.client.api)      // provided: Flink loads org.apache.hadoop.* parent-first from lib/
    compileOnly(libs.hadoop.client.runtime)
    compileOnly(libs.flink.streaming.java)
    compileOnly(libs.flink.table.api.java.bridge)
    compileOnly(libs.flink.statebackend.rocksdb)
    compileOnly(libs.slf4j.api)

    testImplementation(libs.flink.streaming.java)
    testImplementation(libs.flink.clients)
    testImplementation(libs.flink.test.utils)
    testRuntimeOnly(libs.log4j.slf4j.impl)
    testRuntimeOnly(libs.log4j.core)
}

// the plain jar gets a classifier so it never overwrites the deployable (shadow) jar of the same name
tasks.jar { archiveClassifier.set("plain") }

tasks.shadowJar {
    archiveClassifier.set("")
    mergeServiceFiles()
    isZip64 = true
}
tasks.build { dependsOn(tasks.shadowJar) }
