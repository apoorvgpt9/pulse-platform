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

    testImplementation(libs.flink.streaming.java)
    testImplementation(libs.flink.clients)
    testImplementation(libs.flink.test.utils)
    testRuntimeOnly(libs.log4j.slf4j.impl)
    testRuntimeOnly(libs.log4j.core)
}

tasks.shadowJar {
    archiveClassifier.set("")
    mergeServiceFiles()
    isZip64 = true
}
tasks.build { dependsOn(tasks.shadowJar) }
