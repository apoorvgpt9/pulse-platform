plugins {
    alias(libs.plugins.shadow)
}

dependencies {
    implementation(project(":common"))
    implementation(libs.tdigest)
    implementation(libs.valkey.java)
    compileOnly(libs.flink.streaming.java)
    compileOnly(libs.flink.statebackend.rocksdb)
    compileOnly(libs.slf4j.api)

    testImplementation(libs.flink.streaming.java)
    testImplementation(libs.flink.clients)
    testImplementation(libs.flink.statebackend.rocksdb)
    testImplementation(libs.flink.test.utils)
    testImplementation(variantOf(libs.flink.streaming.java) { classifier("tests") })
    testImplementation(variantOf(libs.flink.test.utils.junit) { classifier("") })
    testRuntimeOnly(libs.log4j.slf4j.impl)
    testRuntimeOnly(libs.log4j.core)
}

// the plain jar gets a classifier so it never overwrites the deployable (shadow) jar of the same name
tasks.jar { archiveClassifier.set("plain") }

tasks.shadowJar {
    archiveClassifier.set("")
    mergeServiceFiles()
}
tasks.build { dependsOn(tasks.shadowJar) }
