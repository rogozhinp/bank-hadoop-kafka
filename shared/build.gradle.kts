plugins {
    `java-library`
    id("com.github.davidmc24.gradle.plugin.avro") version "1.9.1"
}

dependencies {
    api("org.apache.avro:avro:1.11.4")
}

avro {
    isCreateSetters.set(false)
    isCreateOptionalGetters.set(false)
    isGettersReturnOptional.set(false)
    fieldVisibility.set("PRIVATE")
    stringType.set("String")
}

// Avro schemas live at the repo root /schemas/ so they read as cross-service contracts.
sourceSets {
    main {
        java.srcDirs("build/generated-main-avro-java")
    }
}

tasks.named("generateAvroJava", com.github.davidmc24.gradle.plugin.avro.GenerateAvroJavaTask::class) {
    source(rootProject.file("schemas"))
}

// :shared is only generated Avro classes, no business logic, no tests.
// Skip the coverage gate.
tasks.named<JacocoCoverageVerification>("jacocoTestCoverageVerification") {
    enabled = false
}

