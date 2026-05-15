plugins {
    java
    id("org.springframework.boot") version "3.4.0"
    id("io.spring.dependency-management") version "1.1.6"
}

dependencies {
    implementation(project(":shared"))

    implementation("org.springframework.boot:spring-boot-starter")
    // spring-boot-starter-web brings embedded Tomcat so /actuator/prometheus is
    // reachable over HTTP. Streams apps don't need a controller, but without a
    // servlet container the actuator endpoints are unreachable.
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.kafka:spring-kafka")
    implementation("org.apache.kafka:kafka-streams")

    implementation("io.confluent:kafka-streams-avro-serde:7.6.0") {
        exclude(group = "org.slf4j", module = "slf4j-log4j12")
    }
    implementation("io.confluent:kafka-avro-serializer:7.6.0") {
        exclude(group = "org.slf4j", module = "slf4j-log4j12")
    }

    // Observability: actuator/prometheus + Streams' built-in micrometer
    // registry binding (registered automatically when both are on the
    // classpath in Spring Boot 3.x).
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.apache.kafka:kafka-streams-test-utils")
    testImplementation("io.confluent:kafka-schema-registry-client:7.6.0") {
        exclude(group = "org.slf4j", module = "slf4j-log4j12")
    }
}

// Coverage gate excludes: Spring entry-point and pure config wiring carry no
// branch logic worth isolating; topology + Decimals util are exercised by
// TopologyTestDriver tests below the 80% bundle threshold.
val jacocoExcludes = listOf(
    "**/EnrichmentApplication.class",
    "**/config/**"
)

tasks.named<JacocoReport>("jacocoTestReport") {
    classDirectories.setFrom(
        files(classDirectories.files.map {
            fileTree(it) { exclude(jacocoExcludes) }
        })
    )
}

tasks.named<JacocoCoverageVerification>("jacocoTestCoverageVerification") {
    dependsOn(tasks.withType<Test>())
    classDirectories.setFrom(
        files(classDirectories.files.map {
            fileTree(it) { exclude(jacocoExcludes) }
        })
    )
    violationRules {
        rule {
            element = "BUNDLE"
            limit {
                counter = "INSTRUCTION"
                value = "COVEREDRATIO"
                minimum = "0.80".toBigDecimal()
            }
        }
    }
}

tasks.named("check") {
    dependsOn(tasks.named("jacocoTestCoverageVerification"))
}
