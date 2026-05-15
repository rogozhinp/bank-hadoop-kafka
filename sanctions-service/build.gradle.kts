plugins {
    java
    id("org.springframework.boot") version "3.4.0"
    id("io.spring.dependency-management") version "1.1.6"
}

dependencies {
    implementation(project(":shared"))

    implementation("org.springframework.boot:spring-boot-starter")
    // spring-boot-starter-web brings embedded Tomcat so /actuator/prometheus is
    // reachable over HTTP.
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.kafka:spring-kafka")
    implementation("io.confluent:kafka-avro-serializer:7.6.0") {
        exclude(group = "org.slf4j", module = "slf4j-log4j12")
    }

    implementation("org.springframework.boot:spring-boot-starter-actuator")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.kafka:spring-kafka-test")
}

// Coverage gate excludes: Spring entry-point and Kafka wiring (transactional
// producer factory + listener container factory + @KafkaListener delegate)
// are framework concerns better exercised by Testcontainers in SLC-26.
// ScreeningService carries the routing branch worth unit-testing in isolation.
val jacocoExcludes = listOf(
    "**/SanctionsApplication.class",
    "**/config/**",
    "**/screening/EnrichedTradeListener.class"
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
