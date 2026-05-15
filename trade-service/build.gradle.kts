plugins {
    java
    id("org.springframework.boot") version "3.4.0"
    id("io.spring.dependency-management") version "1.1.6"
}

dependencies {
    implementation(project(":shared"))

    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-data-jpa")
    implementation("org.springframework.boot:spring-boot-starter-validation")

    implementation("org.springframework.kafka:spring-kafka")
    implementation("io.confluent:kafka-avro-serializer:7.6.0") {
        exclude(group = "org.slf4j", module = "slf4j-log4j12")
    }

    implementation("org.mapstruct:mapstruct:1.6.3")
    annotationProcessor("org.mapstruct:mapstruct-processor:1.6.3")
    testAnnotationProcessor("org.mapstruct:mapstruct-processor:1.6.3")

    implementation("org.liquibase:liquibase-core")
    runtimeOnly("org.postgresql:postgresql")

    // SLC-22: HBase client for the counterparty profile hot-path lookup.
    // hbase-client transitively pulls hadoop-common (~50 MB of deps); the
    // explicit slf4j-log4j12 exclusion stops it from binding a second
    // logger backend alongside Spring Boot's logback.
    implementation("org.apache.hbase:hbase-client:2.5.5") {
        exclude(group = "org.slf4j", module = "slf4j-log4j12")
        exclude(group = "log4j", module = "log4j")
    }

    // Observability: actuator/prometheus -> Prometheus scrape; micrometer
    // bindings cover JVM, Kafka client, JDBC, web request metrics.
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
}

// JaCoCo coverage gate: at least 80% of executable instructions in trade-service
// business code must be covered. Excluded paths either carry no logic worth
// testing in isolation (entities, DTO records, Spring config wiring, app entry-
// point, MapStruct-generated impl) or are framework concerns covered by
// MockMvc / @SpringBootTest in higher-level slices.
//
// `excludes` on a BUNDLE-level violation rule does not filter classes from the
// total — only `element = "CLASS"` rules do. Filter via classDirectories so the
// same class set drives both the HTML/XML report and the verification gate.
val jacocoExcludes = listOf(
    "**/TradeServiceApplication.class",
    "**/api/**",
    "**/config/**",
    "**/domain/**",
    "**/dto/**",
    "**/exception/**",
    "**/mapper/*MapperImpl.class",
    // SLC-22: pure HBase I/O glue is exercised by integration tests under
    // SLC-26 (Testcontainers); RowKeys + CounterpartyLookupService stay in
    // the bundle and carry the routing logic worth unit-testing here.
    "**/hbase/HBaseConfig.class",
    "**/hbase/HBaseProperties.class",
    "**/hbase/HBaseAccessException.class",
    "**/hbase/CounterpartyHBaseRepository.class"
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
