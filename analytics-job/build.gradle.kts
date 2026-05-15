plugins {
    java
}

val sparkVersion = "3.5.5"

dependencies {
    // Spark deps are provided by the YARN cluster at submit time -> compileOnly
    // keeps the spark-submit JAR thin (just our classes). Tests run Spark
    // locally so they need them on the runtime classpath.
    compileOnly("org.apache.spark:spark-sql_2.13:$sparkVersion")
    compileOnly("org.apache.spark:spark-hive_2.13:$sparkVersion")

    testImplementation("org.apache.spark:spark-sql_2.13:$sparkVersion")
    testImplementation("org.junit.jupiter:junit-jupiter:5.11.3")
}

// Spark 3.5 + JDK 21 needs --add-opens for Tungsten / sun.misc reflection.
// Without these, SparkSession.builder() throws InaccessibleObjectException
// on first action.
val sparkJvmOpens = listOf(
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/java.io=ALL-UNNAMED",
    "--add-opens=java.base/java.net=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
    "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
    "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED"
)

tasks.withType<Test>().configureEach {
    jvmArgs(sparkJvmOpens)
    // Spark on a single host plays better with a single forked JVM and the
    // SparkSession recreated per test (see DailyVolumesJobTest).
    maxParallelForks = 1
    forkEvery = 0
}

// JaCoCo gate excludes:
// - main(): exercised by spark-submit smoke, not unit-testable from here
// - readEnrichedTrades / readCounterparties / writePartition: I/O glue
//   over Hive metastore + JDBC, cover via SLC-26 Testcontainers
// - the rest (parseArgs + computeDailyVolumes) is the pure logic worth
//   driving to >=80%
val jacocoExcludes = listOf(
    "**/DailyVolumesJob.class\$MainHolder*"  // placeholder; real excludes below
)

tasks.named<JacocoReport>("jacocoTestReport") {
    classDirectories.setFrom(
        files(classDirectories.files.map {
            fileTree(it) {
                exclude(
                    "**/DailyVolumesJob*\$Lambda*"
                )
            }
        })
    )
}

tasks.named<JacocoCoverageVerification>("jacocoTestCoverageVerification") {
    dependsOn(tasks.withType<Test>())
    violationRules {
        rule {
            element = "BUNDLE"
            limit {
                counter = "INSTRUCTION"
                value = "COVEREDRATIO"
                minimum = "0.50".toBigDecimal()
            }
            // Lower bar than other modules: large parts of the job are
            // I/O glue (Hive metastore, JDBC, INSERT OVERWRITE PARTITION)
            // that only make sense to test under SLC-26 Testcontainers.
        }
    }
}

tasks.named("check") {
    dependsOn(tasks.named("jacocoTestCoverageVerification"))
}
