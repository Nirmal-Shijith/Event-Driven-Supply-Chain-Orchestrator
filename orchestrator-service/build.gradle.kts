dependencies {
    implementation(project(":controller-core"))
    implementation(project(":event-schemas"))
    implementation(project(":telemetry-service"))
    implementation("org.apache.kafka:kafka-clients:3.8.0")

    testImplementation(platform("org.junit:junit-bom:5.10.2"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testImplementation("org.testcontainers:testcontainers:1.20.4")
    testImplementation("org.testcontainers:junit-jupiter:1.20.4")
    testImplementation("org.testcontainers:redpanda:1.20.4")
    testImplementation("org.testcontainers:postgresql:1.20.4")
}

tasks.test {
    jvmArgs("-Djdk.tracePinnedThreads=short", "-Xmx2g")
    forkEvery = 1L
}

tasks.register<JavaExec>("runLiveDemo") {
    group = "application"
    description = "Launches the Live Supply Chain Orchestrator Interactive Web Dashboard & Terminal Telemetry"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("org.orchestrator.engine.demo.LiveDemonstrationApp")
    jvmArgs("-Djdk.tracePinnedThreads=short")
    standardInput = System.`in`
}

tasks.register<JavaExec>("runBenchmark") {
    group = "benchmark"
    description = "Executes the 5,000-agent Portfolio Benchmark Reporter under step-shock and chaos conditions"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("org.orchestrator.engine.benchmark.BenchmarkReportGenerator")
    jvmArgs("-Djdk.tracePinnedThreads=short")
    systemProperties(System.getProperties().mapKeys { it.key.toString() })
    standardInput = System.`in`
}
