plugins {
    `java-library`
}

dependencies {
    api(project(":controller-core"))
    api(project(":event-schemas"))

    api("io.micrometer:micrometer-core:1.13.4")
    api("io.micrometer:micrometer-registry-prometheus:1.13.4")

    // TimescaleDB / PostgreSQL persistence
    api("org.postgresql:postgresql:42.7.3")
    api("com.zaxxer:HikariCP:5.1.0")

    testImplementation(platform("org.junit:junit-bom:5.10.2"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testImplementation("org.testcontainers:testcontainers:1.20.4")
    testImplementation("org.testcontainers:junit-jupiter:1.20.4")
    testImplementation("org.testcontainers:postgresql:1.20.4")
}
