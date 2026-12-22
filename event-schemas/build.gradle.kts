plugins {
    `java-library`
}

val avroTools by configurations.creating

dependencies {
    api(project(":controller-core"))
    api("org.apache.avro:avro:1.12.0")
    avroTools("org.apache.avro:avro-tools:1.12.0")

    testImplementation(platform("org.junit:junit-bom:5.10.2"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

val generatedAvroDir = layout.buildDirectory.dir("generated/sources/avro/java/main")

val generateAvro = tasks.register<JavaExec>("generateAvro") {
    group = "build"
    description = "Generates Java sources from Avro schema specifications"
    classpath = avroTools
    mainClass.set("org.apache.avro.tool.Main")

    val avroSchemaDir = file("src/main/avro")
    inputs.dir(avroSchemaDir)
    outputs.dir(generatedAvroDir)

    args(
        "compile",
        "schema",
        avroSchemaDir.absolutePath,
        generatedAvroDir.get().asFile.absolutePath
    )
}

sourceSets.main {
    java.srcDir(generateAvro)
}
