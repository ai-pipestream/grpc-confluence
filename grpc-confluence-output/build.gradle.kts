plugins {
    `java-library`
}

dependencies {
    api(project(":grpc-confluence-api"))
    api(libs.integration.okf)
    api(libs.integration.output.spi)
    api(libs.protobuf.java)

    testImplementation(testFixtures(libs.integration.okf))
    testImplementation(libs.integration.output.filesystem)
    testImplementation(libs.integration.sinks)
    testImplementation(libs.grpc.netty.shaded)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}

val okfPlugin = tasks.register<JavaExec>("okfPlugin") {
    description = "Writes the OKF sink plugin files (confluence.okf.txtpb and .okf.binpb) and compiles the rules."
    group = "build"
    val mapping = layout.projectDirectory.file("src/main/okf/confluence.okf.txtpb")
    val output = layout.buildDirectory.dir("okf")
    inputs.file(mapping)
    inputs.files(sourceSets.main.map { it.runtimeClasspath })
    outputs.dir(output)
    classpath = sourceSets.main.get().runtimeClasspath
    mainClass = "ai.pipestream.okf.OkfPluginWriter"
    argumentProviders.add(CommandLineArgumentProvider {
        listOf(mapping.asFile.absolutePath, "ai.pipestream.confluence.v1.ConfluenceEntity",
            output.get().asFile.absolutePath)
    })
}

tasks.assemble { dependsOn(okfPlugin) }
tasks.check { dependsOn(okfPlugin) }
