import org.gradle.api.artifacts.result.ResolvedComponentResult
import org.gradle.api.artifacts.result.ResolvedDependencyResult

plugins {
    `java-library`
    application
}

description = "Confluence MCP tools for the combined grpc-mcp server (McpToolProvider)"

dependencies {
    api(libs.integration.mcp)
    implementation(project(":grpc-confluence-api"))
    compileOnly(libs.tomcat.annotations)

    testImplementation(libs.mcp.core)
    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}

// `run` / `installDist` start the combined grpc-mcp server with this
// module's tools on the classpath (plus the core sync-table, connection,
// and app tools). Add other connectors' *-mcp jars for a wider endpoint.
application {
    mainClass = "ai.pipestream.mcp.McpServerMain"
}

// The documented deployment drops this module and grpc-confluence-api into
// grpc-integration's MCP image, whose lib/ holds grpc-mcp's own runtime and
// comes first on the classpath. Protobuf gencode checks its runtime when a
// message class loads and fails if the runtime is older (RuntimeVersion);
// grpc stubs need the grpc runtime they were generated for. So this build
// resolves grpc-mcp as the image does, without this build's dependencies
// and platforms, and fails when the image runtime is older than the
// generators used here.
val coreImageRuntimeDependencies = configurations.dependencyScope("coreImageRuntimeDependencies")
val coreImageRuntime = configurations.resolvable("coreImageRuntime") {
    extendsFrom(coreImageRuntimeDependencies.get())
    attributes {
        attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage.JAVA_RUNTIME))
        attribute(Category.CATEGORY_ATTRIBUTE, objects.named(Category.LIBRARY))
        attribute(LibraryElements.LIBRARY_ELEMENTS_ATTRIBUTE, objects.named(LibraryElements.JAR))
        attribute(Bundling.BUNDLING_ATTRIBUTE, objects.named(Bundling.EXTERNAL))
        attribute(TargetJvmEnvironment.TARGET_JVM_ENVIRONMENT_ATTRIBUTE, objects.named(TargetJvmEnvironment.STANDARD_JVM))
        attribute(TargetJvmVersion.TARGET_JVM_VERSION_ATTRIBUTE, 25)
    }
}
dependencies {
    add(coreImageRuntimeDependencies.name, libs.integration.mcp)
}

val checkCoreImageRuntime = tasks.register("checkCoreImageRuntime") {
    group = "verification"
    description = "Fails when grpc-mcp's runtime (the MCP image's lib/) is older than the protoc and grpc-java generators of this build"
    val root = coreImageRuntime.flatMap { it.incoming.resolutionResult.rootComponent }
    val generators = mapOf(
        "com.google.protobuf:protobuf-java" to libs.versions.protobuf.get(),
        "io.grpc:grpc-api" to libs.versions.grpc.get(),
    )
    inputs.property("generators", generators)
    doLast {
        val resolved = mutableMapOf<String, String>()
        val seen = mutableSetOf<ResolvedComponentResult>()
        val pending = ArrayDeque(listOf(root.get()))
        while (pending.isNotEmpty()) {
            val component = pending.removeFirst()
            if (!seen.add(component)) continue
            component.moduleVersion?.let { resolved["${it.group}:${it.name}"] = it.version }
            component.dependencies.filterIsInstance<ResolvedDependencyResult>()
                .forEach { pending.add(it.selected) }
        }
        fun parts(version: String) = version.substringBefore('-').split('.').map { it.toInt() }
        fun older(runtime: String, generator: String): Boolean {
            val r = parts(runtime)
            val g = parts(generator)
            for (i in 0 until maxOf(r.size, g.size)) {
                val a = r.getOrElse(i) { 0 }
                val b = g.getOrElse(i) { 0 }
                if (a != b) return a < b
            }
            return false
        }
        val problems = generators.mapNotNull { (module, generator) ->
            val runtime = resolved[module]
                ?: return@mapNotNull "$module is not on grpc-mcp's runtime classpath"
            if (older(runtime, generator)) {
                "grpc-mcp runs $module $runtime, older than the $generator this build generates code with"
            } else {
                logger.lifecycle("grpc-mcp runs $module $runtime (generator $generator)")
                null
            }
        }
        if (problems.isNotEmpty()) {
            throw GradleException(problems.joinToString(
                separator = "\n",
                postfix = "\nThe jars of this build cannot load in an MCP image built from that grpc-integration;" +
                        " move grpc-integration to these versions first.",
            ))
        }
    }
}

tasks.named("check") {
    dependsOn(checkCoreImageRuntime)
}
