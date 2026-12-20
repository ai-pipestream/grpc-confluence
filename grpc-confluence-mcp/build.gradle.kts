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
    testImplementation(libs.opennlp.api)
    testRuntimeOnly(libs.junit.launcher)
}

// `run` / `installDist` start the combined grpc-mcp server with this
// module's tools on the classpath (plus the core catalog, entity, ledger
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

// Release order of a version: its numeric segments, then the rank of its
// qualifier (pre-releases below the release, Maven's order: alpha, beta,
// milestone, rc, snapshot, release), then the qualifier's own number. So
// 4.37.0-RC1 < 4.37.0, 2.2.0-M2 < 2.2.0-RC1 and RC1 < RC3.
data class ReleaseOrder(val numbers: List<Int>, val rank: Int, val qualifierNumber: Int) : Comparable<ReleaseOrder> {
    override fun compareTo(other: ReleaseOrder): Int {
        for (i in 0 until maxOf(numbers.size, other.numbers.size)) {
            val c = numbers.getOrElse(i) { 0 }.compareTo(other.numbers.getOrElse(i) { 0 })
            if (c != 0) return c
        }
        if (rank != other.rank) return rank.compareTo(other.rank)
        return qualifierNumber.compareTo(other.qualifierNumber)
    }
}

fun releaseOrder(version: String): ReleaseOrder {
    // Leading dotted run of ASCII digits; a '.' belongs to it only when a digit follows.
    var end = 0
    while (end < version.length && version[end] in '0'..'9') {
        end++
        if (end + 1 < version.length && version[end] == '.' && version[end + 1] in '0'..'9') end++
    }
    if (end == 0) throw GradleException("$version is not a version this check can order")
    val numbers = version.substring(0, end).split('.').map { it.toInt() }
    val qualifier = version.substring(end).trimStart('-', '.').lowercase()
    val label = qualifier.takeWhile { it.isLetter() }
    val rank = when (label) {
        "alpha", "a" -> 1
        "beta", "b" -> 2
        "milestone", "m" -> 3
        "rc", "cr" -> 4
        "snapshot" -> 5
        else -> 6 // a release: no qualifier, or one such as "jre" or "final"
    }
    val qualifierNumber = qualifier.drop(label.length).trimStart('-', '.').takeWhile { it.isDigit() }
        .ifEmpty { "0" }.toInt()
    return ReleaseOrder(numbers, rank, qualifierNumber)
}

val checkCoreImageRuntime = tasks.register("checkCoreImageRuntime") {
    group = "verification"
    description = "Fails when grpc-mcp's runtime (the MCP image's lib/) is older than the protoc and grpc-java" +
            " generators or the mcp-core this build compiles against"
    val root = coreImageRuntime.flatMap { it.incoming.resolutionResult.rootComponent }
    val requirements = mapOf(
        "com.google.protobuf:protobuf-java" to libs.versions.protobuf.get(),
        "io.grpc:grpc-api" to libs.versions.grpc.get(),
        "io.modelcontextprotocol.sdk:mcp-core" to libs.versions.mcp.get(),
    )
    inputs.property("requirements", requirements)
    doLast {
        // The ordering this check relies on, checked before it is used.
        val older = listOf(
            "4.37.0-RC1" to "4.37.0", "2.2.0-M2" to "2.2.0-RC1", "2.2.0-RC1" to "2.2.0-RC3",
            "3.9.0-RC1" to "3.9.0", "1.86.0" to "1.86.1", "4.36.2" to "4.37.0", "1.9" to "1.10",
            "2.0.0-SNAPSHOT" to "2.0.0", "2.0.0-beta1" to "2.0.0-M1",
        )
        older.forEach { (a, b) ->
            check(releaseOrder(a) < releaseOrder(b)) { "release order: $a must be older than $b" }
        }
        listOf("4.36.2" to "4.36.2", "1.86" to "1.86.0", "33.8.0-jre" to "33.8.0").forEach { (a, b) ->
            check(releaseOrder(a).compareTo(releaseOrder(b)) == 0) { "release order: $a must equal $b" }
        }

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
        val problems = requirements.mapNotNull { (module, required) ->
            val runtime = resolved[module]
                ?: return@mapNotNull "$module is not on grpc-mcp's runtime classpath"
            if (releaseOrder(runtime) < releaseOrder(required)) {
                "grpc-mcp runs $module $runtime, older than the $required this build generates or compiles with"
            } else {
                logger.lifecycle("grpc-mcp runs $module $runtime (this build: $required)")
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
