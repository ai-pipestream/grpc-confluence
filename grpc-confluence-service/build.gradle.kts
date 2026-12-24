plugins {
    application
}

dependencies {
    implementation(project(":grpc-confluence-api"))
    implementation(libs.integration.api)
    implementation(libs.integration.server.support)
    implementation(libs.grpc.services)
    implementation(libs.jackson.databind)
    implementation(libs.opennlp.api)
    runtimeOnly(libs.log4j.core)

    testImplementation(libs.integration.catalog)
    testImplementation(libs.integration.entity)
    testImplementation(libs.integration.ledger)
    testImplementation(libs.integration.host)
    testImplementation(libs.integration.sinks)
    testImplementation(project(":grpc-confluence-output"))
    testImplementation(testFixtures(libs.integration.okf))
    testImplementation(testFixtures(libs.integration.server.support))
    testImplementation(project(":grpc-confluence-mcp"))
    testImplementation(libs.mcp.core)
    testImplementation(libs.grpc.inprocess)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.assertj)
    testRuntimeOnly(libs.junit.launcher)
}

application {
    mainClass = "ai.pipestream.confluence.ConfluenceServer"
}

// The live smoke, coverage and write tests hit the real workspace, so they never run
// in the default test task (and are assumption-gated on credentials as a second guard).
tasks.named<Test>("test") {
    // ConfluenceThroughCoreTest gives the OKF sink these rules.
    inputs.dir(project(":grpc-confluence-output").file("src/main/okf"))
    exclude("**/ConfluenceLiveSmokeIT.class")
    exclude("**/ConfluenceLiveCoverageIT.class")
    exclude("**/ConfluenceLiveWriteIT.class")
    exclude("**/ConfluenceLiveChangeIT.class")
    exclude("**/ConfluenceLiveAclIT.class")
    exclude("**/ConfluenceLiveAppPropertyIT.class")
    exclude("**/ConfluenceLiveThroughCoreIT.class")
    exclude("**/ConfluenceLiveCoreLimitsIT.class")
    exclude("**/ConfluenceLiveCoreWatchIT.class")
}

tasks.register<Test>("liveSmokeTest") {
    description = "One cheap read against the real Confluence workspace; needs CONFLUENCE_EMAIL + CONFLUENCE_API_TOKEN, skips otherwise"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter {
        includeTestsMatching("ai.pipestream.confluence.ConfluenceLiveSmokeIT")
    }
}

tasks.register<Test>("liveCoverageTest") {
    description = "Calls every ConfluenceService rpc against the real Confluence workspace and writes build/live-coverage.md; needs CONFLUENCE_EMAIL + CONFLUENCE_API_TOKEN, optional CONFLUENCE_SPACES, skips otherwise"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter {
        includeTestsMatching("ai.pipestream.confluence.ConfluenceLiveCoverageIT")
    }
    systemProperty("liveCoverage.report", layout.buildDirectory.file("live-coverage.md").get().asFile.path)
    // A live run is never up to date, and the report goes to stdout too.
    outputs.upToDateWhen { false }
    testLogging {
        showStandardStreams = true
    }
}

tasks.register<Test>("liveChangesTest") {
    description = "Runs the change feed against the real Confluence site and the Forge event queue, writes build/live-changes.md and records the exchanges under src/test/resources/recordings/confluence-changes; needs the live credentials, CONFLUENCE_LIVE_CHANGES=1, CONFLUENCE_FORGE_QUEUE_URL and CONFLUENCE_FORGE_QUEUE_SECRET, skips otherwise"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter {
        includeTestsMatching("ai.pipestream.confluence.ConfluenceLiveChangeIT")
    }
    systemProperty("liveChanges.report", layout.buildDirectory.file("live-changes.md").get().asFile.path)
    systemProperty("liveChanges.recordings", layout.projectDirectory.dir("src/test/resources/recordings/confluence-changes").asFile.path)
    outputs.upToDateWhen { false }
    testLogging {
        showStandardStreams = true
    }
}

tasks.register<Test>("liveWriteTest") {
    description = "Runs the write rpcs against the real Confluence workspace under a fresh parent page, writes build/live-write.md and records the exchanges under src/test/resources/recordings/confluence; needs the liveSmokeTest credentials and CONFLUENCE_LIVE_WRITE=1, optional CONFLUENCE_SPACE_KEY (default CLAUDEGRPC) and CONFLUENCE_LIVE_WRITE_ADMIN=1, skips otherwise"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter {
        includeTestsMatching("ai.pipestream.confluence.ConfluenceLiveWriteIT")
    }
    systemProperty("liveWrite.report", layout.buildDirectory.file("live-write.md").get().asFile.path)
    systemProperty("liveWrite.recordings", layout.projectDirectory.dir("src/test/resources/recordings/confluence").asFile.path)
    systemProperty("liveEditorPages.report", layout.buildDirectory.file("live-editor-pages.md").get().asFile.path)
    systemProperty("liveEditorPages.recordings", layout.projectDirectory.dir("src/test/resources/recordings/confluence-editor-pages").asFile.path)
    // A live run is never up to date, and the report goes to stdout too.
    outputs.upToDateWhen { false }
    testLogging {
        showStandardStreams = true
    }
}

tasks.register<Test>("liveAclTest") {
    description = "Runs the ACL read rpcs against the real Confluence workspace under a fresh restricted parent page, writes build/live-acl.md and records the exchanges under src/test/resources/recordings/confluence-acl; needs the liveSmokeTest credentials and CONFLUENCE_LIVE_ACL=1, optional CONFLUENCE_SPACE_KEY (default CLAUDEGRPC), skips otherwise"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter {
        includeTestsMatching("ai.pipestream.confluence.ConfluenceLiveAclIT")
    }
    systemProperty("liveAcl.report", layout.buildDirectory.file("live-acl.md").get().asFile.path)
    systemProperty("liveAcl.recordings", layout.projectDirectory.dir("src/test/resources/recordings/confluence-acl").asFile.path)
    outputs.upToDateWhen { false }
    testLogging {
        showStandardStreams = true
    }
}

tasks.register<Test>("liveAppPropertiesTest") {
    description = "Runs the app property rpcs against the real Confluence site through a deployed Forge app, writes build/live-app-properties.md and records the exchanges under src/test/resources/recordings/confluence-app-properties; needs the liveSmokeTest credentials plus CONFLUENCE_FORGE_APP_URL and CONFLUENCE_FORGE_APP_SECRET, skips otherwise"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter {
        includeTestsMatching("ai.pipestream.confluence.ConfluenceLiveAppPropertyIT")
    }
    systemProperty("liveAppProperties.report", layout.buildDirectory.file("live-app-properties.md").get().asFile.path)
    systemProperty("liveAppProperties.recordings", layout.projectDirectory.dir("src/test/resources/recordings/confluence-app-properties").asFile.path)
    // A live run is never up to date, and the report goes to stdout too.
    outputs.upToDateWhen { false }
    testLogging {
        showStandardStreams = true
    }
}

tasks.register<Test>("liveCoreTest") {
    description = "Runs two Extract passes of the live test space through a running stack of this connector, the core and its OKF sink, compares the bundle with the site and writes build/live-core.md; started by scripts/live-core.sh, skips without the live credentials and STACK_DIR"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter {
        includeTestsMatching("ai.pipestream.confluence.ConfluenceLiveThroughCoreIT")
    }
    systemProperty("liveCore.report", layout.buildDirectory.file("live-core.md").get().asFile.path)
    outputs.upToDateWhen { false }
}

tasks.register<Test>("liveCoreLimitsTest") {
    description = "Freezes a sink of a running stack and lowers the message limits of its containers while the live test space holds a page over 4 MiB, which the test writes and removes, and writes build/live-core-limits.md; started by scripts/live-core.sh --limits, skips without the live credentials and STACK_DIR"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter {
        includeTestsMatching("ai.pipestream.confluence.ConfluenceLiveCoreLimitsIT")
    }
    systemProperty("liveCore.report", layout.buildDirectory.file("live-core-limits.md").get().asFile.path)
    outputs.upToDateWhen { false }
}

tasks.register<Test>("liveCoreSweepTest") {
    description = "Runs a full pass over the live test space through a running stack that kills the core and then the connector inside the space, beside a hook that answers nothing, and writes build/live-core-sweep.md; read-only against the site; started by scripts/live-core.sh --sweep, skips without the live credentials and STACK_DIR"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter {
        includeTestsMatching("ai.pipestream.confluence.ConfluenceLiveCoreSweepIT")
    }
    systemProperty("liveCore.report", layout.buildDirectory.file("live-core-sweep.md").get().asFile.path)
    outputs.upToDateWhen { false }
}

tasks.register<Test>("liveCoreScaleTest") {
    description = "Seeds the live test space with thousands of pages and attachments (SCALE_PAGES, left on the site), runs a full pass, a pass from the cursors and a pass after edits through a running stack, and writes build/live-core-scale.md with timings and container use; started by scripts/live-core.sh --scale, skips without the live credentials and STACK_DIR"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter {
        includeTestsMatching("ai.pipestream.confluence.ConfluenceLiveCoreScaleIT")
    }
    systemProperty("liveCore.report", layout.buildDirectory.file("live-core-scale.md").get().asFile.path)
    outputs.upToDateWhen { false }
}

tasks.register<Test>("liveCoreWatchTest") {
    description = "Watches the live test space through a running stack, kills the connector in the first pass and holds back a bundle's archives, with a page the test writes and removes, and writes build/live-core-watch.md; started by scripts/live-core.sh --watch, skips without the live credentials and STACK_DIR"
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    filter {
        includeTestsMatching("ai.pipestream.confluence.ConfluenceLiveCoreWatchIT")
    }
    systemProperty("liveCore.report", layout.buildDirectory.file("live-core-watch.md").get().asFile.path)
    outputs.upToDateWhen { false }
}
