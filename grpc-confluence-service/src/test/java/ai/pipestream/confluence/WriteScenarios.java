package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Channel;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.Comparator;

/**
 * The write rpc steps: each write is made through the gRPC service and read
 * back through the read rpcs, and every step leaves one {@link Row}. The same
 * steps run against the real workspace and against a recording of it; only
 * the {@link Backend} differs.
 *
 * <p>This class runs the scenarios in order and cleans up. The steps live in classes by
 * subject over the state {@link WriteSteps} shares.</p>
 */
final class WriteScenarios extends WriteSteps {

    /** The scenario that deletes what the run created. */
    static final String CLEANUP = "cleanup";

    /** The scenario of the app property rpcs, which needs a Forge app. */
    static final String APP_PROPERTIES = "app-properties";

    /** The scenario that reads and writes back pages as the Confluence editor saves them. */
    static final String EDITOR_PAGES = "editor-pages";

    /** Which scenarios run. */
    private enum Suite { WRITES, APP_PROPERTIES, EDITOR_PAGES }

    /** One named group of steps. */
    record Scenario(String name, Runnable body) {
    }

    private final Suite suite;
    private final SpaceWriteSteps spaces;
    private final PageWriteSteps pages;
    private final EditorPageSteps editorPages;
    private final CommentWriteSteps comments;
    private final AttachmentWriteSteps attachments;
    private final ContentTreeWriteSteps contentTree;
    private final PermissionWriteSteps permissions;
    private final PeopleWriteSteps people;
    private final SiteWriteSteps site;
    private final ConversionWriteSteps conversions;
    private Space space;
    private Page parent;
    private Page adfPage;
    private Page page;

    WriteScenarios(Channel channel, Backend backend) {
        this(channel, backend, Suite.WRITES);
    }

    private WriteScenarios(Channel channel, Backend backend, Suite suite) {
        super(channel, backend);
        this.suite = suite;
        this.spaces = new SpaceWriteSteps(this);
        this.pages = new PageWriteSteps(this);
        this.editorPages = new EditorPageSteps(this);
        this.comments = new CommentWriteSteps(this);
        this.attachments = new AttachmentWriteSteps(this);
        this.contentTree = new ContentTreeWriteSteps(this);
        this.permissions = new PermissionWriteSteps(this);
        this.people = new PeopleWriteSteps(this);
        this.site = new SiteWriteSteps(this, spaces);
        this.conversions = new ConversionWriteSteps(this);
    }

    /** The suite of the app property rpcs alone; its service must reach a Forge app. */
    static WriteScenarios appProperties(Channel channel, Backend backend) {
        return new WriteScenarios(channel, backend, Suite.APP_PROPERTIES);
    }

    /** The scenario names of {@link #appProperties}, in the order they run. */
    static List<String> appPropertyNames() {
        return List.of(APP_PROPERTIES, CLEANUP);
    }

    /** The suite of the pages as the Confluence editor saves them. */
    static WriteScenarios editorPages(Channel channel, Backend backend) {
        return new WriteScenarios(channel, backend, Suite.EDITOR_PAGES);
    }

    /** The scenario names of {@link #editorPages}, in the order they run. */
    static List<String> editorPageNames() {
        return List.of("setup", EDITOR_PAGES, CLEANUP);
    }

    /** The scenario names, in the order they run; {@link #CLEANUP} is last. */
    static List<String> names() {
        return List.of("setup", "pages-adf", "page-lifecycle", "labels", "content-properties",
                "comments", "attachments", "permissions", "classification", "tasks-redaction",
                "space-properties", "blog-posts", "custom-content", "tree-nodes", "mutate",
                "delete-purge", "content-states", "versions", "attachment-properties", "page-tree",
                "people", "conversions", "tenant", CLEANUP);
    }

    /** The scenarios in the order of {@link #names()}; each one needs those before it. */
    List<Scenario> scenarios() {
        if (suite == Suite.APP_PROPERTIES) {
            return List.of(new Scenario(APP_PROPERTIES, site::appProperties),
                    new Scenario(CLEANUP, this::cleanUp));
        }
        if (suite == Suite.EDITOR_PAGES) {
            return List.of(new Scenario("setup", this::setup),
                    new Scenario(EDITOR_PAGES, () -> inRun(() -> editorPages.editorPages(space, parent))),
                    new Scenario(CLEANUP, this::cleanUp));
        }
        return List.of(
                new Scenario("setup", this::setup),
                new Scenario("pages-adf", () -> inRun(() -> adfPage = pages.pagesWithAdf(space, parent))),
                new Scenario("page-lifecycle", () -> inRun(() -> page = pages.pageLifecycle(space, parent))),
                new Scenario("labels", () -> onPage(() -> pages.labels(page), "AddLabels", "RemoveLabel")),
                new Scenario("content-properties", () -> onPage(() -> pages.contentProperties(page),
                        "CreateContentProperty", "UpdateContentProperty", "DeleteContentProperty")),
                new Scenario("comments", () -> onPage(() -> comments.comments(page),
                        "CreateFooterComment", "UpdateFooterComment", "DeleteFooterComment",
                        "CreateInlineComment", "UpdateInlineComment", "DeleteInlineComment")),
                new Scenario("attachments", () -> onPage(() -> attachments.attachments(page),
                        "UploadAttachment", "DeleteAttachment")),
                new Scenario("permissions", () -> onPage(() -> permissions.permissions(page, parent.getAuthorId()),
                        "AddContentPermissions", "SetContentPermissions", "DeleteContentPermissions",
                        "SetRestrictionState")),
                new Scenario("classification", () -> onPage(
                        () -> permissions.classification(page, space, backend.admin()),
                        "SetContentClassificationLevel", "ResetContentClassificationLevel",
                        "UpdateSpaceDefaultClassificationLevel",
                        "DeleteSpaceDefaultClassificationLevel")),
                new Scenario("tasks-redaction", () -> inRun(() -> pages.tasksAndRedaction(adfPage))),
                new Scenario("space-properties", () -> inRun(() -> spaces.spaceProperties(space))),
                new Scenario("blog-posts", () -> inRun(() -> pages.blogPosts(space))),
                new Scenario("custom-content", () -> inRun(() -> contentTree.customContent(space, parent))),
                new Scenario("tree-nodes", () -> inRun(() -> contentTree.treeNodes(space, parent))),
                new Scenario("mutate", () -> inRun(() -> pages.mutate(space, parent, page))),
                new Scenario("delete-purge", () -> inRun(() -> pages.deleteAndPurge(space, parent))),
                new Scenario("content-states", () -> inRun(() -> pages.contentStates(space, parent))),
                new Scenario("versions", () -> inRun(() -> pages.versions(space, parent))),
                new Scenario("attachment-properties", () -> onPage(() -> attachments.attachmentProperties(page),
                        "UpdateAttachmentProperties")),
                new Scenario("page-tree", () -> inRun(() -> contentTree.pageTree(space, parent))),
                new Scenario("people", () -> inRun(() -> people.people(space, parent))),
                new Scenario("conversions", () -> inRun(() -> conversions.conversions(space, parent))),
                new Scenario("tenant", () -> inRun(() -> {
                    site.tenantLevel(space, backend.admin());
                    skipAll("needs a Forge app; run by the app property suite", "SetAppProperty",
                            "DeleteAppProperty");
                    site.auditLog(parent, backend.admin());
                })),
                new Scenario(CLEANUP, this::cleanUp));
    }

    /** The rows so far, in the order the steps ran. */
    List<Row> rows() {
        return List.copyOf(rows);
    }

    /** What the run could not delete. */
    List<String> leftBehind() {
        return List.copyOf(leftBehind);
    }

    /** Runs {@code body} unless the parent page is missing. */
    private void inRun(Runnable body) {
        if (parent != null) {
            body.run();
        }
    }

    /** Runs {@code body} on the test page; without one the rpcs are SKIPPED. */
    private void onPage(Runnable body, String... rpcs) {
        if (parent == null) {
            return;
        }
        if (page == null) {
            skipAll("the test page could not be created", rpcs);
            return;
        }
        body.run();
    }

    private void setup() {
        step("CreatePage", "CreatePage (parent page, storage body)", () -> {
            Space found = stub().getSpace(GetSpaceRequest.newBuilder().setKey(backend.spaceKey())
                    .build()).getSpace();
            Page created = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(found.getId())
                    .setTitle(run).setBody(storage("<p>Parent of the live write run " + run + ".</p>"))
                    .build()).getPage();
            trackPage(created.getId());
            space = found;
            parent = created;
            return "page " + created.getId() + " in space " + found.getKey();
        });
    }

    /**
     * Deletes what the run created, then adds a row for every rpc that has
     * none, except those {@link ChangeScenarios} runs.
     */
    private void cleanUp() {
        for (int i = cleanups.size() - 1; i >= 0; i--) {
            try {
                cleanups.get(i).run();
            } catch (RuntimeException e) {
                leftBehind.add("a clean-up step failed: " + scrub(String.valueOf(e.getMessage())));
            }
        }
        if (!inTrash.isEmpty()) {
            goneOrInTrash.stream().filter(inTrash::add).forEach(what -> leftBehind.add(what
                    + " (in the trash if a step trashed it: this account's purges are refused)"));
        }
        if (suite != Suite.WRITES) {
            return;
        }
        Set<String> seen = new LinkedHashSet<>();
        rows.forEach(row -> seen.add(row.rpc()));
        for (String rpc : ConfluenceWriteRoutes.writeSuite()) {
            if (!seen.contains(rpc)) {
                rows.add(parent == null
                        ? new Row(rpc, rpc, "SKIPPED", "the parent page could not be created")
                        : new Row(rpc, rpc, "FAIL", "not exercised by this test"));
            }
        }
    }

    /** The run as a Markdown report, one table row per step. */
    String report(String host, Instant started) {
        StringBuilder md = new StringBuilder("# Confluence live write run\n\n");
        md.append("- Site: ").append(host).append(", space ").append(backend.spaceKey()).append('\n');
        md.append("- Parent page: ").append(run).append('\n');
        md.append("- Run: ").append(started).append(" (")
                .append(Duration.between(started, Instant.now()).toSeconds()).append(" s)\n");
        Map<String, Integer> outcomes = new TreeMap<>();
        rows.forEach(row -> outcomes.merge(row.outcome(), 1, Integer::sum));
        md.append("- Rows: ").append(rows.size()).append(", outcomes ").append(outcomes).append("\n\n");
        md.append("| rpc | step | outcome | detail |\n|---|---|---|---|\n");
        rows.stream().sorted(Comparator.comparing(Row::rpc)).forEach(row ->
                md.append("| ").append(row.rpc()).append(" | ").append(cell(row.label())).append(" | ")
                        .append(row.outcome().equals("FAIL") ? "**FAIL**" : row.outcome())
                        .append(" | ").append(cell(row.detail())).append(" |\n"));
        md.append("\n## Left behind\n\n");
        if (leftBehind.isEmpty()) {
            md.append("Nothing: everything the run created was deleted and purged.\n");
        } else {
            leftBehind.forEach(line -> md.append("- ").append(cell(scrub(line))).append('\n'));
        }
        return md.toString();
    }

    private static String cell(String text) {
        return text.replace("|", "\\|").replace('\n', ' ');
    }
}
