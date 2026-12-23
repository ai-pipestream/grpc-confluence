package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.WatchRunResponse;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Two passes over the live test space through a running stack of containers: this connector, the platform's
 * core and its OKF sink. The bundle the sink wrote is compared with what the site itself returns. Read-only
 * against the site. Run with {@code scripts/live-core.sh}, which starts the stack; the report holds counts
 * and no names.
 */
class ConfluenceLiveThroughCoreIT {

    private static final Duration DELIVERY_PATIENCE = Duration.ofMinutes(10);
    /** Longer than the sink waits before it writes a bundle, and the core before it looks for due rows. */
    private static final Duration QUIET = Duration.ofSeconds(45);

    private LiveCoreStack stack;

    @Test
    void theBundleHoldsWhatTheSiteReturnsAndASecondPassDeliversNothing() throws Exception {
        stack = LiveCoreStack.open();
        assumeTrue(stack != null, "no live Confluence credentials or no running stack in the environment; skipping");
        try (LiveCoreStack open = stack) {
            open.connect();
            firstPass();
            Path bundle = open.bundle("bundles");
            compare(bundle);
            secondPass(bundle);
        }
    }

    /** Sweeps the space in full and waits until the sink has acknowledged every row. */
    private void firstPass() throws Exception {
        CoreOperator core = stack.core();
        List<WatchRunResponse> run = stack.pass("First pass", false);
        assertThat(LiveCoreStack.completed(run).getFull()).as("the first pass sweeps the space in full").isTrue();
        assertThat(spaceMarker(run).getCursor()).as("the marker of the space carries its cursor").isNotEmpty();

        long started = System.nanoTime();
        try {
            CoreOperator.eventually(DELIVERY_PATIENCE, () -> assertThat(core.rows()).isNotEmpty()
                    .allMatch(row -> row.getStatus() == AssetStatus.ASSET_STATUS_SYNCED));
        } finally {
            Map<String, Integer> statuses = new TreeMap<>();
            core.rows().forEach(row -> statuses.merge(row.getStatus().name().replace("ASSET_STATUS_", ""), 1,
                    Integer::sum));
            stack.report("Rows by status " + Duration.ofNanos(System.nanoTime() - started).toSeconds()
                    + " s after the pass: " + statuses);
            // A row of a space is an item of the test space, whose errors name no person.
            core.rows().stream().filter(row -> row.hasScope() && !row.getErrorMessage().isEmpty())
                    .map(row -> "Not delivered: " + row.getRef().getKind() + ": " + row.getErrorMessage())
                    .distinct().limit(20).forEach(stack::report);
        }
    }

    /** Every page and attachment the site lists is in the bundle, with the bytes the site returns for it. */
    private void compare(Path bundle) throws Exception {
        List<Asset> rows = stack.core().rows();
        ConfluenceMapper mapper = stack.mapper();
        Map<String, byte[]> expected = new TreeMap<>();
        List<Path> concepts = new ArrayList<>();
        List<String> pages = new ArrayList<>();
        List<String> attachments = new ArrayList<>();
        long attachmentBytes = 0;
        for (JsonNode node : stack.all("/api/v2/pages", Map.of("space-id", stack.space().getId(), "limit", "100",
                "body-format", "storage"))) {
            Page page = mapper.toPage(node);
            pages.add(page.getId());
            concepts.add(bundle.resolve("okf/pages/" + page.getId() + ".md"));
            String body = page.getBody().getStorage().getValue();
            if (!body.isBlank()) {
                expected.put(page.getWebUrl(), body.getBytes(StandardCharsets.UTF_8));
            }
            for (JsonNode listed : stack.all("/api/v2/pages/" + page.getId() + "/attachments",
                    Map.of("limit", "100"))) {
                Attachment attachment = mapper.toAttachment(listed);
                attachments.add(attachment.getId());
                concepts.add(bundle.resolve("okf/attachments/" + attachment.getId() + ".md"));
                try (InputStream content = stack.site().openAttachmentStream(attachment.getDownloadUrl()).body()) {
                    byte[] bytes = content.readAllBytes();
                    attachmentBytes += bytes.length;
                    expected.put(attachment.getDownloadUrl(), bytes);
                }
            }
        }
        stack.report("The site returns " + pages.size() + " pages and " + attachments.size() + " attachments of "
                + attachmentBytes + " bytes");
        assertThat(pages).as("the test space has pages").isNotEmpty();
        assertThat(attachments).as("the test space has an attachment on a page").isNotEmpty();
        assertThat(ids(rows, "page")).as("page rows").containsAll(pages);
        assertThat(ids(rows, "attachment")).as("attachment rows").containsAll(attachments);

        CoreOperator.eventually(DELIVERY_PATIENCE, () -> {
            assertThat(concepts).as("concept files").allMatch(Files::exists);
            Map<String, byte[]> archived = LiveCoreStack.archived(bundle);
            expected.forEach((uri, bytes) -> assertThat(archived.get(uri))
                    .as("the archived bytes of %s", uri).isEqualTo(bytes));
        });
        stack.report("The bundle holds each of them, and its archive the same bytes as the site");
    }

    /** Reads the space from its stored cursor: nothing changed, so no row and no file of the bundle does. */
    private void secondPass(Path bundle) throws Exception {
        CoreOperator core = stack.core();
        Map<String, String> rows = CoreOperator.versions(core.rows());
        Map<String, String> files = files(bundle);

        List<WatchRunResponse> run = stack.pass("Second pass", true);
        assertThat(LiveCoreStack.completed(run).getFull()).as("the second pass starts from the stored cursor").isFalse();
        assertThat(spaceMarker(run).getEnumeratedKindsList()).as("kinds the second pass listed in full").isEmpty();
        Thread.sleep(QUIET);

        Map<String, String> after = CoreOperator.versions(core.rows());
        long changed = after.entrySet().stream().filter(row -> !row.getValue().equals(rows.get(row.getKey()))).count();
        stack.report("Rows the second pass changed or delivered: " + changed + " of " + after.size());
        assertThat(changed).as("rows changed or delivered by the second pass").isZero();
        assertThat(after.keySet()).as("rows after the second pass").isEqualTo(rows.keySet());
        assertThat(files(bundle)).as("the files of the bundle").isEqualTo(files);
        stack.report("Files of the bundle, all unchanged by the second pass: " + files.size());
    }

    private static ScopeCompleted spaceMarker(List<WatchRunResponse> run) {
        List<ScopeCompleted> markers = run.stream().map(entry -> entry.getConnector().getScopeCompleted())
                .filter(ScopeCompleted::hasScope).toList();
        assertThat(markers).as("the pass covers one space").hasSize(1);
        return markers.getFirst();
    }

    private static List<String> ids(List<Asset> rows, String kind) {
        return rows.stream().filter(row -> row.getRef().getKind().equals(kind))
                .map(row -> row.getRef().getNativeId()).toList();
    }

    /** The SHA-256 and the time of the last change of every file of a bundle, by path. */
    private static Map<String, String> files(Path bundle) throws Exception {
        Map<String, String> files = new TreeMap<>();
        try (Stream<Path> tree = Files.walk(bundle)) {
            for (Path file : tree.filter(Files::isRegularFile).toList()) {
                files.put(bundle.relativize(file).toString(), HexFormat.of().formatHex(MessageDigest
                        .getInstance("SHA-256").digest(Files.readAllBytes(file)))
                        + " " + Files.getLastModifiedTime(file));
            }
        }
        return files;
    }
}
