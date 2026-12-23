package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ContentBody;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.StorageBody;
import ai.pipestream.confluence.v1.UpdatePageRequest;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.WriteOperation;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.time.Instant;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The pages one live run writes to the test space through the core. Each title names the run and the second it
 * started, so the run finds what it wrote, and only that, to remove it.
 */
final class LivePages {

    private final LiveCoreStack stack;
    private final String run = "pipestream-live-core-" + Instant.now().getEpochSecond();
    private final String spaceId;
    /** Every title the run asked the site to use. */
    private final Set<String> titles = new LinkedHashSet<>();

    /**
     * Prepares a run.
     *
     * @param stack the stack whose core writes the pages
     */
    LivePages(LiveCoreStack stack) throws IOException, InterruptedException {
        this.stack = stack;
        this.spaceId = stack.space().getId();
    }

    /** The name of the run, with which every title starts. */
    String run() {
        return run;
    }

    /** The test space. */
    EntityRef space() {
        return CoreOperator.ref(ConfluenceKinds.SPACE, spaceId);
    }

    /**
     * Creates a page.
     *
     * @param what the end of its title
     * @param body its body in storage format
     * @return the page
     */
    EntityRef create(String what, String body) {
        return stack.core().write(space(), WriteOperation.WRITE_OPERATION_CREATE, CreatePageRequest.newBuilder()
                .setTitle(title(what)).setBody(ContentBody.newBuilder().setStorage(StorageBody.newBuilder()
                        .setValue(body))).build()).getEntity();
    }

    /**
     * Gives a page another title.
     *
     * @param page the page
     * @param what the end of the title
     * @return the title
     */
    String retitle(EntityRef page, String what) {
        String title = title(what);
        stack.core().write(page, WriteOperation.WRITE_OPERATION_UPDATE,
                UpdatePageRequest.newBuilder().setTitle(title).build());
        return title;
    }

    /** A page with its body in storage format, as the site returns it. */
    Page read(EntityRef page) throws IOException, InterruptedException {
        return stack.mapper().toPage(stack.site().get("/api/v2/pages/" + page.getNativeId(),
                Map.of("body-format", "storage")));
    }

    /** Deletes the pages of the run for good, with what is on them. */
    void remove() throws IOException, InterruptedException {
        for (String id : written()) {
            stack.site().delete("/api/v2/pages/" + id, Map.of());
            stack.site().delete("/api/v2/pages/" + id, Map.of("purge", "true"));
        }
    }

    /** Removes what is left at the end of the run, and reports and checks that nothing is. */
    void removeAll() throws IOException, InterruptedException {
        remove();
        Set<String> left = written();
        stack.report("Pages of this run left on the site: " + left.size());
        assertThat(left).as("pages of this run left on the site").isEmpty();
    }

    private String title(String what) {
        String title = run + " " + what;
        titles.add(title);
        return title;
    }

    /** The ids of the pages on the site that carry a title of the run. */
    private Set<String> written() throws IOException, InterruptedException {
        Set<String> ids = new LinkedHashSet<>();
        for (String title : titles) {
            for (JsonNode page : stack.all("/api/v2/pages", Map.of("space-id", spaceId, "title", title))) {
                ids.add(page.path("id").asString());
            }
        }
        return ids;
    }
}
