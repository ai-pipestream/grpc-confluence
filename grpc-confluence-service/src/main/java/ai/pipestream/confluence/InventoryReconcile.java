package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.ConfluenceChange;
import tools.jackson.databind.JsonNode;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static ai.pipestream.confluence.ProtoTime.timestamp;

/**
 * Deletes by absence: lists the comments and attachments of the inventory window, asks the
 * inventory for its plan, confirms each absent item with a read and emits the deletes.
 */
final class InventoryReconcile extends CrawlerBase {

    private final ItemReread itemReread;

    InventoryReconcile(Shared shared, ItemReread itemReread) {
        super(shared);
        this.itemReread = itemReread;
    }

    /** Every resolution status of an inline comment, as the v2 listings name them. */
    private static final String INLINE_RESOLUTIONS = "resolved,open,dangling,reopened";

    /**
     * The deletes by absence of a pass that has listed everything it covers
     * and read its principals: asks the inventory for its plan, reads again
     * and sends as upserts at most {@code repairReads} listed items it does
     * not know, confirms at most {@code confirmReads} due items with a direct
     * read (others through their confirmed space, page or blog post), sends a
     * delete for each confirmed one, and only then applies the plan. Reads go
     * to the items read longest ago first. A due item or repair whose read
     * fails or that the budget does not reach waits for a later pass, logged
     * at WARN and counted on the pass. Nothing happens without an inventory.
     */
    void reconcile(ChangeSource source, String changeCursor)
            throws IOException, InterruptedException {
        ContentInventory.Pass running = passState.pass;
        if (running == null) {
            return;
        }
        running.finish();
        ContentInventory.Plan plan = passState.inventory.plan(running);
        if (passState.inventory.overLimit()) {
            LOG.log(System.Logger.Level.ERROR, "deletes by absence turned off for this change feed: "
                    + "it would track more than {0}={1} ids. No delete by absence is sent from now "
                    + "on; raise the limit (about 250 bytes of heap per id) and restart the "
                    + "server, or set {2}=off, and run a full Sync to reconcile the ledger and the "
                    + "outputs", ContentInventory.ENV_MAX_IDS,
                    String.valueOf(passState.inventory.settings().maxIds()), ContentInventory.ENV_ENABLED);
            passState.inventory.apply(plan, ContentInventory.Outcome.none());
            return;
        }
        ConfluenceClient.Usage usage = client.measure();
        Set<String> repaired = new HashSet<>();
        Set<String> read = new HashSet<>();
        List<ContentInventory.Candidate> deleted = new ArrayList<>();
        Set<String> existing = new HashSet<>();
        List<ContentInventory.Candidate> held = new ArrayList<>();
        int[] forbidden = {0};
        try {
            int budget = passState.inventory.settings().repairReads();
            for (ContentInventory.Repair repair : plan.repairs()) {
                if (read.size() >= budget) {
                    break;
                }
                read.add(repair.id());
                if (repair(repair, source, changeCursor)) {
                    repaired.add(repair.id());
                }
            }
            confirm(plan.candidates(), deleted, existing, held, read, forbidden);
        } finally {
            usage.close();
        }
        for (ContentInventory.Candidate gone : deleted) {
            sink.emit(ConfluenceChange.newBuilder()
                    .setChangeId(UUID.randomUUID().toString())
                    .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                    .setEntity(gone.identity().setIngestedAt(timestamp(Instant.now())))
                    .setCursor(changeCursor)
                    .setSource(source)
                    .setOccurredAt(timestamp(Instant.now()))
                    .build());
        }
        passState.inventory.apply(plan, new ContentInventory.Outcome(deleted, existing, held, repaired,
                read));
        int pendingRepairs = plan.repairs().size() - repaired.size();
        boolean warn = running.treeMisses() > 0 || !held.isEmpty() || pendingRepairs > 0;
        LOG.log(warn ? System.Logger.Level.WARNING : System.Logger.Level.INFO,
                "deletes by absence: {0} due, {1} deleted ({2} confirmed by a 403: the service user "
                        + "may not view them), {3} still exist, {4} kept for a later pass (their "
                        + "read failed or passed {5}={6}), {7} of {8} repairs done (the rest wait for "
                        + "a later pass, {9}={10}) ({11} requests); {12} tree listings or reads "
                        + "answered 404, so this pass checked no tree item it did not find when "
                        + "that is above 0",
                String.valueOf(plan.candidates().size()), String.valueOf(deleted.size()),
                String.valueOf(forbidden[0]), String.valueOf(existing.size()),
                String.valueOf(held.size()), ContentInventory.ENV_CONFIRM_READS,
                String.valueOf(passState.inventory.settings().confirmReads()),
                String.valueOf(repaired.size()), String.valueOf(plan.repairs().size()),
                ContentInventory.ENV_REPAIR_READS,
                String.valueOf(passState.inventory.settings().repairReads()),
                String.valueOf(usage.requests()), String.valueOf(running.treeMisses()));
    }

    /** What a direct read of a due item showed. */
    private enum Confirmed {
        /** 404, or a status outside current and archived. */
        GONE,
        /** 403: the service user may not view it, which reads as deleted. */
        FORBIDDEN,
        /** It exists. */
        EXISTS,
        /** The read failed; a later pass tries again. */
        FAILED
    }

    /**
     * Confirms due items, in the plan's order: a page, blog post or tree item
     * of a confirmed space and a comment or attachment of a confirmed page or
     * blog post need no read; every other item is read directly, at most
     * {@code confirmReads} times per pass. Each item ends in exactly one of
     * {@code deleted}, {@code existing} or {@code held}, except an item due
     * only through its container, which is left out when the container is
     * not confirmed. The ids read go to {@code read}; the 403 answers are
     * counted in {@code forbidden}.
     */
    private void confirm(List<ContentInventory.Candidate> candidates,
            List<ContentInventory.Candidate> deleted, Set<String> existing,
            List<ContentInventory.Candidate> held, Set<String> read, int[] forbidden)
            throws InterruptedException {
        Set<String> goneSpaces = new HashSet<>();
        Set<String> goneContainers = new HashSet<>();
        int reads = 0;
        for (ContentInventory.Candidate item : candidates) {
            boolean inherited = !item.container().isEmpty() && goneContainers.contains(item.container())
                    || item.kind() != ContentInventory.Kind.SPACE && item.container().isEmpty()
                            && goneSpaces.contains(item.spaceId());
            if (item.followsOnly() && !inherited) {
                continue;
            }
            Confirmed result;
            if (inherited) {
                result = Confirmed.GONE;
            } else if (reads >= passState.inventory.settings().confirmReads()) {
                held.add(item);
                continue;
            } else {
                reads++;
                read.add(item.id());
                result = read(item);
            }
            switch (result) {
                case GONE, FORBIDDEN -> {
                    if (result == Confirmed.FORBIDDEN) {
                        forbidden[0]++;
                    }
                    deleted.add(item);
                    if (item.kind() == ContentInventory.Kind.SPACE) {
                        goneSpaces.add(item.id());
                    } else if (item.kind() == ContentInventory.Kind.PAGE
                            || item.kind() == ContentInventory.Kind.BLOG_POST) {
                        goneContainers.add(item.id());
                    }
                }
                case EXISTS -> existing.add(item.id());
                case FAILED -> held.add(item);
            }
        }
    }

    /** The v2 route of one item of {@code kind}. */
    private static String itemPath(ContentInventory.Kind kind, String id) {
        return "/api/v2/" + switch (kind) {
            case SPACE -> "spaces";
            case PAGE -> "pages";
            case BLOG_POST -> "blogposts";
            case WHITEBOARD -> "whiteboards";
            case DATABASE -> "databases";
            case FOLDER -> "folders";
            case EMBED -> "embeds";
            case ATTACHMENT -> "attachments";
            case INLINE_COMMENT -> "inline-comments";
            case FOOTER_COMMENT -> "footer-comments";
        } + "/" + id;
    }

    /** One direct read of a due item. */
    private Confirmed read(ContentInventory.Candidate item) throws InterruptedException {
        try {
            String status = client.get(itemPath(item.kind(), item.id()), Map.of()).path("status")
                    .asString("current");
            return status.equals("current") || status.equals("archived") ? Confirmed.EXISTS
                    : Confirmed.GONE;
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() == 404) {
                return Confirmed.GONE;
            }
            if (e.status() == 403) {
                return Confirmed.FORBIDDEN;
            }
            LOG.log(System.Logger.Level.WARNING, "the read that confirms the delete of {0} {1} "
                    + "failed; the delete waits for a later pass: {2}", item.kind(), item.id(),
                    e.getMessage());
            return Confirmed.FAILED;
        } catch (IOException e) {
            LOG.log(System.Logger.Level.WARNING, "the read that confirms the delete of {0} {1} "
                    + "failed; the delete waits for a later pass: {2}", item.kind(), item.id(),
                    e.toString());
            return Confirmed.FAILED;
        }
    }

    /**
     * Reads one listed item the inventory does not know again and sends it
     * as an upsert. Whether the repair is done: true when it was sent, or
     * when the read answered 404 or 403 (deleted, or not viewable by the
     * service user, as a confirmed delete reads it), so that it is not sent;
     * false when the read failed, so a later pass tries again (logged at
     * WARN).
     */
    private boolean repair(ContentInventory.Repair repair, ChangeSource source, String cursor)
            throws InterruptedException {
        String id = repair.id();
        try {
            switch (repair.kind()) {
                case SPACE -> itemReread.rereadSpace(id, source, cursor);
                case PAGE -> itemReread.reread(false, id, source, cursor);
                case BLOG_POST -> itemReread.reread(true, id, source, cursor);
                case WHITEBOARD, DATABASE, FOLDER, EMBED ->
                        itemReread.rereadTreeItem(repair.kind().treeType(), id, source, cursor);
                case ATTACHMENT -> emit(entity(id).setAttachment(mapper.toAttachment(
                        client.get(itemPath(repair.kind(), id), Map.of()))).build(), source, cursor);
                case FOOTER_COMMENT, INLINE_COMMENT -> {
                    CommentKind kind = repair.kind() == ContentInventory.Kind.INLINE_COMMENT
                            ? CommentKind.COMMENT_KIND_INLINE : CommentKind.COMMENT_KIND_FOOTER;
                    emit(entity(id).setComment(mapper.toComment(client.get(itemPath(repair.kind(),
                            id), Map.of("body-format", config.bodyFormat())), kind)).build(),
                            source, cursor);
                }
            }
            return true;
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() == 404 || e.status() == 403) {
                LOG.log(System.Logger.Level.INFO, "{0} {1} is listed but its read answered {2}; "
                        + "it is not sent", repair.kind(), id, String.valueOf(e.status()));
                return true;
            }
            LOG.log(System.Logger.Level.WARNING, "the read that repairs {0} {1} failed; a later "
                    + "pass tries again: {2}", repair.kind(), id, e.getMessage());
            return false;
        } catch (IOException e) {
            LOG.log(System.Logger.Level.WARNING, "the read that repairs {0} {1} failed; a later "
                    + "pass tries again: {2}", repair.kind(), id, e.toString());
            return false;
        }
    }

    /**
     * Lists the root footer and inline comments (every resolution status)
     * and the attachments (ids only, no bodies) of each page or blog post of
     * the inventory's window, and only the inline comments of one the pass
     * crawled in full. A page or blog post that answers 404 went away
     * after the pass listed it and is left out; any other failure fails the
     * pass. Nothing happens without an inventory.
     */
    void listWindow() throws IOException, InterruptedException {
        ContentInventory.Pass running = passState.pass;
        if (running == null) {
            return;
        }
        List<ContentInventory.Container> window = running.window(Set.copyOf(fullyCrawled));
        AtomicReference<Throwable> failure = new AtomicReference<>();
        ConfluenceClient.Usage usage = client.measure();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (ContentInventory.Container container : window) {
                if (failure.get() != null) {
                    break;
                }
                submitWorker(executor, failure, () -> listContainer(running, container));
            }
            executor.shutdown();
            awaitTermination(executor);
        } finally {
            usage.close();
            LOG.log(System.Logger.Level.INFO, "delete window: {0} pages and blog posts had their "
                    + "comments and attachments listed; {1} requests, {2} answered 429, {3} ms "
                    + "waited for the request budget", String.valueOf(window.size()),
                    String.valueOf(usage.requests()), String.valueOf(usage.throttled()),
                    String.valueOf(usage.waited().toMillis()));
        }
        if (failure.get() != null) {
            rethrow(failure.get());
        }
    }

    /**
     * The comment and attachment listings of one page or blog post of the
     * window; only the inline comments of one the pass crawled in full.
     */
    private void listContainer(ContentInventory.Pass running, ContentInventory.Container container)
            throws IOException, InterruptedException {
        String path = "/api/v2/" + (container.blogPost() ? "blogposts" : "pages") + "/"
                + container.id();
        String limit = String.valueOf(config.pageSize());
        Map<String, List<String>> ids = new TreeMap<>();
        try {
            for (String route : container.inlineOnly() ? List.of("inline-comments")
                    : List.of("footer-comments", "inline-comments", "attachments")) {
                Map<String, String> query = route.equals("inline-comments")
                        ? Map.of("limit", limit, "resolution-status", INLINE_RESOLUTIONS)
                        : Map.of("limit", limit);
                List<String> listed = new ArrayList<>();
                for (JsonNode node : listAll(path + "/" + route, query)) {
                    String id = node.path("id").asString("");
                    if (id.isEmpty()) {
                        throw ConfluenceClient.MalformedResponseException.missing(
                                path + "/" + route, "id", node);
                    }
                    listed.add(id);
                }
                ids.put(route, listed);
            }
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() != 404) {
                throw e;
            }
            LOG.log(System.Logger.Level.INFO, "{0} answered 404 in the delete window; its "
                    + "comments and attachments are listed in a later pass", path);
            return;
        }
        running.children(container.id(), ids.getOrDefault("footer-comments", List.of()),
                ids.get("inline-comments"), ids.getOrDefault("attachments", List.of()),
                !container.inlineOnly(), true);
    }
}
