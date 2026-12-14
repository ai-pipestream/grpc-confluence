package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ArchivePagesRequest;
import ai.pipestream.confluence.v1.ArchivePagesResponse;
import ai.pipestream.confluence.v1.CopyPageHierarchyRequest;
import ai.pipestream.confluence.v1.CopyPageHierarchyResponse;
import ai.pipestream.confluence.v1.DeleteDatabaseRequest;
import ai.pipestream.confluence.v1.DeleteFolderRequest;
import ai.pipestream.confluence.v1.DeletePageRequest;
import ai.pipestream.confluence.v1.DeletePageTreeRequest;
import ai.pipestream.confluence.v1.DeletePageTreeResponse;
import ai.pipestream.confluence.v1.DeleteSpaceRequest;
import ai.pipestream.confluence.v1.DeleteSpaceResponse;
import ai.pipestream.confluence.v1.DeleteSmartLinkRequest;
import ai.pipestream.confluence.v1.DeleteWhiteboardRequest;
import ai.pipestream.confluence.v1.LongRunningTask;
import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import io.grpc.Status;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;

/**
 * What an action wrote in the content tree besides the item its request
 * names. The rpc of an action of {@link ConfluenceActions#TASKS} starts a
 * background task of Confluence and answers the task's id, so the action
 * reads the content tree the task will change before the rpc, waits for
 * the task to end and names the items the tree then shows as written. The
 * rpc of an action of {@link ConfluenceActions#PARENTS} deletes one item,
 * and Confluence moves or deletes what is under it: the action lists those
 * items before the rpc and reads them after it.
 */
final class ConfluenceTreeAction {

    private static final System.Logger LOG = System.getLogger(ConfluenceTreeAction.class.getName());

    /** The waits between the reads of a task; the last one repeats. */
    private static final List<Duration> POLLS =
            List.of(Duration.ofMillis(500), Duration.ofSeconds(1), Duration.ofSeconds(2));

    /** The waits for a tree that does not list every copy of an ended task yet; none passes the task's time. */
    private static final List<Duration> SETTLE = List.of(Duration.ofSeconds(1), Duration.ofSeconds(2),
            Duration.ofSeconds(2), Duration.ofSeconds(5), Duration.ofSeconds(5), Duration.ofSeconds(5),
            Duration.ofSeconds(10));

    /** The waits for an item that is still served under the item an rpc deleted. */
    private static final List<Duration> MOVES =
            List.of(Duration.ofMillis(300), Duration.ofSeconds(1), Duration.ofSeconds(2));

    /** The most levels Confluence lists below an item in one read. */
    private static final int DEPTH = 10;

    /**
     * One item of the content tree.
     *
     * @param kind the item's kind, as the connector platform names it
     * @param id the item's id
     * @param parentId the id of the item it is under; empty when Confluence names none
     * @param status the item's status, {@code current} or {@code archived}
     */
    record Node(String kind, String id, String parentId, String status) {
    }

    /**
     * What was read before the rpc ran.
     *
     * @param roots the items the request names: the top of a tree to
     *        delete, the pages to archive, the page a copy goes under, or
     *        the one item to delete
     * @param below every item under the roots, by its id
     * @param spaceId the id of the space the request deletes; empty when it deletes none
     */
    record Before(List<Node> roots, Map<String, Node> below, String spaceId) {

        /** A request that names nothing, which the rpc refuses. */
        static final Before NOTHING = new Before(List.of(), Map.of(), "");
    }

    private final ConfluenceClient client;
    private final int pageSize;
    private final Duration wait;

    /**
     * Creates the reader of one connection.
     *
     * @param client the connection's REST client
     * @param pageSize how many items one read of a tree asks for
     * @param wait how long a task may take to end; zero reads the task once
     */
    ConfluenceTreeAction(ConfluenceClient client, int pageSize, Duration wait) {
        this.client = client;
        this.pageSize = pageSize;
        this.wait = wait;
    }

    /**
     * Reads what an rpc will change, before the rpc runs.
     *
     * @param request the rpc's request
     * @param lookup the reads of the connection's site
     * @return the items the request names with what is under them, or the
     *         space it names; nothing under an item Confluence does not
     *         know that an rpc of {@link ConfluenceActions#PARENTS} names
     * @throws IOException when Confluence cannot be read (404 for a page a task's request names)
     * @throws InterruptedException when the calling thread is interrupted
     * @throws io.grpc.StatusRuntimeException NOT_FOUND for a space key Confluence does not know
     */
    Before before(Message request, ConfluenceActions.Lookup lookup) throws IOException, InterruptedException {
        return switch (request) {
            case DeletePageTreeRequest delete -> under(List.of(delete.getPageId()));
            case ArchivePagesRequest archive -> under(archive.getPageIdsList());
            case CopyPageHierarchyRequest copy -> under(List.of(copy.getDestinationPageId()));
            case DeleteSpaceRequest delete -> delete.getKey().isBlank() ? Before.NOTHING
                    : new Before(List.of(), Map.of(), lookup.spaceId(delete.getKey()));
            // A draft has nothing under it, and what was under a page in the trash moved when it went there.
            case DeletePageRequest delete -> delete.getDraft() || delete.getPurge() ? Before.NOTHING
                    : underOne("page", delete.getId());
            case DeleteFolderRequest delete -> underOne("folder", delete.getId());
            case DeleteWhiteboardRequest delete -> underOne("whiteboard", delete.getId());
            case DeleteDatabaseRequest delete -> underOne("database", delete.getId());
            case DeleteSmartLinkRequest delete -> underOne("smart_link", delete.getId());
            default -> throw new IllegalStateException("the content tree is not read for "
                    + request.getDescriptorForType().getName());
        };
    }

    /**
     * Names what the delete of one item did to the items under it: an item
     * that is gone was deleted, and so was what was under it; an item that
     * is there under another parent or with another status was changed,
     * and what is under it stays under it.
     *
     * @param rpc the rpc's name
     * @param before what {@link #before} read
     * @return the items under the deleted item that were deleted or changed
     * @throws IOException when Confluence cannot be read
     * @throws InterruptedException when the calling thread is interrupted
     */
    List<ConfluenceActions.Written> moved(String rpc, Before before) throws IOException, InterruptedException {
        if (before.roots().isEmpty() || before.below().isEmpty()) {
            return List.of();
        }
        List<ConfluenceActions.Written> written = new ArrayList<>();
        int read = 0;
        int waited = 0;
        List<String> gone = new ArrayList<>(List.of(before.roots().getFirst().id()));
        while (!gone.isEmpty()) {
            String parent = gone.removeFirst();
            for (Node was : before.below().values()) {
                if (!was.parentId().equals(parent)) {
                    continue;
                }
                read++;
                Node now = read(was);
                // Waits once for an item Confluence still serves under the deleted one.
                for (; now != null && now.parentId().equals(parent) && waited < MOVES.size(); waited++) {
                    Thread.sleep(MOVES.get(waited));
                    now = read(was);
                }
                if (now == null) {
                    written.add(new ConfluenceActions.Written(was.kind(), was.id(), true));
                    gone.add(was.id());
                } else if (!now.parentId().equals(was.parentId()) || !now.status().equals(was.status())) {
                    written.add(new ConfluenceActions.Written(was.kind(), was.id(), false));
                }
            }
        }
        LOG.log(System.Logger.Level.INFO, "{0}: {1} items were under the deleted item, {2} read again,"
                + " {3} deleted or changed", ConfluenceActions.id(rpc), before.below().size(), read,
                written.size());
        return List.copyOf(written);
    }

    /**
     * Waits for the task an rpc started and names what it wrote.
     *
     * @param rpc the rpc's name
     * @param request the rpc's request
     * @param result the rpc's response, which holds the task's id
     * @param before what {@link #before} read
     * @return the items the task deleted, changed or made
     * @throws IOException when Confluence cannot be read
     * @throws InterruptedException when the calling thread is interrupted
     * @throws io.grpc.StatusRuntimeException DEADLINE_EXCEEDED for a task
     *         that has not ended in time, ABORTED for one that ended with
     *         errors, CANCELLED when the caller went away
     */
    List<ConfluenceActions.Written> after(String rpc, Message request, Any result, Before before)
            throws IOException, InterruptedException {
        String action = ConfluenceActions.id(rpc);
        long started = System.nanoTime();
        LongRunningTask task = await(action, taskId(request, result), started);
        List<ConfluenceActions.Written> written = switch (request) {
            case DeleteSpaceRequest _ -> before.spaceId().isEmpty() ? List.<ConfluenceActions.Written>of()
                    : List.of(new ConfluenceActions.Written(ConfluenceKinds.SPACE, before.spaceId(), true));
            case CopyPageHierarchyRequest _ -> copies(action, task, before, started);
            default -> changed(before);
        };
        LOG.log(System.Logger.Level.INFO, "{0}: task {1} ended after {2} ms; {3} items were under what the"
                + " request names, {4} written", action, task.getId(),
                Duration.ofNanos(System.nanoTime() - started).toMillis(), before.below().size(), written.size());
        return written;
    }

    /** The named pages, each read, with everything under them. */
    private Before under(List<String> pageIds) throws IOException, InterruptedException {
        Map<String, Node> roots = new LinkedHashMap<>();
        for (String id : pageIds) {
            if (id.isBlank()) {
                return Before.NOTHING;
            }
            if (!roots.containsKey(id)) {
                JsonNode page = client.get("/api/v2/pages/" + id, Map.of());
                roots.put(id, new Node("page", id, page.path("parentId").asString(""),
                        page.path("status").asString("current")));
            }
        }
        if (roots.isEmpty()) {
            return Before.NOTHING;
        }
        Map<String, Node> below = new LinkedHashMap<>();
        for (Node root : roots.values()) {
            descend(root, below);
        }
        roots.keySet().forEach(below::remove);
        return new Before(List.copyOf(roots.values()), below, "");
    }

    /** One item, not read, with everything under it; nothing for an item Confluence does not know. */
    private Before underOne(String kind, String id) throws IOException, InterruptedException {
        if (id.isBlank()) {
            return Before.NOTHING;
        }
        Node root = new Node(kind, id, "", "current");
        Map<String, Node> below = new LinkedHashMap<>();
        try {
            descend(root, below);
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() != 404) {
                throw e;
            }
            return Before.NOTHING;
        }
        below.remove(id);
        return new Before(List.of(root), below, "");
    }

    /** Adds every item under one item, level by level as Confluence lists them. */
    private void descend(Node top, Map<String, Node> into) throws IOException, InterruptedException {
        String path = "/api/v2/" + segment(top.kind()) + "/" + top.id() + "/descendants";
        ConfluenceClient.CursorGuard guard = new ConfluenceClient.CursorGuard(path);
        List<Node> deepest = new ArrayList<>();
        String url = path;
        Map<String, String> query = Map.of("limit", String.valueOf(pageSize), "depth", String.valueOf(DEPTH));
        while (url != null) {
            ConfluenceClient.ResultPage page = client.getPage(url, query);
            for (JsonNode item : page.body().path("results")) {
                String kind = kind(item.path("type").asString(""));
                String id = item.path("id").asString("");
                if (kind.isEmpty() || id.isEmpty()) {
                    continue;
                }
                Node node = new Node(kind, id, item.path("parentId").asString(""),
                        item.path("status").asString("current"));
                if (into.putIfAbsent(id, node) == null && item.path("depth").asInt(0) >= DEPTH) {
                    deepest.add(node);
                }
            }
            url = guard.check(page.nextUrl());
            query = Map.of();
        }
        for (Node node : deepest) {
            descend(node, into);
        }
    }

    /**
     * Reads a task of Confluence until it has ended well.
     *
     * @param action what started the task, for messages
     * @param taskId the task's id
     * @throws IOException when Confluence cannot be read
     * @throws InterruptedException when the calling thread is interrupted
     * @throws io.grpc.StatusRuntimeException ABORTED for a task that ended with errors,
     *         DEADLINE_EXCEEDED for one that has not ended in time
     */
    void awaitTask(String action, String taskId) throws IOException, InterruptedException {
        await(action, taskId, System.nanoTime());
    }

    /** Reads a task until it has ended. */
    private LongRunningTask await(String action, String taskId, long started)
            throws IOException, InterruptedException {
        if (taskId.isBlank()) {
            throw Status.INTERNAL.withDescription("Confluence named no task for " + action
                    + ", so the action cannot tell when its writes are made").asRuntimeException();
        }
        for (int poll = 0;; poll++) {
            LongRunningTask task = ConfluenceMapper.toLongRunningTask(client.get("/rest/api/longtask/" + taskId));
            if (task.getFinished()) {
                if (!task.getSuccessful()) {
                    throw Status.ABORTED.withDescription("task " + taskId + " of " + action
                            + " ended with errors " + task.getErrorsList() + ": the next pass reads what it"
                            + " wrote before").asRuntimeException();
                }
                return task;
            }
            pause(POLLS.get(Math.min(poll, POLLS.size() - 1)), started, "task " + taskId + " of " + action
                    + " has not ended after " + wait.toSeconds() + " s (" + task.getPercentageComplete()
                    + "% done): it goes on in Confluence, the action sent no receipt and the next pass reads"
                    + " what it writes");
        }
    }

    /** Sleeps, unless the caller went away or the sleep would pass the time a task may take. */
    private void pause(Duration time, long started, String late) throws InterruptedException {
        if (io.grpc.Context.current().isCancelled()) {
            throw Status.CANCELLED.withDescription("the caller cancelled").asRuntimeException();
        }
        if (System.nanoTime() - started + time.toNanos() > wait.toNanos()) {
            throw Status.DEADLINE_EXCEEDED.withDescription(late).asRuntimeException();
        }
        Thread.sleep(time);
    }

    /**
     * What a task that deletes or archives did to the named pages and to
     * what was under them: an item that is gone was deleted, a named page
     * that is there was changed, and so was an item below with another
     * parent or status.
     */
    private List<ConfluenceActions.Written> changed(Before before) throws IOException, InterruptedException {
        List<ConfluenceActions.Written> written = new ArrayList<>();
        for (Node root : before.roots()) {
            written.add(new ConfluenceActions.Written(root.kind(), root.id(), read(root) == null));
        }
        for (Node was : before.below().values()) {
            Node now = read(was);
            if (now == null) {
                written.add(new ConfluenceActions.Written(was.kind(), was.id(), true));
            } else if (!now.parentId().equals(was.parentId()) || !now.status().equals(was.status())) {
                written.add(new ConfluenceActions.Written(was.kind(), was.id(), false));
            }
        }
        return List.copyOf(written);
    }

    /** The items under the page a copy went under that were not there before the rpc. */
    private List<ConfluenceActions.Written> copies(String action, LongRunningTask task, Before before, long started)
            throws IOException, InterruptedException {
        if (before.roots().isEmpty()) {
            return List.of();
        }
        int expected = task.getAdditionalDetails().getTotalPageNeedToCopy();
        for (int read = 0;; read++) {
            Map<String, Node> now = new LinkedHashMap<>();
            descend(before.roots().getFirst(), now);
            before.below().keySet().forEach(now::remove);
            boolean last = read == SETTLE.size()
                    || System.nanoTime() - started + SETTLE.get(read).toNanos() > wait.toNanos();
            if (now.size() >= Math.max(expected, 1) || last) {
                if (now.size() < expected) {
                    LOG.log(System.Logger.Level.WARNING, "{0}: task {1} named {2} pages to copy and the tree"
                            + " lists {3} new items; the next pass reads the others", action, task.getId(),
                            expected, now.size());
                }
                List<ConfluenceActions.Written> written = new ArrayList<>();
                now.values().forEach(node -> written.add(
                        new ConfluenceActions.Written(node.kind(), node.id(), false)));
                return List.copyOf(written);
            }
            if (io.grpc.Context.current().isCancelled()) {
                throw Status.CANCELLED.withDescription("the caller cancelled").asRuntimeException();
            }
            Thread.sleep(SETTLE.get(read));
        }
    }

    /** One item as it is now; null when it is gone (404, or a status a pass does not read). */
    private Node read(Node node) throws IOException, InterruptedException {
        try {
            JsonNode item = client.get("/api/v2/" + segment(node.kind()) + "/" + node.id(), Map.of());
            String status = item.path("status").asString("current");
            return status.equals("current") || status.equals("archived")
                    ? new Node(node.kind(), node.id(), item.path("parentId").asString(""), status) : null;
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() == 404) {
                return null;
            }
            throw e;
        }
    }

    /** The id of the task in the response of an rpc. */
    private static String taskId(Message request, Any result) {
        try {
            return switch (request) {
                case DeletePageTreeRequest _ -> result.unpack(DeletePageTreeResponse.class).getTaskId();
                case ArchivePagesRequest _ -> result.unpack(ArchivePagesResponse.class).getTaskId();
                case CopyPageHierarchyRequest _ -> result.unpack(CopyPageHierarchyResponse.class).getTaskId();
                case DeleteSpaceRequest _ -> result.unpack(DeleteSpaceResponse.class).getTaskId();
                default -> throw new IllegalStateException("no task is started by "
                        + request.getDescriptorForType().getName());
            };
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The platform's kind of a type of the content tree; empty for a type the connector has no kind for. */
    private static String kind(String type) {
        return ContentKind.ofWire(type).filter(kind -> kind == ContentKind.PAGE || kind.tree())
                .map(ContentKind::kind).orElse("");
    }

    /** The v2 route segment of a kind of the content tree. */
    private static String segment(String kind) {
        return ContentKind.ofKind(kind).filter(content -> content == ContentKind.PAGE || content.tree())
                .map(ContentKind::segment)
                .orElseThrow(() -> new IllegalArgumentException("not a kind of the content tree: " + kind));
    }
}
