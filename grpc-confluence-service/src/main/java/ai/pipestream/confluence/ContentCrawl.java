package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ContentProperty;
import ai.pipestream.confluence.v1.DatabaseEntry;
import ai.pipestream.confluence.v1.DatabaseField;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.integration.v1.AclCompleteness;
import com.google.protobuf.Timestamp;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static ai.pipestream.confluence.ProtoTime.timestamp;

/**
 * Walks the pages and blog posts of a space: each item with its comments, attachments, labels,
 * properties and security, and the non-page content tree under it.
 */
final class ContentCrawl extends CrawlerBase {

    /** The platform kinds of the non-page items of the tree. */
    static final Set<String> TREE_KINDS = Set.of("whiteboard", "database", "folder", "smart_link");

    /** The most ids one list request names. */
    private static final int IDS_PER_LIST = 100;

    private final SecurityCrawl securityCrawl;

    ContentCrawl(Shared shared, SecurityCrawl securityCrawl) {
        super(shared);
        this.securityCrawl = securityCrawl;
    }

    /**
     * Pages or blog posts of one space, newest-first when incremental, with
     * all sub-entities; when incremental, then the due unread items, and
     * the security re-read (and, for pages, the tree revisit) of every item
     * neither crawled in full.
     *
     * @param listing how far the full sweep got in the listing; null for an incremental pass
     * @throws SweepProgress.ExpiredException when Confluence does not take the cursor {@code listing} goes on from
     */
    void crawlContent(Space space, String kind, ChangeSource source, Timestamp stopAt,
            String changeCursor, Map<String, Long> counts, Set<String> seenTree, SweepProgress.Listing listing)
            throws IOException, InterruptedException {
        if (listing != null && listing.completed()) {
            return;
        }
        Map<String, String> query = new TreeMap<>();
        query.put("space-id", space.getId());
        query.put("limit", String.valueOf(config.pageSize()));
        query.put("body-format", config.bodyFormat());
        if (stopAt != null) {
            query.put("sort", "-modified-date");
        }
        String goesOn = listing == null ? "" : listing.cursor();
        if (!goesOn.isEmpty()) {
            query.put("cursor", goesOn);
        }
        String segment = "page".equals(kind) ? "pages" : "blogposts";
        String path = "/api/v2/" + segment;
        Set<String> crawled = ConcurrentHashMap.newKeySet();

        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            String url = path;
            Map<String, String> params = query;
            boolean reachedCursor = false;
            CursorGuard guard = new CursorGuard("GET /" + segment);
            while (url != null && !reachedCursor && failure.get() == null) {
                ResultPage resultPage = page(url, params, !goesOn.isEmpty() && url.equals(path));
                url = guard.check(resultPage.nextUrl());
                params = Map.of(); // the next URL already carries cursor and query
                SweepProgress.Batch batch = listing == null ? null
                        : listing.listed(resultPage.body().path("results").size(), url == null ? null
                                : CqlSearch.queryParam(url, "cursor"));
                for (JsonNode node : resultPage.body().path("results")) {
                    Timestamp modified = MapperSupport.timestamp(
                            node.path("version").path("createdAt").asString(""));
                    if (stopAt != null && modified != null && compare(modified, stopAt) <= 0) {
                        // Content at or older than the cursor: the sweep is done.
                        reachedCursor = true;
                        break;
                    }
                    String id = node.path("id").asString("");
                    crawled.add(id);
                    fullyCrawled.add(id);
                    // The tree below an item that could not be read may never have been walked.
                    boolean unread = passState.unread.take(
                            new Unread.Item(space.getId(), platformKind(kind), id));
                    submitWorker(executor, failure, () -> {
                        walkItem(space.getId(), platformKind(kind), id, () -> crawlItem(kind, node, source,
                                changeCursor, counts, seenTree, unread ? null : stopAt));
                        if (batch != null) {
                            batch.read();
                        }
                    });
                }
            }
            if (stopAt != null && failure.get() == null) {
                for (Unread.Item item : passState.unread.takeDue(space.getId(), Set.of(platformKind(kind)))) {
                    crawled.add(item.id());
                    fullyCrawled.add(item.id());
                    submitWorker(executor, failure, () -> walkItem(space.getId(), item.kind(), item.id(),
                            () -> crawlItem(kind, client.get(path + "/" + item.id(),
                                    Map.of("body-format", config.bodyFormat())), source, changeCursor, counts,
                                    seenTree, null)));
                }
                AccessListing access = passState.access.get(space.getId());
                if (access == null) {
                    revisit(space, kind, segment, source, changeCursor, counts, seenTree, stopAt,
                            crawled, executor, failure);
                } else {
                    // The tree is read by readChangedTree.
                    List<String> ids = access.changed("page".equals(kind) ? ContentKind.PAGE : ContentKind.BLOG_POST)
                            .stream().filter(crawled::add).toList();
                    for (int from = 0; from < ids.size() && failure.get() == null; from += IDS_PER_LIST) {
                        readChanged(space.getId(), kind, segment,
                                ids.subList(from, Math.min(ids.size(), from + IDS_PER_LIST)), source, changeCursor,
                                counts, executor, failure);
                    }
                }
            }
            executor.shutdown();
            awaitTermination(executor);
        }
        if (failure.get() != null) {
            rethrow(failure.get());
        }
    }

    /**
     * Reads the security data of pages or blog posts whose access may have changed, and the pages
     * themselves, in one request without what hangs on them: a move changes the parent and the
     * position of a page and not its version.
     */
    private void readChanged(String spaceId, String kind, String segment, List<String> ids, ChangeSource source,
            String changeCursor, Map<String, Long> counts, ExecutorService executor,
            AtomicReference<Throwable> failure) throws IOException, InterruptedException {
        Map<String, JsonNode> pages = new HashMap<>();
        if ("page".equals(kind)) {
            for (JsonNode node : listAll("/api/v2/pages", Map.of("id", String.join(",", ids), "limit",
                    String.valueOf(IDS_PER_LIST), "body-format", config.bodyFormat()))) {
                pages.put(node.path("id").asString(""), node);
            }
        }
        for (String id : ids) {
            submitWorker(executor, failure, () -> walkItem(spaceId, platformKind(kind), id, () -> {
                AclCompleteness security = securityCrawl.crawlSecurity(segment, kind, id, spaceId, source,
                        changeCursor, counts);
                if (pages.containsKey(id)) {
                    Page page = mapper.toPage(pages.get(id));
                    within(ChangeSink.Origin.ofSpace(page.getSpaceId()), () -> emit(entity(id).setPage(page)
                            .setSecurityCompleteness(security).build(), source, changeCursor));
                    count(counts, "page");
                }
            }));
        }
    }

    /** A page of a listing; {@code goesOn} when its cursor is one of an earlier pass, which may have expired. */
    private ResultPage page(String url, Map<String, String> params, boolean goesOn)
            throws IOException, InterruptedException {
        try {
            return client.getPage(url, params);
        } catch (ConfluenceApiException e) {
            if (goesOn && (e.status() == 400 || e.status() == 404 || e.status() == 410)) {
                throw new SweepProgress.ExpiredException(e);
            }
            throw e;
        }
    }

    /**
     * The incremental security re-read: a metadata-only walk of the
     * space's pages or blog posts (no {@code body-format}, so no bodies);
     * every item not crawled in full this run gets its restriction state and
     * permissions re-read, and every page its non-page tree revisited.
     */
    private void revisit(Space space, String kind, String segment, ChangeSource source,
            String changeCursor, Map<String, Long> counts, Set<String> seenTree, Timestamp stopAt,
            Set<String> crawled, ExecutorService executor, AtomicReference<Throwable> failure)
            throws IOException, InterruptedException {
        Map<String, String> query = new TreeMap<>();
        query.put("space-id", space.getId());
        query.put("limit", String.valueOf(config.pageSize()));
        String url = "/api/v2/" + segment;
        Map<String, String> params = query;
        CursorGuard guard = new CursorGuard("GET /" + segment + " (security re-read)");
        while (url != null && failure.get() == null) {
            ResultPage resultPage = client.getPage(url, params);
            url = guard.check(resultPage.nextUrl());
            params = Map.of();
            for (JsonNode node : resultPage.body().path("results")) {
                String id = node.path("id").asString("");
                if (id.isEmpty() || !crawled.add(id)) {
                    continue; // already crawled in full this run
                }
                submitWorker(executor, failure, () -> walkItem(space.getId(), platformKind(kind), id, () -> {
                    securityCrawl.crawlSecurity(segment, kind, id, space.getId(), source, changeCursor, counts);
                    if ("page".equals(kind)) {
                        crawlTreeChildren("pages", id, space.getId(), source, changeCursor,
                                counts, seenTree, stopAt);
                    }
                }));
            }
        }
    }

    /** The platform's kind of a crawled kind: {@code page}, or {@code blog_post} for {@code blogpost}. */
    private static String platformKind(String kind) {
        return "page".equals(kind) ? "page" : "blog_post";
    }

    /** Reads one page or blog post of a listing, or of a read by id, with all that hangs on it. */
    private void crawlItem(String kind, JsonNode node, ChangeSource source, String changeCursor,
            Map<String, Long> counts, Set<String> seenTree, Timestamp stopAt)
            throws IOException, InterruptedException {
        if ("page".equals(kind)) {
            crawlPage(node, source, changeCursor, counts, seenTree, stopAt);
        } else {
            crawlBlogPost(node, source, changeCursor, counts);
        }
    }

    private void crawlPage(JsonNode node, ChangeSource source, String changeCursor,
            Map<String, Long> counts, Set<String> seenTree, Timestamp stopAt)
            throws IOException, InterruptedException {
        Page page = mapper.toPage(node);
        within(ChangeSink.Origin.ofSpace(page.getSpaceId()), () -> {
            AclCompleteness security = securityCrawl.crawlSecurity("pages", "page", page.getId(),
                    page.getSpaceId(), source, changeCursor, counts);
            emit(entity(page.getId()).setPage(page).setSecurityCompleteness(security).build(), source,
                    changeCursor);
            count(counts, "page");
            crawlComments(false, page.getId(), source, changeCursor, counts);
            crawlSubEntities("/api/v2/pages/" + page.getId(),
                    "page:" + page.getId(), source, changeCursor, counts);
            crawlTreeChildren("pages", page.getId(), page.getSpaceId(), source, changeCursor, counts,
                    seenTree, stopAt);
        });
    }

    void crawlBlogPost(JsonNode node, ChangeSource source, String changeCursor,
            Map<String, Long> counts) throws IOException, InterruptedException {
        BlogPost blogPost = mapper.toBlogPost(node);
        within(ChangeSink.Origin.ofSpace(blogPost.getSpaceId()), () -> {
            AclCompleteness security = securityCrawl.crawlSecurity("blogposts", "blogpost", blogPost.getId(),
                    blogPost.getSpaceId(), source, changeCursor, counts);
            emit(entity(blogPost.getId()).setBlogPost(blogPost).setSecurityCompleteness(security)
                    .build(), source, changeCursor);
            count(counts, "blogpost");
            crawlComments(true, blogPost.getId(), source, changeCursor, counts);
            crawlSubEntities("/api/v2/blogposts/" + blogPost.getId(),
                    "blogpost:" + blogPost.getId(), source, changeCursor, counts);
        });
    }

    /**
     * Every footer and inline comment of one page or blog post, replies
     * included. A reply is listed without the id of the page or blog post,
     * which is set from {@code containerId}.
     */
    void crawlComments(boolean blogPost, String containerId, ChangeSource source,
            String changeCursor, Map<String, Long> counts)
            throws IOException, InterruptedException {
        String contentPath = "/api/v2/" + (blogPost ? "blogposts/" : "pages/") + containerId;
        Map<String, String> query = Map.of("body-format", config.bodyFormat(),
                "limit", String.valueOf(config.pageSize()));
        for (boolean footer : new boolean[] {true, false}) {
            CommentKind kind = footer ? CommentKind.COMMENT_KIND_FOOTER : CommentKind.COMMENT_KIND_INLINE;
            for (JsonNode node : listComments(contentPath, footer, query)) {
                Comment.Builder comment = mapper.toComment(node, kind).toBuilder();
                if (blogPost) {
                    comment.setBlogPostId(containerId);
                } else {
                    comment.setPageId(containerId);
                }
                emit(entity(comment.getId()).setComment(comment).build(), source, changeCursor);
                count(counts, "comment");
            }
        }
    }

    /**
     * Attachments (metadata only), labels and content properties of one page or blog post.
     * A label is shared by every item that carries it, so its record is keyed
     * {@code <owner>/label/<labelId>}: one record per (item, label) pair keeps the
     * association and the entity ids unique within a run.
     */
    void crawlSubEntities(String contentPath, String owner, ChangeSource source,
            String changeCursor,
            Map<String, Long> counts) throws IOException, InterruptedException {
        int colon = owner.indexOf(':');
        within(origin().on(owner.substring(0, colon), owner.substring(colon + 1)),
                () -> readSubEntities(contentPath, owner, source, changeCursor, counts));
    }

    /** The reads and records of {@link #crawlSubEntities}. */
    private void readSubEntities(String contentPath, String owner, ChangeSource source,
            String changeCursor,
            Map<String, Long> counts) throws IOException, InterruptedException {
        for (JsonNode node : listAll(contentPath + "/attachments",
                Map.of("limit", String.valueOf(config.pageSize())))) {
            Attachment attachment = mapper.toAttachment(node);
            emit(entity(attachment.getId()).setAttachment(attachment).build(), source,
                    changeCursor);
            count(counts, "attachment");
        }
        for (JsonNode node : listAll(contentPath + "/labels",
                Map.of("limit", String.valueOf(config.pageSize())))) {
            Label label = ContentMetadataMapper.toLabel(node);
            emit(entity(owner + "/label/" + label.getId()).setLabel(label).build(), source, changeCursor);
            count(counts, "label");
        }
        for (JsonNode node : listAll(contentPath + "/properties",
                Map.of("limit", String.valueOf(config.pageSize())))) {
            ContentProperty property = ContentMetadataMapper.toContentProperty(node);
            emit(entity(property.getId()).setContentProperty(property).build(), source,
                    changeCursor);
            count(counts, "content_property");
        }
    }

    /**
     * The non-page direct children of a tree node: each whiteboard,
     * database, folder or Smart Link is read, given its security data,
     * emitted (with its {@link AclCompleteness}) and, for databases,
     * its fields and entries, then descended into. Pages are skipped: the
     * space's page list already crawls them. When {@code stopAt} is set
     * (incremental), a node whose version is not newer than it is not
     * re-emitted and its database data is not re-read, but its security
     * data is and its children are still visited.
     */
    private void crawlTreeChildren(String segment, String id, String spaceId, ChangeSource source,
            String changeCursor, Map<String, Long> counts, Set<String> seenTree, Timestamp stopAt)
            throws IOException, InterruptedException {
        within(ChangeSink.Origin.ofSpace(spaceId), () -> readTreeChildren(segment, id, spaceId, source,
                changeCursor, counts, seenTree, stopAt));
    }

    /** The reads and records of {@link #crawlTreeChildren}. */
    private void readTreeChildren(String segment, String id, String spaceId, ChangeSource source,
            String changeCursor, Map<String, Long> counts, Set<String> seenTree, Timestamp stopAt)
            throws IOException, InterruptedException {
        for (JsonNode child : listAllOptional("/api/v2/" + segment + "/" + id + "/direct-children",
                Map.of("limit", String.valueOf(config.pageSize())), "direct children",
                this::treeIncomplete)) {
            String type = child.path("type").asString("");
            String childId = child.path("id").asString("");
            // Pages are crawled from the space list.
            String childSegment = ContentKind.ofWire(type).filter(ContentKind::tree).map(ContentKind::segment)
                    .orElse(null);
            if (childSegment == null || childId.isEmpty() || !seenTree.add(treeKey(type, childId))) {
                continue;
            }
            walkItem(spaceId, "embed".equals(type) ? "smart_link" : type, childId,
                    () -> readTreeChild(type, childSegment, childId, spaceId, source, changeCursor, counts,
                            seenTree, stopAt));
        }
    }

    /** What {@code seenTree} holds for an item of the tree. */
    private static String treeKey(String type, String id) {
        return type + ":" + id;
    }

    /** What {@code seenTree} holds for an unread item of the tree. */
    static String treeKey(Unread.Item item) {
        return treeKey(treeType(item.kind()), item.id());
    }

    /** The type of an item of the tree as the API names it. */
    private static String treeType(String platformKind) {
        return "smart_link".equals(platformKind) ? "embed" : platformKind;
    }

    /**
     * Reads the whiteboards, databases, folders and Smart Links of a space of an incremental pass
     * that the access listing shows as changed, each as the walk of the tree does.
     */
    void readChangedTree(String spaceId, ChangeSource source, Timestamp stopAt, String changeCursor,
            Map<String, Long> counts, Set<String> seenTree) throws IOException, InterruptedException {
        AccessListing access = passState.access.get(spaceId);
        if (stopAt == null || access == null) {
            return;
        }
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (ContentKind kind : ContentKind.values()) {
                for (String id : kind.tree() ? access.changed(kind) : List.<String>of()) {
                    if (seenTree.add(treeKey(kind.wire(), id))) {
                        submitWorker(executor, failure, () -> walkItem(spaceId, kind.kind(), id,
                                () -> within(ChangeSink.Origin.ofSpace(spaceId), () -> readTreeChild(kind.wire(),
                                        kind.segment(), id, spaceId, source, changeCursor, counts, seenTree,
                                        stopAt))));
                    }
                }
            }
            executor.shutdown();
            awaitTermination(executor);
        }
        if (failure.get() != null) {
            rethrow(failure.get());
        }
    }

    /**
     * Reads the due unread whiteboards, databases, folders and Smart Links of a space by id, each
     * with the whole tree below it.
     */
    void readUnreadTree(String spaceId, ChangeSource source, String changeCursor, Map<String, Long> counts,
            Set<String> seenTree) throws IOException, InterruptedException {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (Unread.Item item : passState.unread.takeDue(spaceId, TREE_KINDS)) {
                String type = treeType(item.kind());
                String segment = ContentKind.ofWire(type).orElseThrow().segment();
                submitWorker(executor, failure, () -> walkItem(spaceId, item.kind(), item.id(), () -> {
                    JsonNode node = client.get("/api/v2/" + segment + "/" + item.id());
                    String now = node.path("spaceId").asString(spaceId);
                    within(ChangeSink.Origin.ofSpace(now), () -> crawlTreeItem(type, segment, item.id(), node, now,
                            source, changeCursor, counts, seenTree, null));
                }));
            }
            executor.shutdown();
            awaitTermination(executor);
        }
        if (failure.get() != null) {
            rethrow(failure.get());
        }
    }

    /**
     * Reads, emits and descends into one non-page child of the tree. A
     * failure of its read that belongs to the child alone is handed to the
     * sink by the caller.
     */
    private void readTreeChild(String type, String childSegment, String childId, String spaceId,
            ChangeSource source, String changeCursor, Map<String, Long> counts, Set<String> seenTree,
            Timestamp stopAt) throws IOException, InterruptedException {
        JsonNode node = getOptional("/api/v2/" + childSegment + "/" + childId, type);
        if (node == null) {
            // What hangs below the node was not walked.
            treeIncomplete();
            return;
        }
        crawlTreeItem(type, childSegment, childId, node, spaceId, source, changeCursor, counts, seenTree, stopAt);
    }

    /** Emits one item of the tree with its security data, and descends into it. */
    private void crawlTreeItem(String type, String segment, String id, JsonNode node, String spaceId,
            ChangeSource source, String changeCursor, Map<String, Long> counts, Set<String> seenTree,
            Timestamp stopAt) throws IOException, InterruptedException {
        Timestamp modified = MapperSupport.timestamp(
                node.path("version").path("createdAt").asString(""));
        boolean changed = stopAt == null || modified == null || compare(modified, stopAt) > 0;
        // An item the access listing names may have moved, which gives it no new version.
        boolean listed = passState.access.containsKey(spaceId);
        // Smart Links have no restriction or permission routes.
        AclCompleteness security = "embed".equals(type)
                ? AclCompleteness.ACL_COMPLETENESS_UNSPECIFIED
                : securityCrawl.crawlSecurity(segment, type, id, spaceId, source, changeCursor, counts);
        if (changed || listed) {
            ConfluenceEntity.Builder entity = entity(id).setSecurityCompleteness(security);
            switch (type) {
                case "whiteboard" -> entity.setWhiteboard(mapper.toWhiteboard(node));
                case "database" -> entity.setDatabase(mapper.toDatabase(node));
                case "folder" -> entity.setFolder(mapper.toFolder(node));
                default -> entity.setSmartLink(mapper.toSmartLink(node));
            }
            emit(entity.build(), source, changeCursor);
            count(counts, "embed".equals(type) ? "smart_link" : type);
            if (changed && "database".equals(type)) {
                crawlDatabaseData(id, source, changeCursor, counts);
            }
        }
        crawlTreeChildren(segment, id, spaceId, source, changeCursor, counts, seenTree,
                stopAt);
    }

    /** A listing or read of the tree below a content item was not served. */
    private void treeIncomplete() {
        sink.skipped(origin(), ChangeSink.Gap.TREE);
    }

    /** The field definitions and entries of one database (experimental upstream). */
    private void crawlDatabaseData(String databaseId, ChangeSource source, String changeCursor,
            Map<String, Long> counts) throws IOException, InterruptedException {
        String path = "/api/v2/databases/" + databaseId;
        String owner = "database:" + databaseId;
        Map<String, String> limit = Map.of("limit", String.valueOf(config.pageSize()));
        Runnable skipped = () -> sink.skipped(origin(), ChangeSink.Gap.DATABASE_DATA);
        for (JsonNode node : listAllOptional(path + "/fields", limit, "database fields", skipped)) {
            DatabaseField field = DatabaseDataMapper.toDatabaseField(node);
            emit(entity(owner + "/field/" + field.getId()).setDatabaseFieldDefinition(field).build(),
                    source, changeCursor);
            count(counts, "database_field");
        }
        for (JsonNode node : listAllOptional(path + "/entries", limit, "database entries", skipped)) {
            DatabaseEntry entry = DatabaseDataMapper.toDatabaseEntry(node);
            emit(entity(owner + "/entry/" + entry.getId()).setDatabaseEntry(entry).build(),
                    source, changeCursor);
            count(counts, "database_entry");
        }
    }
}
