package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.DatabaseEntry;
import ai.pipestream.confluence.v1.DatabaseField;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ContentProperty;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.sync.v1.AclCompleteness;
import ai.pipestream.confluence.v1.Space;
import tools.jackson.databind.JsonNode;
import com.google.protobuf.Timestamp;
import java.io.IOException;
import java.util.ArrayList;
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

    private final SecurityCrawl securityCrawl;

    ContentCrawl(Shared shared, SecurityCrawl securityCrawl) {
        super(shared);
        this.securityCrawl = securityCrawl;
    }

    /**
     * Pages or blog posts of one space, newest-first when incremental, with
     * all sub-entities; when incremental, then the security re-read (and,
     * for pages, the tree revisit) of every item the first walk did not
     * crawl in full.
     */
    void crawlContent(Space space, String kind, ChangeSource source, Timestamp stopAt,
            String changeCursor, Map<String, Long> counts, Set<String> seenTree)
            throws IOException, InterruptedException {
        Map<String, String> query = new TreeMap<>();
        query.put("space-id", space.getId());
        query.put("limit", String.valueOf(config.pageSize()));
        query.put("body-format", config.bodyFormat());
        if (stopAt != null) {
            query.put("sort", "-modified-date");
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
                ResultPage resultPage = client.getPage(url, params);
                url = guard.check(resultPage.nextUrl());
                params = Map.of(); // the next URL already carries cursor and query
                for (JsonNode node : resultPage.body().path("results")) {
                    Timestamp modified = MapperSupport.timestamp(
                            node.path("version").path("createdAt").asString(""));
                    if (stopAt != null && modified != null && compare(modified, stopAt) <= 0) {
                        // Content at or older than the cursor: the sweep is done.
                        reachedCursor = true;
                        break;
                    }
                    crawled.add(node.path("id").asString(""));
                    fullyCrawled.add(node.path("id").asString(""));
                    observe(p -> p.listed(node.path("id").asString(""), !"page".equals(kind),
                            space.getId(), live(node)));
                    submitWorker(executor, failure, () -> walkItem(space.getId(), platformKind(kind),
                            node.path("id").asString(""), () -> {
                                if ("page".equals(kind)) {
                                    crawlPage(node, source, changeCursor, counts, seenTree, stopAt);
                                } else {
                                    crawlBlogPost(node, source, changeCursor, counts);
                                }
                            }));
                }
            }
            if (stopAt != null && failure.get() == null) {
                revisit(space, kind, segment, source, changeCursor, counts, seenTree, stopAt,
                        crawled, executor, failure);
            }
            executor.shutdown();
            awaitTermination(executor);
        }
        if (failure.get() != null) {
            rethrow(failure.get());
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
                observe(p -> p.listed(id, !"page".equals(kind), space.getId(), live(node)));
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
            CommentIds comments = crawlComments(false, page.getId(), source,
                    changeCursor, counts);
            List<String> attachments = crawlSubEntities("/api/v2/pages/" + page.getId(),
                    "page:" + page.getId(), source, changeCursor, counts);
            observe(p -> p.children(page.getId(), comments.footer(), comments.inline(), attachments));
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
            CommentIds comments = crawlComments(true, blogPost.getId(), source,
                    changeCursor, counts);
            List<String> attachments = crawlSubEntities("/api/v2/blogposts/" + blogPost.getId(),
                    "blogpost:" + blogPost.getId(), source, changeCursor, counts);
            observe(p -> p.children(blogPost.getId(), comments.footer(), comments.inline(),
                    attachments));
        });
    }

    /**
     * The ids of the comments one crawl of a page or blog post listed.
     *
     * @param footer the footer comments and their replies
     * @param inline the inline comments, with every resolution status, and their replies
     */
    record CommentIds(List<String> footer, List<String> inline) {
    }

    /**
     * Every footer and inline comment of one page or blog post, replies
     * included; their ids. A reply is listed without the id of the page or
     * blog post, which is set from {@code containerId}.
     */
    CommentIds crawlComments(boolean blogPost, String containerId, ChangeSource source,
            String changeCursor, Map<String, Long> counts)
            throws IOException, InterruptedException {
        CommentIds ids = new CommentIds(new ArrayList<>(), new ArrayList<>());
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
                (footer ? ids.footer() : ids.inline()).add(comment.getId());
            }
        }
        return ids;
    }

    /**
     * Attachments (metadata only), labels and content properties of one page or blog post;
     * the ids of the attachments. A label is shared by every item that carries it, so its record is keyed
     * {@code <owner>/label/<labelId>}: one record per (item, label) pair keeps the
     * association and the entity ids unique within a run.
     */
    List<String> crawlSubEntities(String contentPath, String owner, ChangeSource source,
            String changeCursor,
            Map<String, Long> counts) throws IOException, InterruptedException {
        int colon = owner.indexOf(':');
        return readWithin(origin().on(owner.substring(0, colon), owner.substring(colon + 1)),
                () -> readSubEntities(contentPath, owner, source, changeCursor, counts));
    }

    /** The reads and records of {@link #crawlSubEntities}. */
    private List<String> readSubEntities(String contentPath, String owner, ChangeSource source,
            String changeCursor,
            Map<String, Long> counts) throws IOException, InterruptedException {
        List<String> attachments = new ArrayList<>();
        for (JsonNode node : listAll(contentPath + "/attachments",
                Map.of("limit", String.valueOf(config.pageSize())))) {
            Attachment attachment = mapper.toAttachment(node);
            emit(entity(attachment.getId()).setAttachment(attachment).build(), source,
                    changeCursor);
            count(counts, "attachment");
            attachments.add(attachment.getId());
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
        return attachments;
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
            if (childSegment == null || childId.isEmpty() || !seenTree.add(type + ":" + childId)) {
                continue;
            }
            JsonNode node = getOptional("/api/v2/" + childSegment + "/" + childId, type);
            if (node == null) {
                // What hangs below the node was not walked.
                treeIncomplete();
                continue;
            }
            observe(p -> p.treeItem(childId, ContentInventory.Kind.ofTreeType(type), spaceId));
            Timestamp modified = MapperSupport.timestamp(
                    node.path("version").path("createdAt").asString(""));
            boolean changed = stopAt == null || modified == null || compare(modified, stopAt) > 0;
            // Smart Links have no restriction or permission routes.
            AclCompleteness security = "embed".equals(type)
                    ? AclCompleteness.ACL_COMPLETENESS_UNSPECIFIED
                    : securityCrawl.crawlSecurity(childSegment, type, childId, spaceId, source, changeCursor, counts);
            if (changed) {
                ConfluenceEntity.Builder entity = entity(childId).setSecurityCompleteness(security);
                switch (type) {
                    case "whiteboard" -> entity.setWhiteboard(mapper.toWhiteboard(node));
                    case "database" -> entity.setDatabase(mapper.toDatabase(node));
                    case "folder" -> entity.setFolder(mapper.toFolder(node));
                    default -> entity.setSmartLink(mapper.toSmartLink(node));
                }
                emit(entity.build(), source, changeCursor);
                count(counts, "embed".equals(type) ? "smart_link" : type);
                if ("database".equals(type)) {
                    crawlDatabaseData(childId, source, changeCursor, counts);
                }
            }
            crawlTreeChildren(childSegment, childId, spaceId, source, changeCursor, counts, seenTree,
                    stopAt);
        }
    }

    /** A listing or read of the tree below a content item was not served. */
    private void treeIncomplete() {
        observe(ContentInventory.Pass::treeIncomplete);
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
