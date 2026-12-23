package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ContentProperty;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceProperty;
import ai.pipestream.integration.v1.AclCompleteness;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Reads one item again by id and emits it: a page, blog post, space, tree item, comment,
 * attachment, access record or label.
 */
final class ItemReread extends CrawlerBase {

    private final ContentCrawl contentCrawl;
    private final PrincipalCrawl principalCrawl;
    private final SecurityCrawl securityCrawl;

    ItemReread(Shared shared, ContentCrawl contentCrawl, PrincipalCrawl principalCrawl, SecurityCrawl securityCrawl) {
        super(shared);
        this.contentCrawl = contentCrawl;
        this.principalCrawl = principalCrawl;
        this.securityCrawl = securityCrawl;
    }

    /**
     * Re-reads one page or blog post with its security data, comments,
     * attachments, labels and content properties, emitting each record with
     * {@code source} and {@code cursor}.
     *
     * @param blogPost true for a blog post, false for a page
     * @param id the content id
     * @param source the change source to stamp
     * @param cursor the cursor to stamp
     * @throws IOException if a REST call fails (404 when the content is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public void reread(boolean blogPost, String id, ChangeSource source, String cursor)
            throws IOException, InterruptedException {
        String segment = blogPost ? "blogposts" : "pages";
        JsonNode node = client.get("/api/v2/" + segment + "/" + id,
                Map.of("body-format", config.bodyFormat()));
        Map<String, Long> counts = new HashMap<>();
        if (blogPost) {
            contentCrawl.crawlBlogPost(node, source, cursor, counts);
        } else {
            Page page = mapper.toPage(node);
            within(ChangeSink.Origin.ofSpace(page.getSpaceId()), () -> {
                AclCompleteness security = securityCrawl.crawlSecurity("pages", "page", page.getId(),
                        page.getSpaceId(), source, cursor, counts);
                emit(entity(page.getId()).setPage(page).setSecurityCompleteness(security).build(),
                        source, cursor);
                contentCrawl.crawlComments(false, page.getId(), source, cursor, counts);
                contentCrawl.crawlSubEntities("/api/v2/pages/" + page.getId(),
                        "page:" + page.getId(), source, cursor, counts);
            });
        }
    }

    /**
     * Re-reads one space and its permission and role assignments, without its content.
     *
     * @param id the space id
     * @param source the change source to stamp
     * @param cursor the cursor to stamp
     * @throws IOException if a REST call fails (404 when the space is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public void rereadSpace(String id, ChangeSource source, String cursor)
            throws IOException, InterruptedException {
        Space space = mapper.toSpace(client.get("/api/v2/spaces/" + id, Map.of()));
        AclCompleteness security = securityCrawl.crawlSpaceSecurity(space, source, cursor,
                new HashMap<>());
        emit(entity(space.getId()).setSpace(space).setSecurityCompleteness(security).build(),
                source, cursor);
    }

    /**
     * Reads one space, page, blog post, comment, attachment, whiteboard,
     * database, folder or Smart Link the way a pass reads it and emits its
     * record, after the security records of an item that has its own, and
     * nothing of what hangs on it. Also one label or property of a page or
     * blog post, one property of a space, one access control record of
     * the item or space its id starts with, and one user, group or member
     * of a group.
     *
     * @param kind the kind, as the connector platform names it
     * @param id the item's id; for a label {@code <owner>/label/<id>} and
     *        for a property {@code <owner>/property/<id>}, the owner as
     *        {@code page:<id>}, {@code blogpost:<id>} or {@code space:<id>};
     *        for a member of a group {@code group:<group id>/member/<account id>}
     * @throws IOException if a REST call fails (404 when the item is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     * @throws IllegalArgumentException for a kind that is not read by id
     */
    void readOne(String kind, String id) throws IOException, InterruptedException {
        ChangeSource source = ChangeSource.CHANGE_SOURCE_CRAWL;
        String cursor = UUID.randomUUID().toString();
        Map<String, Long> counts = new HashMap<>();
        switch (kind) {
            case "space" -> {
                Space space = mapper.toSpace(client.get("/api/v2/spaces/" + id,
                        Map.of("description-format", "view")));
                AclCompleteness security = securityCrawl.crawlSpaceSecurity(space, source, cursor, counts);
                emit(entity(space.getId()).setSpace(space).setSecurityCompleteness(security).build(),
                        source, cursor);
            }
            case "page" -> {
                Page page = mapper.toPage(client.get("/api/v2/pages/" + id,
                        Map.of("body-format", config.bodyFormat())));
                within(ChangeSink.Origin.ofSpace(page.getSpaceId()), () -> {
                    AclCompleteness security = securityCrawl.crawlSecurity("pages", "page", page.getId(),
                            page.getSpaceId(), source, cursor, counts);
                    emit(entity(page.getId()).setPage(page).setSecurityCompleteness(security).build(),
                            source, cursor);
                });
            }
            case "blog_post" -> {
                BlogPost blogPost = mapper.toBlogPost(client.get("/api/v2/blogposts/" + id,
                        Map.of("body-format", config.bodyFormat())));
                within(ChangeSink.Origin.ofSpace(blogPost.getSpaceId()), () -> {
                    AclCompleteness security = securityCrawl.crawlSecurity("blogposts", "blogpost", blogPost.getId(),
                            blogPost.getSpaceId(), source, cursor, counts);
                    emit(entity(blogPost.getId()).setBlogPost(blogPost).setSecurityCompleteness(security)
                            .build(), source, cursor);
                });
            }
            case "comment" -> {
                Comment comment = readComment(id);
                within(ChangeSink.Origin.ofSpace(spaceOf(comment.getPageId(), comment.getBlogPostId(),
                        comment.getAttachmentId(), comment.getCustomContentId())),
                        () -> emit(entity(comment.getId()).setComment(comment).build(), source, cursor));
            }
            case "attachment" -> {
                Attachment attachment = mapper.toAttachment(client.get("/api/v2/attachments/" + id, Map.of()));
                within(ChangeSink.Origin.ofSpace(spaceOf(attachment.getPageId(), attachment.getBlogPostId(), "",
                        attachment.getCustomContentId())),
                        () -> emit(entity(attachment.getId()).setAttachment(attachment).build(), source, cursor));
            }
            case "whiteboard", "database", "folder" -> rereadTreeItem(kind, id, source, cursor);
            case "smart_link" -> rereadTreeItem("embed", id, source, cursor);
            case "label" -> readLabel(kind, id, source, cursor);
            case "content_property" -> readContentProperty(kind, id, source, cursor);
            case "space_property" -> readSpaceProperty(kind, id, source, cursor);
            case "content_permission", "restriction_state", "access_chain", "space_access",
                    "space_permission_assignment", "space_role_assignment" -> readAccessRecord(kind, id);
            case "group" -> principalCrawl.rereadGroup(id, source, cursor);
            case "group_member" -> readGroupMember(id, source, cursor);
            case "user" -> readUser(id, source, cursor);
            default -> throw new IllegalArgumentException("not a kind read by id: " + kind);
        }
    }

    /**
     * Reads the due unread comments and attachments of a space again and emits each.
     *
     * @param spaceId the space id
     * @param source the change source to stamp
     * @param cursor the cursor to stamp
     * @throws IOException if a REST call fails and the sink does not take the failure
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    void readUnread(String spaceId, ChangeSource source, String cursor) throws IOException, InterruptedException {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (Unread.Item item : passState.unread.takeDue(spaceId, Set.of("comment", "attachment"))) {
                submitWorker(executor, failure, () -> walkItem(spaceId, item.kind(), item.id(), () -> {
                    ConfluenceEntity.Builder entity = entity(item.id());
                    if (item.kind().equals("comment")) {
                        entity.setComment(readComment(item.id()));
                    } else {
                        entity.setAttachment(mapper.toAttachment(
                                client.get("/api/v2/attachments/" + item.id(), Map.of())));
                    }
                    within(ChangeSink.Origin.ofSpace(spaceId), () -> emit(entity.build(), source, cursor));
                }));
            }
            executor.shutdown();
            awaitTermination(executor);
        }
        if (failure.get() != null) {
            rethrow(failure.get());
        }
    }

    /** Reads one user by account id and emits it. */
    private void readUser(String id, ChangeSource source, String cursor) throws IOException, InterruptedException {
        Map<String, String> query = new LinkedHashMap<>();
        query.put("accountId", id);
        query.put("expand", "operations");
        emit(entity(id).setUser(PeopleMapper.toUser(client.get("/rest/api/user", query))).build(), source, cursor);
    }

    /** Reads the group of one group member again by the member's native id. */
    private void readGroupMember(String id, ChangeSource source, String cursor) throws IOException, InterruptedException {
        int member = id.indexOf("/member/");
        if (!id.startsWith("group:") || member < 7) {
            throw new IllegalArgumentException(
                    "the native id of a group_member is group:<group id>/member/<account id>, got " + id);
        }
        principalCrawl.rereadGroup(id.substring(6, member), source, cursor);
    }

    /** Reads the access records of the owner an access record's native id names. */
    private void readAccessRecord(String kind, String id) throws IOException, InterruptedException {
        int colon = id.indexOf(':');
        int slash = id.indexOf('/');
        if (colon < 1 || slash < colon + 2) {
            throw new IllegalArgumentException("the native id of a " + kind
                    + " starts with <owner kind>:<owner id>/, got " + id);
        }
        String ownerKind = id.substring(0, colon);
        if (kind.startsWith("space_") != ownerKind.equals("space")) {
            throw new IllegalArgumentException("a " + kind + " is not read on a " + ownerKind);
        }
        readAccess(ownerKind, id.substring(colon + 1, slash));
    }

    /** Reads one space property by its native id and emits it. */
    private void readSpaceProperty(String kind, String id, ChangeSource source, String cursor) throws IOException, InterruptedException {
        Under named = Under.parse(kind, "property", id);
        if (!named.ownerKind().equals("space")) {
            throw new IllegalArgumentException("a space_property is set on a space, not on a "
                    + named.ownerKind());
        }
        SpaceProperty property = ContentMetadataMapper.toSpaceProperty(client.get(
                "/api/v2/spaces/" + named.ownerId() + "/properties/" + named.id(), Map.of()));
        within(ChangeSink.Origin.ofSpace(named.ownerId()),
                () -> emit(entity(property.getId()).setSpaceProperty(property).build(), source, cursor));
    }

    /** Reads one content property by its native id and emits it. */
    private void readContentProperty(String kind, String id, ChangeSource source, String cursor) throws IOException, InterruptedException {
        Under named = Under.parse(kind, "property", id);
        ContentProperty property = ContentMetadataMapper.toContentProperty(
                client.get(named.contentPath(kind) + "/properties/" + named.id(), Map.of()));
        within(ChangeSink.Origin.ofSpace(spaceOf(named)).on(named.ownerKind(), named.ownerId()),
                () -> emit(entity(property.getId()).setContentProperty(property).build(), source, cursor));
    }

    /** Reads one label by its native id and emits it. */
    private void readLabel(String kind, String id, ChangeSource source, String cursor) throws IOException, InterruptedException {
        Under named = Under.parse(kind, "label", id);
        String path = named.contentPath(kind);
        within(ChangeSink.Origin.ofSpace(spaceOf(named)).on(named.ownerKind(), named.ownerId()), () -> {
            for (JsonNode node : listAll(path + "/labels",
                    Map.of("limit", String.valueOf(config.pageSize())))) {
                Label label = ContentMetadataMapper.toLabel(node);
                if (label.getId().equals(named.id())) {
                    emit(entity(id).setLabel(label).build(), source, cursor);
                    return;
                }
            }
            throw new ConfluenceApiException(404, named.ownerKind() + " "
                    + named.ownerId() + " has no label " + named.id());
        });
    }

    /**
     * Reads the access control of one owner and emits its records as a pass
     * with security does: the direct permissions, the restriction state and
     * the access chain of a content item, or the permission and role
     * assignments and the access of a space.
     *
     * @param ownerKind {@code page}, {@code blogpost}, {@code whiteboard},
     *        {@code database}, {@code folder} or {@code space}
     * @param ownerId the id of that item or space
     * @throws IOException if a REST call fails (404 when the owner is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     * @throws IllegalArgumentException for an owner whose access control no pass reads
     */
    void readAccess(String ownerKind, String ownerId) throws IOException, InterruptedException {
        ChangeSource source = ChangeSource.CHANGE_SOURCE_CRAWL;
        String cursor = UUID.randomUUID().toString();
        Map<String, Long> counts = new HashMap<>();
        if (ownerKind.equals("space")) {
            Space space = mapper.toSpace(client.get("/api/v2/spaces/" + ownerId, Map.of()));
            readWithin(ChangeSink.Origin.ofSpace(space.getId()),
                    () -> securityCrawl.readSpaceSecurity(space, source, cursor, counts));
            return;
        }
        String segment = ContentKind.ofWire(ownerKind).filter(ContentKind::restrictable).map(ContentKind::segment)
                .orElseThrow(() -> new IllegalArgumentException("no access control is read on a " + ownerKind));
        String spaceId = client.get("/api/v2/" + segment + "/" + ownerId, Map.of()).path("spaceId").asString("");
        readWithin(ChangeSink.Origin.ofSpace(spaceId).on(ownerKind, ownerId),
                () -> securityCrawl.readSecurity(segment, ownerKind, ownerId, spaceId, source, cursor, counts));
    }

    /**
     * The id of the label of a name on a page or blog post.
     *
     * @param ownerKind {@code page} or {@code blog_post}
     * @param ownerId the item's id
     * @param name the label's name
     * @return the id of the label of that name, the global one before another
     *         prefix's; empty when the item has no label of that name
     * @throws IOException if a REST call fails (404 when the item is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    String labelId(String ownerKind, String ownerId, String name) throws IOException, InterruptedException {
        String found = "";
        for (JsonNode node : listAll((ownerKind.equals("page") ? "/api/v2/pages/" : "/api/v2/blogposts/") + ownerId
                + "/labels", Map.of("limit", String.valueOf(config.pageSize())))) {
            Label label = ContentMetadataMapper.toLabel(node);
            if (label.getName().equals(name) && (found.isEmpty() || label.getPrefix().equals("global"))) {
                found = label.getId();
            }
        }
        return found;
    }

    /** The space of the page or blog post a label or a property is on. */
    private String spaceOf(Under named) throws IOException, InterruptedException {
        boolean page = named.ownerKind().equals("page");
        return spaceOf(page ? named.ownerId() : "", page ? "" : named.ownerId(), "", "");
    }

    /**
     * What a native id of the form {@code <ownerKind>:<ownerId>/<part>/<id>} names.
     *
     * @param ownerKind the kind of the item or space, as the crawler names it ({@code blogpost}, not {@code blog_post})
     * @param ownerId the id of that item or space
     * @param id the id of the label or property itself
     */
    private record Under(String ownerKind, String ownerId, String id) {

        static Under parse(String kind, String part, String nativeId) {
            int colon = nativeId.indexOf(':');
            int slash = nativeId.indexOf("/" + part + "/");
            int id = slash + part.length() + 2;
            if (colon < 1 || slash < colon + 2 || id >= nativeId.length()) {
                throw new IllegalArgumentException("the native id of a " + kind + " is <owner kind>:<owner id>/"
                        + part + "/<id>, got " + nativeId);
            }
            return new Under(nativeId.substring(0, colon), nativeId.substring(colon + 1, slash),
                    nativeId.substring(id));
        }

        /** The v2 path of the page or blog post; a pass reads the labels and properties of no other item. */
        String contentPath(String kind) {
            return switch (ownerKind) {
                case "page" -> "/api/v2/pages/" + ownerId;
                case "blogpost" -> "/api/v2/blogposts/" + ownerId;
                default -> throw new IllegalArgumentException("a " + kind + " is read on a page or a blogpost,"
                        + " not on a " + ownerKind);
            };
        }
    }

    /** One comment by id: a footer comment, or an inline one when the footer route does not know it. */
    private Comment readComment(String id) throws IOException, InterruptedException {
        Map<String, String> query = Map.of("body-format", config.bodyFormat());
        try {
            return mapper.toComment(client.get("/api/v2/footer-comments/" + id, query),
                    CommentKind.COMMENT_KIND_FOOTER);
        } catch (ConfluenceApiException e) {
            if (e.status() != 404) {
                throw e;
            }
        }
        return mapper.toComment(client.get("/api/v2/inline-comments/" + id, query),
                CommentKind.COMMENT_KIND_INLINE);
    }

    /**
     * The space of what a comment or an attachment is on; an attachment's
     * is that of the item it is on. Empty when no id is given.
     */
    private String spaceOf(String pageId, String blogPostId, String attachmentId, String customContentId)
            throws IOException, InterruptedException {
        if (!pageId.isEmpty()) {
            return client.get("/api/v2/pages/" + pageId, Map.of()).path("spaceId").asString("");
        }
        if (!blogPostId.isEmpty()) {
            return client.get("/api/v2/blogposts/" + blogPostId, Map.of()).path("spaceId").asString("");
        }
        if (!customContentId.isEmpty()) {
            return client.get("/api/v2/custom-content/" + customContentId, Map.of()).path("spaceId").asString("");
        }
        if (!attachmentId.isEmpty()) {
            JsonNode attachment = client.get("/api/v2/attachments/" + attachmentId, Map.of());
            return spaceOf(attachment.path("pageId").asString(""), attachment.path("blogPostId").asString(""), "",
                    attachment.path("customContentId").asString(""));
        }
        return "";
    }

    /**
     * Re-reads one whiteboard, database, folder or Smart Link and its security data.
     *
     * @param type the item type ({@code whiteboard}, {@code database}, {@code folder} or {@code embed})
     * @param id the item id
     * @param source the change source to stamp
     * @param cursor the cursor to stamp
     * @throws IOException if a REST call fails (404 when the item is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public void rereadTreeItem(String type, String id, ChangeSource source, String cursor)
            throws IOException, InterruptedException {
        String segment = ContentKind.ofWire(type).filter(ContentKind::tree).map(ContentKind::segment)
                .orElseThrow(() -> new IllegalArgumentException("not a tree item type: " + type));
        JsonNode node = client.get("/api/v2/" + segment + "/" + id, Map.of());
        Map<String, Long> counts = new HashMap<>();
        AclCompleteness security = "embed".equals(type)
                ? AclCompleteness.ACL_COMPLETENESS_UNSPECIFIED
                : securityCrawl.crawlSecurity(segment, type, id, node.path("spaceId").asString(""), source, cursor,
                        counts);
        ConfluenceEntity.Builder entity = entity(id).setSecurityCompleteness(security);
        switch (type) {
            case "whiteboard" -> entity.setWhiteboard(mapper.toWhiteboard(node));
            case "database" -> entity.setDatabase(mapper.toDatabase(node));
            case "folder" -> entity.setFolder(mapper.toFolder(node));
            default -> entity.setSmartLink(mapper.toSmartLink(node));
        }
        within(ChangeSink.Origin.ofSpace(node.path("spaceId").asString("")),
                () -> emit(entity.build(), source, cursor));
    }
}
