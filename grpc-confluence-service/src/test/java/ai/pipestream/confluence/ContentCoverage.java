package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import com.google.protobuf.Message;
import io.grpc.Context;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import com.google.protobuf.ByteString;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

/**
 * The live coverage reads of content: pages, blog posts, attachments, comments, the content tree,
 * labels, versions, properties, restrictions and tasks.
 */
final class ContentCoverage extends LiveCoverageCalls {

    ContentCoverage(LiveCoverageCalls shared) {
        super(shared);
    }

    /** Max tree entries read while discovering whiteboards, databases, ... */
    private static final int TREE_CAP = 200;
    /** Attachments above this size are not downloaded. */
    private static final long DOWNLOAD_CAP = 10L * 1024 * 1024;

    /** The content tree under the page: custom content, whiteboards, databases, folders, smart links, children and ancestors. */
    void contentTree(String spaceId, String pageId, List<ListPagesResponse> pages) {
        // ------------------------------------------------- content tree --
        Map<String, ContentTreeEntry> tree = tree(pageId, pages);
        String customType = null;
        for (String type : tree.keySet()) {
            if (type.startsWith("custom:")) {
                customType = type.substring("custom:".length());
                break;
            }
        }
        customContent(spaceId, customType, tree);
        treeNode("GetWhiteboard", tree.get("whiteboard"), id ->
                s -> s.getWhiteboard(GetWhiteboardRequest.newBuilder().setId(id).build()),
                r -> "\"" + r.getWhiteboard().getTitle() + "\"");
        treeNode("GetDatabase", tree.get("database"), id ->
                s -> s.getDatabase(GetDatabaseRequest.newBuilder().setId(id).build()),
                r -> "\"" + r.getDatabase().getTitle() + "\"");
        treeNode("GetFolder", tree.get("folder"), id ->
                s -> s.getFolder(GetFolderRequest.newBuilder().setId(id).build()),
                r -> "\"" + r.getFolder().getTitle() + "\"");
        treeNode("GetSmartLink", tree.get("embed"), id ->
                s -> s.getSmartLink(GetSmartLinkRequest.newBuilder().setId(id).build()),
                r -> "\"" + r.getSmartLink().getTitle() + "\"");
        database(tree.get("database"));

        if (pageId == null) {
            skip("ListChildren", "no page");
            skip("ListAncestors", "no page");
        } else {
            stream("ListChildren", "ListChildren [page]", LIST_CAP,
                    s -> s.listChildren(ListChildrenRequest.newBuilder().setParent(ref(
                            ContentType.CONTENT_TYPE_PAGE, pageId)).build()),
                    list -> join(list, r -> r.getEntry().getType() + ":" + r.getEntry().getId()));
            ContentTreeEntry deep = tree.get("deep-page");
            String ancestorOf = deep == null ? pageId : deep.getId();
            stream("ListAncestors", "ListAncestors [page]", LIST_CAP,
                    s -> s.listAncestors(ListAncestorsRequest.newBuilder().setContent(ref(
                            ContentType.CONTENT_TYPE_PAGE, ancestorOf)).build()),
                    list -> "of " + ancestorOf + ": " + join(list, r -> r.getAncestor().getId()));
        }
    }

    /** The labels of the space content and of the page, and the pages of one label. */
    void labels(String spaceId, String pageId) {
        // -------------------------------------------------------- labels --
        List<ListLabelsResponse> labels = stream("ListLabels", "ListLabels [space content]", LIST_CAP,
                s -> s.listLabels(ListLabelsRequest.newBuilder().setContentSpaceId(spaceId).build()),
                list -> join(list, r -> r.getLabel().getName()));
        if (pageId != null) {
            stream("ListLabels", "ListLabels [page]", LIST_CAP,
                    s -> s.listLabels(ListLabelsRequest.newBuilder().setContent(ref(
                            ContentType.CONTENT_TYPE_PAGE, pageId)).build()),
                    list -> join(list, r -> r.getLabel().getName()));
        }
        if (labels != null && !labels.isEmpty()) {
            Label label = labels.get(0).getLabel();
            discovered.put("label", label.getId() + " \"" + label.getName() + "\"");
            stream("ListPages", "ListPages [label]", 1,
                    s -> s.listPages(ListPagesRequest.newBuilder().setLabelId(label.getId()).build()),
                    list -> join(list, r -> r.getPage().getId()));
        }
    }

    /** The versions, likes, properties, restrictions, permissions, classification and operations of the page and the space. */
    void pageSubResources(String spaceId, String pageId, Page page) {
        // --------------------------------- per-content sub-resources (page) --
        if (pageId == null) {
            for (String rpc : List.of("ListVersions", "GetVersion", "ListLikes", "GetLikeCount",
                    "ListContentProperties", "GetContentProperty", "GetRestrictionState",
                    "ListContentPermissions", "GetClassificationLevel")) {
                skip(rpc, "no page");
            }
        } else {
            ContentRef pageRef = ref(ContentType.CONTENT_TYPE_PAGE, pageId);
            List<ListVersionsResponse> versions = stream("ListVersions", "ListVersions [page]", LIST_CAP,
                    s -> s.listVersions(ListVersionsRequest.newBuilder().setContent(pageRef).build()),
                    list -> "numbers " + join(list, r -> String.valueOf(r.getVersion().getNumber())));
            long number = page != null && page.getVersion().getNumber() > 0 ? page.getVersion().getNumber()
                    : versions != null && !versions.isEmpty() ? versions.get(0).getVersion().getNumber() : 1;
            unary("GetVersion", "GetVersion [page]",
                    s -> s.getVersion(GetVersionRequest.newBuilder().setContent(pageRef).setNumber(number).build()),
                    r -> "v" + r.getVersion().getNumber());
            stream("ListLikes", "ListLikes [page]", LIST_CAP,
                    s -> s.listLikes(ListLikesRequest.newBuilder().setContent(pageRef).build()),
                    list -> "");
            unary("GetLikeCount", "GetLikeCount [page]",
                    s -> s.getLikeCount(GetLikeCountRequest.newBuilder().setContent(pageRef).build()),
                    r -> "count " + r.getCount());
            List<ListContentPropertiesResponse> props = stream("ListContentProperties",
                    "ListContentProperties [page]", LIST_CAP,
                    s -> s.listContentProperties(ListContentPropertiesRequest.newBuilder()
                            .setContent(pageRef).build()),
                    list -> join(list, r -> r.getProperty().getId()));
            if (props == null || props.isEmpty()) {
                skip("GetContentProperty", "the page has no content property");
            } else {
                String propertyId = props.get(0).getProperty().getId();
                unary("GetContentProperty", "GetContentProperty [page]",
                        s -> s.getContentProperty(GetContentPropertyRequest.newBuilder().setContent(pageRef)
                                .setPropertyId(propertyId).build()),
                        r -> "id " + r.getProperty().getId());
            }
            unary("GetRestrictionState", "GetRestrictionState [page]",
                    s -> s.getRestrictionState(GetRestrictionStateRequest.newBuilder().setContent(pageRef).build()),
                    r -> r.getRestrictionState().getState().name());
            stream("ListContentPermissions", "ListContentPermissions [page]", LIST_CAP,
                    s -> s.listContentPermissions(ListContentPermissionsRequest.newBuilder()
                            .setContent(pageRef).build()),
                    list -> "");
            unary("GetContentAccess", "GetContentAccess [page]",
                    s -> s.getContentAccess(GetContentAccessRequest.newBuilder().setContent(pageRef).build()),
                    r -> r.getOwnersCount() + " owners, " + r.getSpacePermissionsCount() + " space permissions, "
                            + r.getCompleteness().name());
            unary("GetClassificationLevel", "GetClassificationLevel [page]",
                    s -> s.getClassificationLevel(GetClassificationLevelRequest.newBuilder()
                            .setContent(pageRef).build()),
                    r -> "\"" + r.getLevel().getName() + "\"");
            unary("ListOperations", "ListOperations [page]",
                    s -> s.listOperations(ListOperationsRequest.newBuilder().setContent(pageRef).build()),
                    r -> r.getOperationsCount() + " operations");
        }
        unary("ListOperations", "ListOperations [space]",
                s -> s.listOperations(ListOperationsRequest.newBuilder().setSpaceId(spaceId).build()),
                r -> r.getOperationsCount() + " operations");
        unary("GetClassificationLevel", "GetClassificationLevel [space default]",
                s -> s.getClassificationLevel(GetClassificationLevelRequest.newBuilder()
                        .setSpaceId(spaceId).build()),
                r -> "\"" + r.getLevel().getName() + "\"");
        unary("ListClassificationLevels", "ListClassificationLevels",
                s -> s.listClassificationLevels(ListClassificationLevelsRequest.getDefaultInstance()),
                r -> r.getLevelsCount() + " levels");
    }

    /** The tasks of the space, or of the workspace when the space has none. */
    void tasks(String spaceId) {
        // --------------------------------------------------------- tasks --
        List<ListTasksResponse> tasks = stream("ListTasks", "ListTasks [space]", LIST_CAP,
                s -> s.listTasks(ListTasksRequest.newBuilder().addSpaceIds(spaceId).build()),
                list -> join(list, r -> r.getTask().getId()));
        if (tasks != null && tasks.isEmpty()) {
            tasks = stream("ListTasks", "ListTasks [workspace]", 1,
                    s -> s.listTasks(ListTasksRequest.getDefaultInstance()),
                    list -> join(list, r -> r.getTask().getId()));
        }
        if (tasks == null || tasks.isEmpty()) {
            skip("GetTask", "no task found");
        } else {
            String taskId = tasks.get(0).getTask().getId();
            discovered.put("task", taskId);
            unary("GetTask", "GetTask",
                    s -> s.getTask(GetTaskRequest.newBuilder().setId(taskId).build()),
                    r -> r.getTask().getStatus().name());
        }
    }

    /** Resolves the type of every content id the run found. */
    void resolveContentTypes(String pageId, String blogId, Attachment attachment, String footerId, String inlineId) {
        // ------------------------------------------------------- content --
        List<String> ids = new ArrayList<>();
        for (String id : new String[] {pageId, blogId, attachment == null ? null : attachment.getId(),
                footerId, inlineId}) {
            if (id != null) {
                ids.add(id);
            }
        }
        if (ids.isEmpty()) {
            skip("ResolveContentTypes", "no content id discovered");
        } else {
            unary("ResolveContentTypes", "ResolveContentTypes [" + ids.size() + " ids]",
                    s -> s.resolveContentTypes(ResolveContentTypesRequest.newBuilder().addAllIds(ids).build()),
                    r -> join(r.getResultsList(), x -> x.getId() + "=" + x.getType().name()));
        }
    }

    /** The blog posts of the space, or of the workspace when the space has none, and one of them; answers its id or null. */
    String blogPosts(String spaceId) {
        List<ListBlogPostsResponse> blogs = stream("ListBlogPosts", "ListBlogPosts [space]", LIST_CAP,
                s -> s.listBlogPosts(ListBlogPostsRequest.newBuilder().setSpaceId(spaceId).build()),
                list -> join(list, r -> r.getBlogPost().getId()));
        if (blogs != null && blogs.isEmpty()) {
            blogs = stream("ListBlogPosts", "ListBlogPosts [workspace]", 1,
                    s -> s.listBlogPosts(ListBlogPostsRequest.getDefaultInstance()),
                    list -> join(list, r -> r.getBlogPost().getId()));
        }
        String blogId = blogs == null || blogs.isEmpty() ? null : blogs.get(0).getBlogPost().getId();
        if (blogId == null) {
            skip("GetBlogPost", "no blog post found");
        } else {
            discovered.put("blog post", blogId + " \"" + blogs.get(0).getBlogPost().getTitle() + "\"");
            unary("GetBlogPost", "GetBlogPost",
                    s -> s.getBlogPost(GetBlogPostRequest.newBuilder().setId(blogId)
                            .setInclude(ContentIncludes.newBuilder().setLabels(true).setOperations(true))
                            .build()),
                    r -> "\"" + r.getBlogPost().getTitle() + "\"");
        }
        return blogId;
    }

    /** Pages + blog posts of a space, each counted up to 25 (one REST page). */
    int countContent(String spaceId) {
        return quietCount(s -> s.listPages(ListPagesRequest.newBuilder().setSpaceId(spaceId).build()))
                + quietCount(s -> s.listBlogPosts(ListBlogPostsRequest.newBuilder().setSpaceId(spaceId).build()));
    }

    private int quietCount(Function<ConfluenceServiceGrpc.ConfluenceServiceBlockingStub,
            Iterator<? extends Message>> call) {
        Context.CancellableContext ctx = Context.current().withCancellation();
        int[] n = {0};
        try {
            ctx.run(() -> {
                Iterator<? extends Message> it = call.apply(stub());
                while (n[0] < 25 && it.hasNext()) {
                    it.next();
                    n[0]++;
                }
            });
        } catch (StatusRuntimeException e) {
            // Candidate ranking only; the real calls below report errors.
        } finally {
            ctx.cancel(null);
        }
        return n[0];
    }

    Attachment attachments(String pageId) {
        List<ListAttachmentsResponse> list = null;
        if (pageId != null) {
            list = stream("ListAttachments", "ListAttachments [page]", LIST_CAP,
                    s -> s.listAttachments(ListAttachmentsRequest.newBuilder().setPageId(pageId).build()),
                    l -> join(l, r -> r.getAttachment().getId()));
        }
        if (list == null || list.isEmpty()) {
            list = stream("ListAttachments", "ListAttachments [workspace]", LIST_CAP,
                    s -> s.listAttachments(ListAttachmentsRequest.getDefaultInstance()),
                    l -> join(l, r -> r.getAttachment().getId()));
        }
        Attachment chosen = null;
        if (list != null) {
            for (ListAttachmentsResponse row : list) {
                Attachment a = row.getAttachment();
                if (a.getFileSize() > DOWNLOAD_CAP) {
                    continue;
                }
                boolean image = a.getMediaType().startsWith("image/");
                if (chosen == null || image && !chosen.getMediaType().startsWith("image/")) {
                    chosen = a;
                }
            }
        }
        if (chosen == null) {
            for (String rpc : List.of("GetAttachment", "DownloadAttachment", "DownloadAttachmentThumbnail")) {
                skip(rpc, list == null || list.isEmpty() ? "no attachment found"
                        : "no attachment at most " + DOWNLOAD_CAP + " bytes among the first " + list.size());
            }
            return null;
        }
        Attachment attachment = chosen;
        discovered.put("attachment", attachment.getId() + " \"" + attachment.getTitle() + "\" "
                + attachment.getMediaType() + ", " + attachment.getFileSize() + " bytes");
        Attachment meta = unary("GetAttachment", "GetAttachment",
                s -> s.getAttachment(GetAttachmentRequest.newBuilder().setId(attachment.getId()).build()),
                r -> r.getAttachment().getFileSize() + " bytes").getAttachment();
        if (meta == null) {
            meta = attachment;
        }
        long expected = meta.getFileSize();
        download("DownloadAttachment", "DownloadAttachment",
                s -> s.downloadAttachment(DownloadAttachmentRequest.newBuilder().setId(attachment.getId())
                        .setMaxBytes(DOWNLOAD_CAP).build()),
                DownloadAttachmentResponse::hasAttachment,
                r -> r.getAttachment().getFileSize(),
                DownloadAttachmentResponse::getData, expected);
        download("DownloadAttachmentThumbnail", "DownloadAttachmentThumbnail",
                s -> s.downloadAttachmentThumbnail(DownloadAttachmentThumbnailRequest.newBuilder()
                        .setId(attachment.getId()).setMaxBytes(DOWNLOAD_CAP).build()),
                DownloadAttachmentThumbnailResponse::hasThumbnail,
                r -> r.getThumbnail().getSizeBytes(),
                DownloadAttachmentThumbnailResponse::getData, -1);
        return attachment;
    }

    /**
     * Reads a download stream to the end and checks the byte count against
     * the size the head message declares (and, for attachments, against the
     * attachment metadata).
     */
    private <T extends Message> void download(String rpc, String label,
            Function<ConfluenceServiceGrpc.ConfluenceServiceBlockingStub, Iterator<T>> call,
            Predicate<T> isHead, ToLongFunction<T> declared,
            Function<T, ByteString> data, long metadataSize) {
        Context.CancellableContext ctx = Context.current().withCancellation();
        Context previous = ctx.attach();
        try {
            Iterator<T> it = call.apply(stub());
            long bytes = 0;
            long head = -1;
            int messages = 0;
            boolean dataBeforeHead = false;
            while (it.hasNext()) {
                T message = it.next();
                messages++;
                if (isHead.test(message)) {
                    if (!violations(rpc, label, message)) {
                        return;
                    }
                    head = declared.applyAsLong(message);
                } else {
                    if (head < 0) {
                        dataBeforeHead = true;
                    }
                    bytes += data.apply(message).size();
                }
            }
            List<String> problems = new ArrayList<>();
            if (head < 0 || dataBeforeHead) {
                problems.add("the descriptor message did not come first");
            }
            if (head > 0 && head != bytes) {
                problems.add("declared " + head + " bytes, streamed " + bytes);
            }
            if (metadataSize > 0 && metadataSize != bytes) {
                problems.add("metadata file_size " + metadataSize + ", streamed " + bytes);
            }
            String detail = bytes + " bytes in " + messages + " messages" + (head == 0 ? " (size not declared)" : "");
            if (problems.isEmpty()) {
                rows.add(new Row(rpc, label, "OK", detail, false));
            } else {
                rows.add(new Row(rpc, label, "BYTE_MISMATCH", detail + "; " + String.join("; ", problems), true));
            }
        } catch (Throwable t) {
            error(rpc, label, t);
        } finally {
            ctx.detach(previous);
            ctx.cancel(null);
        }
    }

    String comment(String pageId, CommentKind kind, String name) {
        List<ListCommentsResponse> list = null;
        if (pageId != null) {
            list = stream("ListComments", "ListComments [" + name + ", page]", LIST_CAP,
                    s -> s.listComments(ListCommentsRequest.newBuilder()
                            .setContainer(ref(ContentType.CONTENT_TYPE_PAGE, pageId)).setKind(kind).build()),
                    l -> join(l, r -> r.getComment().getId()));
        }
        if (list != null && list.isEmpty()) {
            list = stream("ListComments", "ListComments [" + name + ", workspace]", 1,
                    s -> s.listComments(ListCommentsRequest.newBuilder().setKind(kind).build()),
                    l -> join(l, r -> r.getComment().getId()));
        }
        if (list == null || list.isEmpty()) {
            skip("GetComment", "GetComment [" + name + "]", "no " + name + " comment found");
            return null;
        }
        String id = list.get(0).getComment().getId();
        discovered.put(name + " comment", id);
        unary("GetComment", "GetComment [" + name + "]",
                s -> s.getComment(GetCommentRequest.newBuilder().setId(id).setKind(kind).build()),
                r -> "on " + firstNonBlank(r.getComment().getPageId(), r.getComment().getBlogPostId(),
                        r.getComment().getAttachmentId(), r.getComment().getCustomContentId()));
        return id;
    }

    /**
     * Walks the descendants of the page (and, if a kind is still missing, of
     * a few root pages) and keeps the first entry of each tree type, keyed by
     * type ("page", "whiteboard", "database", "folder", "embed", or
     * "custom:{type}"), plus "deep-page": a page with a parent.
     */
    private Map<String, ContentTreeEntry> tree(String pageId, List<ListPagesResponse> pages) {
        Map<String, ContentTreeEntry> found = new LinkedHashMap<>();
        if (pageId == null) {
            skip("ListDescendants", "no page");
            return found;
        }
        List<String> roots = new ArrayList<>();
        roots.add(pageId);
        if (pages != null) {
            for (ListPagesResponse row : pages) {
                if (row.getPage().getParentId().isBlank() && !roots.contains(row.getPage().getId())) {
                    roots.add(row.getPage().getId());
                }
            }
        }
        for (int i = 0; i < roots.size() && i < 3; i++) {
            String root = roots.get(i);
            List<ListDescendantsResponse> list = stream("ListDescendants",
                    "ListDescendants [page " + root + "]", TREE_CAP,
                    s -> s.listDescendants(ListDescendantsRequest.newBuilder()
                            .setRoot(ref(ContentType.CONTENT_TYPE_PAGE, root)).setDepth(5).build()),
                    l -> {
                        Map<String, Integer> byType = new TreeMap<>();
                        l.forEach(r -> byType.merge(r.getEntry().getType(), 1, Integer::sum));
                        return byType.toString();
                    });
            if (list == null) {
                break;
            }
            for (ListDescendantsResponse row : list) {
                ContentTreeEntry entry = row.getEntry();
                String type = switch (entry.getType()) {
                    case "page", "whiteboard", "database", "folder", "embed" -> entry.getType();
                    default -> "custom:" + entry.getType();
                };
                found.putIfAbsent(type, entry);
                if (type.equals("page") && !entry.getParentId().isBlank()) {
                    found.putIfAbsent("deep-page", entry);
                }
            }
            if (found.keySet().containsAll(List.of("whiteboard", "database", "folder", "embed"))) {
                break;
            }
        }
        found.forEach((type, entry) -> {
            if (!type.equals("page") && !type.equals("deep-page")) {
                discovered.put(type, entry.getId() + " \"" + entry.getTitle() + "\"");
            }
        });
        return found;
    }

    private void customContent(String spaceId, String customType, Map<String, ContentTreeEntry> tree) {
        if (customType == null) {
            skip("ListCustomContent", "no custom content type found in the content tree");
            skip("GetCustomContent", "no custom content found");
            return;
        }
        List<ListCustomContentResponse> list = stream("ListCustomContent",
                "ListCustomContent [" + customType + ", space]", LIST_CAP,
                s -> s.listCustomContent(ListCustomContentRequest.newBuilder().setType(customType)
                        .setSpaceId(spaceId).build()),
                l -> join(l, r -> r.getCustomContent().getId()));
        String id = list != null && !list.isEmpty() ? list.get(0).getCustomContent().getId()
                : tree.get("custom:" + customType).getId();
        unary("GetCustomContent", "GetCustomContent [" + customType + "]",
                s -> s.getCustomContent(GetCustomContentRequest.newBuilder().setId(id).build()),
                r -> "\"" + r.getCustomContent().getTitle() + "\"");
    }

    private <T extends Message> void treeNode(String rpc, ContentTreeEntry entry,
            Function<String, Function<ConfluenceServiceGrpc.ConfluenceServiceBlockingStub, T>> call,
            Function<T, String> detail) {
        if (entry == null) {
            skip(rpc, "none found in the content tree");
            return;
        }
        unary(rpc, rpc, call.apply(entry.getId()), detail);
    }

    private void database(ContentTreeEntry database) {
        if (database == null) {
            for (String rpc : List.of("ListDatabaseFields", "ListDatabaseEntries", "GetDatabaseEntry",
                    "ListDatabaseViews")) {
                skip(rpc, "no database found in the content tree");
            }
            return;
        }
        String id = database.getId();
        stream("ListDatabaseFields", "ListDatabaseFields", LIST_CAP,
                s -> s.listDatabaseFields(ListDatabaseFieldsRequest.newBuilder().setDatabaseId(id).build()),
                l -> join(l, r -> r.getField().getName()));
        List<ListDatabaseEntriesResponse> entries = stream("ListDatabaseEntries", "ListDatabaseEntries",
                LIST_CAP, s -> s.listDatabaseEntries(ListDatabaseEntriesRequest.newBuilder()
                        .setDatabaseId(id).build()),
                l -> join(l, r -> r.getEntry().getId()));
        if (entries == null || entries.isEmpty()) {
            skip("GetDatabaseEntry", "the database has no entry");
        } else {
            String entryId = entries.get(0).getEntry().getId();
            unary("GetDatabaseEntry", "GetDatabaseEntry",
                    s -> s.getDatabaseEntry(GetDatabaseEntryRequest.newBuilder().setDatabaseId(id)
                            .setEntryId(entryId).build()),
                    r -> r.getEntry().getValuesCount() + " values");
        }
        stream("ListDatabaseViews", "ListDatabaseViews", LIST_CAP,
                s -> s.listDatabaseViews(ListDatabaseViewsRequest.newBuilder().setDatabaseId(id).build()),
                l -> join(l, r -> r.getView().getName()));
    }
}
