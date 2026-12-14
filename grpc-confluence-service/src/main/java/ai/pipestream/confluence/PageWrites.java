package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceHandlers.Session;
import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import com.google.protobuf.Timestamp;
import java.io.IOException;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.WriteRequests.CURRENT_OR_DRAFT;
import static ai.pipestream.confluence.WriteRequests.NODES;
import static ai.pipestream.confluence.WriteRequests.NO_QUERY;
import static ai.pipestream.confluence.WriteRequests.TEXT_BODY;
import static ai.pipestream.confluence.WriteRequests.id;
import static ai.pipestream.confluence.WriteRequests.labelPrefix;
import static ai.pipestream.confluence.WriteRequests.lower;
import static ai.pipestream.confluence.WriteRequests.optionalStatus;
import static ai.pipestream.confluence.WriteRequests.property;
import static ai.pipestream.confluence.WriteRequests.put;
import static ai.pipestream.confluence.WriteRequests.putBody;
import static ai.pipestream.confluence.WriteRequests.status;
import static ai.pipestream.confluence.WriteRequests.valid;
import static ai.pipestream.confluence.WriteRequests.version;

/**
 * Writes to pages and blog posts: create, update, delete, copy, move, archive, versions, labels,
 * content properties, inline tasks, blueprint drafts and redaction.
 */
final class PageWrites {

    private PageWrites() {
    }

    /** Content kinds with their own {@code /properties} route. */
    private static final Set<ContentType> PROPERTY_HOLDERS = EnumSet.of(
            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
            ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT,
            ContentType.CONTENT_TYPE_WHITEBOARD, ContentType.CONTENT_TYPE_DATABASE,
            ContentType.CONTENT_TYPE_FOLDER, ContentType.CONTENT_TYPE_SMART_LINK);

    static CreatePageResponse createPage(Session session, CreatePageRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        put(body, "spaceId", requireId(request.getSpaceId(), "space_id"));
        put(body, "status", optionalStatus(request.getStatus(), CURRENT_OR_DRAFT, "CreatePage"));
        put(body, "title", request.getTitle());
        put(body, "parentId", request.getParentId());
        putBody(body, request.getBody(), TEXT_BODY, "CreatePage");
        if (request.getSubtype() == PageSubtype.PAGE_SUBTYPE_LIVE) {
            body.put("subtype", "live");
        }
        Query query = new Query().flag("embedded", request.getEmbedded())
                .flag("private", request.getPrivate()).flag("root-level", request.getRootLevel());
        JsonNode node = session.client().post("/api/v2/pages", query.map(), body);
        return CreatePageResponse.newBuilder().setPage(valid(session.mapper().toPage(node))).build();
    }

    static UpdatePageResponse updatePage(Session session, UpdatePageRequest request)
            throws IOException, InterruptedException {
        String id = id(request.getId(), "id");
        ObjectNode body = NODES.objectNode();
        body.put("id", id);
        body.put("status", status(request.getStatus(), CURRENT_OR_DRAFT, "UpdatePage"));
        body.put("title", request.getTitle());
        put(body, "spaceId", request.getSpaceId());
        put(body, "parentId", request.getParentId());
        put(body, "ownerId", request.getOwnerId());
        putBody(body, request.getBody(), TEXT_BODY, "UpdatePage");
        body.set("version", version(request.getExpectedVersion(), request.getVersionMessage()));
        JsonNode node = session.client().put("/api/v2/pages/" + id, NO_QUERY, body);
        return UpdatePageResponse.newBuilder().setPage(valid(session.mapper().toPage(node))).build();
    }

    static DeletePageResponse deletePage(Session session, DeletePageRequest request)
            throws IOException, InterruptedException {
        session.client().delete("/api/v2/pages/" + id(request.getId(), "id"),
                new Query().flag("purge", request.getPurge()).flag("draft", request.getDraft()).map());
        return DeletePageResponse.getDefaultInstance();
    }

    static UpdatePageTitleResponse updatePageTitle(Session session, UpdatePageTitleRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.put("status", status(request.getStatus(), CURRENT_OR_DRAFT, "UpdatePageTitle"));
        body.put("title", request.getTitle());
        JsonNode node = session.client().put("/api/v2/pages/" + id(request.getId(), "id") + "/title",
                NO_QUERY, body);
        return UpdatePageTitleResponse.newBuilder().setPage(valid(session.mapper().toPage(node)))
                .build();
    }

    static CopyPageResponse copyPage(Session session, CopyPageRequest request)
            throws IOException, InterruptedException {
        String id = id(request.getId(), "id");
        ObjectNode body = NODES.objectNode();
        CopyPageDestination destination = request.getDestination();
        ObjectNode target = body.putObject("destination");
        switch (destination.getTargetCase()) {
            case SPACE_KEY -> target.put("type", "space")
                    .put("value", requireId(destination.getSpaceKey(), "destination.space_key"));
            case PARENT_PAGE_ID -> target.put("type", "parent_page")
                    .put("value", requireId(destination.getParentPageId(), "destination.parent_page_id"));
            case PARENT_CONTENT_ID -> target.put("type", "parent_content").put("value",
                    requireId(destination.getParentContentId(), "destination.parent_content_id"));
            case EXISTING_PAGE_ID -> target.put("type", "existing_page").put("value",
                    requireId(destination.getExistingPageId(), "destination.existing_page_id"));
            case TARGET_NOT_SET -> throw invalid("destination is required");
        }
        put(body, "pageTitle", request.getPageTitle());
        body.put("copyAttachments", request.getCopyAttachments());
        body.put("copyPermissions", request.getCopyPermissions());
        body.put("copyProperties", request.getCopyProperties());
        body.put("copyLabels", request.getCopyLabels());
        body.put("copyCustomContents", request.getCopyCustomContents());
        switch (request.getBody().getFormatCase()) {
            case FORMAT_NOT_SET -> {
                // The copy keeps the body of the source.
            }
            case STORAGE -> body.putObject("body").putObject("storage")
                    .put("value", request.getBody().getStorage().getValue())
                    .put("representation", "storage");
            default -> throw invalid("CopyPage does not accept a "
                    + request.getBody().getFormatCase() + " body; accepted: [STORAGE]");
        }
        String path = "/rest/api/content/" + id + "/copy";
        JsonNode copy = session.client().post(path, NO_QUERY, body);
        return CopyPageResponse.newBuilder().setPage(valid(copiedPage(session, path, copy))).build();
    }

    /** The copy as the v2 API reads it, or what the copy answer names when v2 answers 404. */
    private static Page copiedPage(Session session, String path, JsonNode copy)
            throws IOException, InterruptedException {
        String id = copy.path("id").asString("");
        if (id.isEmpty()) {
            throw ConfluenceClient.MalformedResponseException.missing(path, "id", copy);
        }
        try {
            return session.mapper().toPage(session.client().get("/api/v2/pages/" + id));
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() != 404) {
                throw e;
            }
        }
        return Page.newBuilder().setId(id).setTitle(copy.path("title").asString(""))
                .setStatus(MapperSupport.wireEnum(ContentStatus.class, "CONTENT_STATUS_",
                        copy.path("status").asString(""), ContentStatus.CONTENT_STATUS_UNSPECIFIED))
                .setSpaceId(copy.path("space").path("id").asString("")).build();
    }

    static CopyPageHierarchyResponse copyPageHierarchy(Session session,
            CopyPageHierarchyRequest request) throws IOException, InterruptedException {
        String id = id(request.getId(), "id");
        ObjectNode body = NODES.objectNode();
        body.put("destinationPageId",
                requireId(request.getDestinationPageId(), "destination_page_id"));
        body.put("copyAttachments", request.getCopyAttachments());
        body.put("copyPermissions", request.getCopyPermissions());
        body.put("copyProperties", request.getCopyProperties());
        body.put("copyLabels", request.getCopyLabels());
        body.put("copyCustomContents", request.getCopyCustomContents());
        if (request.hasCopyDescendants()) {
            body.put("copyDescendants", request.getCopyDescendants());
        }
        if (request.hasTitleOptions()) {
            ObjectNode options = body.putObject("titleOptions");
            put(options, "prefix", request.getTitleOptions().getPrefix());
            put(options, "search", request.getTitleOptions().getSearch());
            put(options, "replace", request.getTitleOptions().getReplace());
        }
        String path = "/rest/api/content/" + id + "/pagehierarchy/copy";
        JsonNode task = session.client().post(path, NO_QUERY, body);
        return CopyPageHierarchyResponse.newBuilder().setTaskId(taskId(path, task)).build();
    }

    static ArchivePagesResponse archivePages(Session session, ArchivePagesRequest request)
            throws IOException, InterruptedException {
        if (request.getPageIdsCount() == 0) {
            throw invalid("page_ids is required");
        }
        ObjectNode body = NODES.objectNode();
        ArrayNode pages = body.putArray("pages");
        for (String pageId : request.getPageIdsList()) {
            try {
                pages.addObject().put("id", Long.parseLong(pageId));
            } catch (NumberFormatException e) {
                throw invalid("page_ids must be numeric page ids: " + pageId);
            }
        }
        String path = "/rest/api/content/archive";
        JsonNode task = session.client().post(path, NO_QUERY, body);
        return ArchivePagesResponse.newBuilder().setTaskId(taskId(path, task)).build();
    }

    /** The id of the background task an accepted request answers. */
    private static String taskId(String path, JsonNode task) throws IOException {
        String id = task.path("id").asString("");
        if (id.isEmpty()) {
            throw ConfluenceClient.MalformedResponseException.missing(path, "id", task);
        }
        return id;
    }

    static CreateBlogPostResponse createBlogPost(Session session, CreateBlogPostRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        put(body, "spaceId", requireId(request.getSpaceId(), "space_id"));
        put(body, "status", optionalStatus(request.getStatus(), CURRENT_OR_DRAFT, "CreateBlogPost"));
        put(body, "title", request.getTitle());
        putBody(body, request.getBody(), TEXT_BODY, "CreateBlogPost");
        putTime(body, "createdAt", request.hasCreatedAt(), request.getCreatedAt());
        JsonNode node = session.client().post("/api/v2/blogposts",
                new Query().flag("private", request.getPrivate()).map(), body);
        return CreateBlogPostResponse.newBuilder()
                .setBlogPost(valid(session.mapper().toBlogPost(node))).build();
    }

    static UpdateBlogPostResponse updateBlogPost(Session session, UpdateBlogPostRequest request)
            throws IOException, InterruptedException {
        String id = id(request.getId(), "id");
        ObjectNode body = NODES.objectNode();
        body.put("id", id);
        body.put("status", status(request.getStatus(), CURRENT_OR_DRAFT, "UpdateBlogPost"));
        body.put("title", request.getTitle());
        put(body, "spaceId", request.getSpaceId());
        putBody(body, request.getBody(), TEXT_BODY, "UpdateBlogPost");
        body.set("version", version(request.getExpectedVersion(), request.getVersionMessage()));
        putTime(body, "createdAt", request.hasCreatedAt(), request.getCreatedAt());
        JsonNode node = session.client().put("/api/v2/blogposts/" + id, NO_QUERY, body);
        return UpdateBlogPostResponse.newBuilder()
                .setBlogPost(valid(session.mapper().toBlogPost(node))).build();
    }

    static DeleteBlogPostResponse deleteBlogPost(Session session, DeleteBlogPostRequest request)
            throws IOException, InterruptedException {
        session.client().delete("/api/v2/blogposts/" + id(request.getId(), "id"),
                new Query().flag("purge", request.getPurge()).flag("draft", request.getDraft()).map());
        return DeleteBlogPostResponse.getDefaultInstance();
    }

    static UpdateTaskResponse updateTask(Session session, UpdateTaskRequest request)
            throws IOException, InterruptedException {
        String id = id(request.getId(), "id");
        ObjectNode body = NODES.objectNode();
        body.put("id", id);
        put(body, "localId", request.getLocalId());
        put(body, "spaceId", request.getSpaceId());
        put(body, "pageId", request.getPageId());
        put(body, "blogPostId", request.getBlogPostId());
        body.put("status", lower(request.getStatus(), "TASK_STATUS_", "status"));
        put(body, "createdBy", request.getCreatedBy());
        put(body, "assignedTo", request.getAssignedTo());
        put(body, "completedBy", request.getCompletedBy());
        putTime(body, "createdAt", request.hasCreatedAt(), request.getCreatedAt());
        putTime(body, "updatedAt", request.hasUpdatedAt(), request.getUpdatedAt());
        putTime(body, "dueAt", request.hasDueAt(), request.getDueAt());
        putTime(body, "completedAt", request.hasCompletedAt(), request.getCompletedAt());
        Query query = new Query();
        if (request.getBodyFormat() != BodyFormat.BODY_FORMAT_UNSPECIFIED) {
            query.put("body-format", ConfluenceRoutes.bodyFormat(request.getBodyFormat(),
                    ConfluenceRoutes.PRIMARY_BODY, "UpdateTask"));
        }
        JsonNode node = session.client().put("/api/v2/tasks/" + id, query.map(), body);
        return UpdateTaskResponse.newBuilder().setTask(valid(ContentMetadataMapper.toTask(node))).build();
    }

    static CreateContentPropertyResponse createContentProperty(Session session,
            CreateContentPropertyRequest request) throws IOException, InterruptedException {
        ObjectNode body = property(request.getKey(), request.getCustomKey(), request.getValue());
        JsonNode node = session.client().post(
                propertyOwner(request.getContent(), "CreateContentProperty") + "/properties",
                NO_QUERY, body);
        return CreateContentPropertyResponse.newBuilder()
                .setProperty(valid(ContentMetadataMapper.toContentProperty(node))).build();
    }

    static UpdateContentPropertyResponse updateContentProperty(Session session,
            UpdateContentPropertyRequest request) throws IOException, InterruptedException {
        ObjectNode body = property(request.getKey(), request.getCustomKey(), request.getValue());
        body.set("version", version(request.getExpectedVersion(), request.getVersionMessage()));
        JsonNode node = session.client().put(
                propertyOwner(request.getContent(), "UpdateContentProperty") + "/properties/"
                        + id(request.getPropertyId(), "property_id"), NO_QUERY, body);
        return UpdateContentPropertyResponse.newBuilder()
                .setProperty(valid(ContentMetadataMapper.toContentProperty(node))).build();
    }

    static DeleteContentPropertyResponse deleteContentProperty(Session session,
            DeleteContentPropertyRequest request) throws IOException, InterruptedException {
        session.client().delete(
                propertyOwner(request.getContent(), "DeleteContentProperty") + "/properties/"
                        + id(request.getPropertyId(), "property_id"), NO_QUERY);
        return DeleteContentPropertyResponse.getDefaultInstance();
    }

    static AddLabelsResponse addLabels(Session session, AddLabelsRequest request)
            throws IOException, InterruptedException {
        if (request.getLabelsCount() == 0) {
            throw invalid("labels is required");
        }
        ArrayNode body = NODES.arrayNode();
        for (LabelInput label : request.getLabelsList()) {
            body.addObject().put("prefix", labelPrefix(label.getPrefix()))
                    .put("name", requireId(label.getName(), "name"));
        }
        JsonNode node = session.client().post(labelPath(request.getContentId()), NO_QUERY, body);
        AddLabelsResponse.Builder response = AddLabelsResponse.newBuilder();
        node.path("results").forEach(label ->
                response.addLabels(valid(ContentMetadataMapper.toLabel(label))));
        return response.build();
    }

    static RemoveLabelResponse removeLabel(Session session, RemoveLabelRequest request)
            throws IOException, InterruptedException {
        session.client().delete(labelPath(request.getContentId()),
                new Query().put("name", requireId(request.getName(), "name")).map());
        return RemoveLabelResponse.getDefaultInstance();
    }

    /** The v1 label route of a piece of content. */
    private static String labelPath(String contentId) {
        return "/rest/api/content/" + id(contentId, "content_id") + "/label";
    }

    static MovePageResponse movePage(Session session, MovePageRequest request)
            throws IOException, InterruptedException {
        String pageId = id(request.getPageId(), "page_id");
        String position = lower(request.getPosition(), "MOVE_PAGE_POSITION_", "position");
        JsonNode node = session.client().put("/rest/api/content/" + pageId + "/move/" + position
                + "/" + id(request.getTargetId(), "target_id"), NO_QUERY, null);
        String moved = MapperSupport.scalar(node.path("pageId"));
        return MovePageResponse.newBuilder().setPageId(moved.isEmpty() ? pageId : moved).build();
    }

    static DeletePageTreeResponse deletePageTree(Session session, DeletePageTreeRequest request)
            throws IOException, InterruptedException {
        String path = "/rest/api/content/" + id(request.getPageId(), "page_id") + "/pageTree";
        JsonNode task = session.client().delete(path, NO_QUERY);
        return DeletePageTreeResponse.newBuilder().setTaskId(taskId(path, task)).build();
    }

    static RestoreContentVersionResponse restoreContentVersion(Session session,
            RestoreContentVersionRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.put("operationKey", "restore");
        body.putObject("params")
                .put("versionNumber", versionNumber(request.getVersionNumber()))
                .put("message", request.getMessage())
                .put("restoreTitle", request.getRestoreTitle());
        JsonNode node = session.client().post("/rest/api/content/"
                + id(request.getContentId(), "content_id") + "/version",
                new Query().put("expand", request.getIncludeCollaborators() ? "collaborators" : null)
                        .map(), body);
        return RestoreContentVersionResponse.newBuilder()
                .setVersion(ContentMetadataMapper.toV1Version(node)).build();
    }

    static DeleteContentVersionResponse deleteContentVersion(Session session,
            DeleteContentVersionRequest request) throws IOException, InterruptedException {
        session.client().delete("/rest/api/content/" + id(request.getContentId(), "content_id")
                + "/version/" + versionNumber(request.getVersionNumber()), NO_QUERY);
        return DeleteContentVersionResponse.getDefaultInstance();
    }

    private static int versionNumber(int number) {
        if (number < 1) {
            throw invalid("version_number must be at least 1, got " + number);
        }
        return number;
    }

    static PublishBlueprintDraftResponse publishBlueprintDraft(Session session,
            PublishBlueprintDraftRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.putObject("version").put("number", 1);
        body.put("title", requireId(request.getTitle(), "title"));
        body.put("type", "page");
        body.put("status", "current");
        if (!request.getSpaceKey().isEmpty()) {
            body.putObject("space").put("key", request.getSpaceKey());
        }
        if (!request.getParentId().isEmpty()) {
            if (request.getSpaceKey().isEmpty()) {
                throw invalid("parent_id needs space_key");
            }
            body.putArray("ancestors").addObject().put("id", request.getParentId());
        }
        String path = "/rest/api/content/blueprint/instance/"
                + id(request.getDraftId(), "draft_id");
        Map<String, String> query = Map.of("status", "draft");
        JsonNode node = request.getLegacyDraft() ? session.client().post(path, query, body)
                : session.client().put(path, query, body);
        return PublishBlueprintDraftResponse.newBuilder()
                .setPage(valid(copiedPage(session, path, node))).build();
    }

    static RedactPageResponse redactPage(Session session, RedactPageRequest request)
            throws IOException, InterruptedException {
        JsonNode node = session.client().post("/api/v2/pages/" + id(request.getId(), "id") + "/redact",
                NO_QUERY, redaction(request.hasCreatedAt(), request.getCreatedAt(),
                        request.hasCleanHistory(), request.getCleanHistory(),
                        request.hasVersionNumber(), request.getVersionNumber(),
                        request.getBodyRedactionsList(), request.getTitleRedactionsList()));
        return RedactPageResponse.newBuilder().setRedactions(valid(redactions(node))).build();
    }

    static RedactBlogPostResponse redactBlogPost(Session session, RedactBlogPostRequest request)
            throws IOException, InterruptedException {
        JsonNode node = session.client().post(
                "/api/v2/blogposts/" + id(request.getId(), "id") + "/redact",
                NO_QUERY, redaction(request.hasCreatedAt(), request.getCreatedAt(),
                        request.hasCleanHistory(), request.getCleanHistory(),
                        request.hasVersionNumber(), request.getVersionNumber(),
                        request.getBodyRedactionsList(), request.getTitleRedactionsList()));
        return RedactBlogPostResponse.newBuilder().setRedactions(valid(redactions(node))).build();
    }

    /** Sets a date-time member when the request carries one. */
    private static void putTime(ObjectNode object, String name, boolean set, Timestamp time) {
        if (set) {
            object.put(name, Instant.ofEpochSecond(time.getSeconds(), time.getNanos()).toString());
        }
    }

    /** {@code /api/v2/{content-type}/{id}} of a property owner; comments share one route. */
    private static String propertyOwner(ContentRef content, String route) {
        if (content.getType() == ContentType.CONTENT_TYPE_FOOTER_COMMENT
                || content.getType() == ContentType.CONTENT_TYPE_INLINE_COMMENT) {
            return "/api/v2/comments/" + id(content.getId(), "content id");
        }
        id(content.getId(), "content id");
        return ConfluenceRoutes.contentPath(content, PROPERTY_HOLDERS, route);
    }

    private static ObjectNode redaction(boolean hasCreatedAt, Timestamp createdAt,
            boolean hasCleanHistory, boolean cleanHistory, boolean hasVersion, int version,
            List<RedactionPointer> body, List<RedactionPointer> title) {
        if (!hasCreatedAt) {
            throw invalid("created_at is required");
        }
        ObjectNode json = NODES.objectNode();
        putTime(json, "createdAt", true, createdAt);
        if (hasCleanHistory) {
            json.put("cleanHistory", cleanHistory);
        }
        if (hasVersion) {
            json.put("versionNumber", version);
        }
        if (!body.isEmpty()) {
            json.putObject("body").set("redactions", pointers(body));
        }
        if (!title.isEmpty()) {
            json.putObject("title").set("redactions", pointers(title));
        }
        return json;
    }

    private static ArrayNode pointers(List<RedactionPointer> pointers) {
        ArrayNode array = NODES.arrayNode();
        for (RedactionPointer pointer : pointers) {
            ObjectNode entry = array.addObject();
            entry.put("pointer", pointer.getPointer());
            entry.put("from", pointer.getFrom());
            entry.put("to", pointer.getTo());
            if (pointer.hasReason()) {
                entry.put("reason", pointer.getReason());
            }
        }
        return array;
    }

    private static RedactionResponse redactions(JsonNode node) {
        RedactionResponse.Builder response = RedactionResponse.newBuilder();
        if (node.path("body").isObject()) {
            response.setBody(redactionSection(node.path("body")));
        }
        if (node.path("title").isObject()) {
            response.setTitle(redactionSection(node.path("title")));
        }
        return response.build();
    }

    private static RedactionSectionResponse redactionSection(JsonNode node) {
        RedactionSectionResponse.Builder section = RedactionSectionResponse.newBuilder();
        for (JsonNode entry : node.path("redactions")) {
            section.addRedactions(Redaction.newBuilder()
                    .setPointer(entry.path("pointer").asString(""))
                    .setFrom(entry.path("from").asInt(0))
                    .setTo(entry.path("to").asInt(0))
                    .setReason(entry.path("reason").asString(""))
                    .setRedactionId(entry.path("redactionId").asString("")));
        }
        return section.build();
    }
}
