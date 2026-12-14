package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceHandlers.Session;
import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;
import com.google.protobuf.ProtocolMessageEnum;
import java.io.IOException;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Set;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.WriteRequests.CURRENT;
import static ai.pipestream.confluence.WriteRequests.CURRENT_OR_DRAFT;
import static ai.pipestream.confluence.WriteRequests.NODES;
import static ai.pipestream.confluence.WriteRequests.NO_QUERY;
import static ai.pipestream.confluence.WriteRequests.id;
import static ai.pipestream.confluence.WriteRequests.lower;
import static ai.pipestream.confluence.WriteRequests.optionalStatus;
import static ai.pipestream.confluence.WriteRequests.put;
import static ai.pipestream.confluence.WriteRequests.putBody;
import static ai.pipestream.confluence.WriteRequests.status;
import static ai.pipestream.confluence.WriteRequests.upper;
import static ai.pipestream.confluence.WriteRequests.valid;
import static ai.pipestream.confluence.WriteRequests.version;

/** Writes to custom content, databases, folders, whiteboards, Smart Links and attachments. */
final class ContentTreeWrites {

    private ContentTreeWrites() {
    }

    /** Body formats custom content accepts. */
    private static final Set<ContentBody.FormatCase> CUSTOM_BODY = EnumSet.of(
            ContentBody.FormatCase.ADF, ContentBody.FormatCase.STORAGE, ContentBody.FormatCase.RAW);

    static CreateCustomContentResponse createCustomContent(Session session,
            CreateCustomContentRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.put("type", request.getType());
        put(body, "status", optionalStatus(request.getStatus(), CURRENT_OR_DRAFT, "CreateCustomContent"));
        put(body, "spaceId", request.getSpaceId());
        put(body, "pageId", request.getPageId());
        put(body, "blogPostId", request.getBlogPostId());
        put(body, "customContentId", request.getCustomContentId());
        body.put("title", request.getTitle());
        putBody(body, request.getBody(), CUSTOM_BODY, "CreateCustomContent");
        JsonNode node = session.client().post("/api/v2/custom-content", NO_QUERY, body);
        return CreateCustomContentResponse.newBuilder()
                .setCustomContent(valid(session.mapper().toCustomContent(node))).build();
    }

    static UpdateCustomContentResponse updateCustomContent(Session session,
            UpdateCustomContentRequest request) throws IOException, InterruptedException {
        String id = id(request.getId(), "id");
        ObjectNode body = NODES.objectNode();
        body.put("id", id);
        body.put("type", request.getType());
        body.put("status", status(request.getStatus(), CURRENT, "UpdateCustomContent"));
        put(body, "spaceId", request.getSpaceId());
        put(body, "pageId", request.getPageId());
        put(body, "blogPostId", request.getBlogPostId());
        put(body, "customContentId", request.getCustomContentId());
        body.put("title", request.getTitle());
        putBody(body, request.getBody(), CUSTOM_BODY, "UpdateCustomContent");
        body.set("version", version(request.getExpectedVersion(), request.getVersionMessage()));
        JsonNode node = session.client().put("/api/v2/custom-content/" + id, NO_QUERY, body);
        return UpdateCustomContentResponse.newBuilder()
                .setCustomContent(valid(session.mapper().toCustomContent(node))).build();
    }

    static DeleteCustomContentResponse deleteCustomContent(Session session,
            DeleteCustomContentRequest request) throws IOException, InterruptedException {
        session.client().delete("/api/v2/custom-content/" + id(request.getId(), "id"),
                new Query().flag("purge", request.getPurge()).map());
        return DeleteCustomContentResponse.getDefaultInstance();
    }

    static CreateDatabaseResponse createDatabase(Session session, CreateDatabaseRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = treeNode(request.getSpaceId(), request.getTitle(), request.getParentId());
        JsonNode node = session.client().post("/api/v2/databases",
                new Query().flag("private", request.getPrivate()).map(), body);
        return CreateDatabaseResponse.newBuilder()
                .setDatabase(valid(session.mapper().toDatabase(node))).build();
    }

    static DeleteDatabaseResponse deleteDatabase(Session session, DeleteDatabaseRequest request)
            throws IOException, InterruptedException {
        session.client().delete("/api/v2/databases/" + id(request.getId(), "id"), NO_QUERY);
        return DeleteDatabaseResponse.getDefaultInstance();
    }

    static CreateFolderResponse createFolder(Session session, CreateFolderRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = treeNode(request.getSpaceId(), request.getTitle(), request.getParentId());
        JsonNode node = session.client().post("/api/v2/folders", NO_QUERY, body);
        return CreateFolderResponse.newBuilder().setFolder(valid(session.mapper().toFolder(node)))
                .build();
    }

    static DeleteFolderResponse deleteFolder(Session session, DeleteFolderRequest request)
            throws IOException, InterruptedException {
        session.client().delete("/api/v2/folders/" + id(request.getId(), "id"), NO_QUERY);
        return DeleteFolderResponse.getDefaultInstance();
    }

    static CreateWhiteboardResponse createWhiteboard(Session session, CreateWhiteboardRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = treeNode(request.getSpaceId(), request.getTitle(), request.getParentId());
        if (request.getTemplateKey() != WhiteboardTemplateKey.WHITEBOARD_TEMPLATE_KEY_UNSPECIFIED) {
            body.put("templateKey", kebab(request.getTemplateKey(), "WHITEBOARD_TEMPLATE_KEY_",
                    "template_key"));
        }
        if (request.getLocale() != WhiteboardLocale.WHITEBOARD_LOCALE_UNSPECIFIED) {
            String locale = upper(request.getLocale(), "WHITEBOARD_LOCALE_", "locale");
            int split = locale.indexOf('_');
            body.put("locale", locale.substring(0, split).toLowerCase(Locale.ROOT) + "-"
                    + locale.substring(split + 1));
        }
        JsonNode node = session.client().post("/api/v2/whiteboards",
                new Query().flag("private", request.getPrivate()).map(), body);
        return CreateWhiteboardResponse.newBuilder()
                .setWhiteboard(valid(session.mapper().toWhiteboard(node))).build();
    }

    static DeleteWhiteboardResponse deleteWhiteboard(Session session, DeleteWhiteboardRequest request)
            throws IOException, InterruptedException {
        session.client().delete("/api/v2/whiteboards/" + id(request.getId(), "id"), NO_QUERY);
        return DeleteWhiteboardResponse.getDefaultInstance();
    }

    static CreateSmartLinkResponse createSmartLink(Session session, CreateSmartLinkRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = treeNode(request.getSpaceId(), request.getTitle(), request.getParentId());
        put(body, "embedUrl", request.getEmbedUrl());
        JsonNode node = session.client().post("/api/v2/embeds", NO_QUERY, body);
        return CreateSmartLinkResponse.newBuilder()
                .setSmartLink(valid(session.mapper().toSmartLink(node))).build();
    }

    static DeleteSmartLinkResponse deleteSmartLink(Session session, DeleteSmartLinkRequest request)
            throws IOException, InterruptedException {
        session.client().delete("/api/v2/embeds/" + id(request.getId(), "id"), NO_QUERY);
        return DeleteSmartLinkResponse.getDefaultInstance();
    }

    static DeleteAttachmentResponse deleteAttachment(Session session, DeleteAttachmentRequest request)
            throws IOException, InterruptedException {
        session.client().delete("/api/v2/attachments/" + id(request.getId(), "id"),
                new Query().flag("purge", request.getPurge()).map());
        return DeleteAttachmentResponse.getDefaultInstance();
    }

    static UpdateAttachmentPropertiesResponse updateAttachmentProperties(Session session,
            UpdateAttachmentPropertiesRequest request) throws IOException, InterruptedException {
        String attachmentId = id(request.getAttachmentId(), "attachment_id");
        if (request.getExpectedVersion() < 1) {
            throw invalid("expected_version must be at least 1, got " + request.getExpectedVersion());
        }
        ObjectNode body = NODES.objectNode();
        body.put("id", attachmentId);
        body.put("type", "attachment");
        put(body, "title", request.getTitle());
        ObjectNode metadata = NODES.objectNode();
        put(metadata, "mediaType", request.getMediaType());
        put(metadata, "comment", request.getComment());
        if (!metadata.isEmpty()) {
            body.set("metadata", metadata);
        }
        ObjectNode version = body.putObject("version");
        version.put("number", request.getExpectedVersion() + 1);
        if (request.getMinorEdit()) {
            version.put("minorEdit", true);
        }
        if (request.hasNewContainer()) {
            ContentRef container = request.getNewContainer();
            String containerId = id(container.getId(), "new_container.id");
            String type = switch (container.getType()) {
                case CONTENT_TYPE_PAGE -> "page";
                case CONTENT_TYPE_BLOG_POST -> "blogpost";
                case CONTENT_TYPE_CUSTOM_CONTENT -> requireId(session.client()
                        .get("/api/v2/custom-content/" + containerId).path("type").asString(""),
                        "the type of custom content " + containerId);
                default -> throw invalid("new_container must be a page, blog post or custom content");
            };
            body.putObject("container").put("id", containerId).put("type", type);
        }
        JsonNode node = session.client().put("/rest/api/content/"
                + id(request.getContentId(), "content_id") + "/child/attachment/" + attachmentId,
                NO_QUERY, body);
        return UpdateAttachmentPropertiesResponse.newBuilder()
                .setAttachment(valid(WriteHandlers.storedAttachment(session, node))).build();
    }

    /** The create body shared by databases, folders, whiteboards and Smart Links. */
    private static ObjectNode treeNode(String spaceId, String title, String parentId) {
        ObjectNode body = NODES.objectNode();
        body.put("spaceId", requireId(spaceId, "space_id"));
        put(body, "title", title);
        put(body, "parentId", parentId);
        return body;
    }

    private static String kebab(ProtocolMessageEnum value, String prefix, String field) {
        return lower(value, prefix, field).replace('_', '-');
    }
}
