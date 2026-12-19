package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ContentTemplate;
import ai.pipestream.confluence.v1.TemplateOrigin;
import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.BlogPostContentStatus;
import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.BodyType;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.ContentStatus;
import ai.pipestream.confluence.v1.CustomContent;
import ai.pipestream.confluence.v1.DataPolicy;
import ai.pipestream.confluence.v1.Database;
import ai.pipestream.confluence.v1.Folder;
import ai.pipestream.confluence.v1.IncludeExpansion;
import ai.pipestream.confluence.v1.InlineCommentProperties;
import ai.pipestream.confluence.v1.InlineCommentResolutionStatus;
import ai.pipestream.confluence.v1.Like;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.ParentContentType;
import ai.pipestream.confluence.v1.SmartLink;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceDescription;
import ai.pipestream.confluence.v1.SpaceIcon;
import ai.pipestream.confluence.v1.SpaceStatus;
import ai.pipestream.confluence.v1.SpaceType;
import ai.pipestream.confluence.v1.WebResourceBatch;
import ai.pipestream.confluence.v1.WebResources;
import ai.pipestream.confluence.v1.Whiteboard;
import tools.jackson.databind.JsonNode;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

import static ai.pipestream.confluence.ContentMetadataMapper.toLabel;
import static ai.pipestream.confluence.MapperSupport.hasText;
import static ai.pipestream.confluence.MapperSupport.scalar;
import static ai.pipestream.confluence.MapperSupport.setBody;
import static ai.pipestream.confluence.MapperSupport.setTimestamp;
import static ai.pipestream.confluence.MapperSupport.setVersion;
import static ai.pipestream.confluence.MapperSupport.text;
import static ai.pipestream.confluence.MapperSupport.timestamp;
import static ai.pipestream.confluence.MapperSupport.toBodyType;
import static ai.pipestream.confluence.MapperSupport.wireEnum;

/**
 * Maps the Confluence Cloud REST answers that carry a link to their protos: spaces, pages,
 * blog posts, comments, attachments, whiteboards, databases, folders, custom content, Smart
 * Links, data policies and templates. It is bound to one tenant, so {@code web_url} and
 * {@code download_url} come out absolute. Every method is null-tolerant (missing fields stay
 * unset), and an unknown enum wire value maps to the {@code UNSPECIFIED} member.
 *
 * <p>Answers without a link are mapped by the static subject mappers:
 * {@link ContentMetadataMapper}, {@link CollaborationMapper}, {@link PeopleMapper},
 * {@link PermissionMapper}, {@link DatabaseDataMapper} and {@link ConfluenceSiteMapper};
 * {@link MapperSupport} holds the field readers, bodies, timestamps and property values they
 * share.</p>
 */
public final class ConfluenceMapper {

    private final String baseUrl;
    private final String basePath;
    private final String origin;

    /**
     * Creates a mapper bound to one tenant origin.
     *
     * @param baseUrl the tenant base URL including {@code /wiki} (e.g.
     *        {@code https://pipestreamai.atlassian.net/wiki}); used to compose
     *        absolute {@code web_url} / {@code download_url} values
     */
    public ConfluenceMapper(String baseUrl) {
        this.baseUrl = Strings.stripTrailingSlashes(Objects.requireNonNull(baseUrl, "baseUrl"));
        URI uri = URI.create(this.baseUrl);
        this.basePath = uri.getPath() == null ? "" : uri.getPath();
        this.origin = uri.getScheme() + "://" + uri.getAuthority();
    }

    /**
     * Maps a REST v2 {@code Space} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    public Space toSpace(JsonNode node) {
        Space.Builder b = Space.newBuilder()
                .setId(text(node, "id"))
                .setKey(text(node, "key"))
                .setName(text(node, "name"))
                .setType(wireEnum(SpaceType.class, "SPACE_TYPE_", text(node, "type"),
                        SpaceType.SPACE_TYPE_UNSPECIFIED))
                .setStatus(wireEnum(SpaceStatus.class, "SPACE_STATUS_", text(node, "status"),
                        SpaceStatus.SPACE_STATUS_UNSPECIFIED))
                .setAuthorId(text(node, "authorId"))
                .setSpaceOwnerId(text(node, "spaceOwnerId"))
                .setCurrentActiveAlias(text(node, "currentActiveAlias"))
                .setHomepageId(text(node, "homepageId"));
        setTimestamp(node, "createdAt", b::setCreatedAt);
        JsonNode description = node.path("description");
        if (description.isObject()) {
            b.setDescription(toSpaceDescription(description));
        }
        JsonNode icon = node.path("icon");
        if (icon.isObject()) {
            b.setIcon(SpaceIcon.newBuilder()
                    .setPath(text(icon, "path"))
                    .setApiDownloadUrl(absolute(text(icon, "apiDownloadLink")))
                    .build());
        }
        b.setWebUrl(absolute(webui(node)));
        applyIncludes(b, node);
        return b.build();
    }

    private SpaceDescription toSpaceDescription(JsonNode node) {
        SpaceDescription.Builder b = SpaceDescription.newBuilder();
        JsonNode plain = node.path("plain");
        if (plain.isObject()) {
            b.setPlain(toBodyType(plain, BodyFormat.BODY_FORMAT_PLAIN_TEXT));
        }
        JsonNode view = node.path("view");
        if (view.isObject()) {
            b.setView(toBodyType(view, BodyFormat.BODY_FORMAT_RENDERED_XHTML));
        }
        return b.build();
    }

    /**
     * Maps a REST v2 {@code Page} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    public Page toPage(JsonNode node) {
        Page.Builder b = Page.newBuilder()
                .setId(text(node, "id"))
                .setStatus(wireEnum(ContentStatus.class, "CONTENT_STATUS_", text(node, "status"),
                        ContentStatus.CONTENT_STATUS_UNSPECIFIED))
                .setTitle(text(node, "title"))
                .setSpaceId(text(node, "spaceId"))
                .setParentId(text(node, "parentId"))
                .setParentType(wireEnum(ParentContentType.class, "PARENT_CONTENT_TYPE_",
                        text(node, "parentType"), ParentContentType.PARENT_CONTENT_TYPE_UNSPECIFIED))
                .setAuthorId(text(node, "authorId"));
        if (hasText(node, "subtype")) {
            b.setSubtype(text(node, "subtype"));
        }
        if (hasText(node, "ownerId")) {
            b.setOwnerId(text(node, "ownerId"));
        }
        if (hasText(node, "lastOwnerId")) {
            b.setLastOwnerId(text(node, "lastOwnerId"));
        }
        if (node.path("position").isIntegralNumber()) {
            b.setPosition(node.path("position").intValue());
        }
        setTimestamp(node, "createdAt", b::setCreatedAt);
        setVersion(node, b::setVersion);
        setBody(node, b::setBody);
        b.setWebUrl(absolute(webui(node)));
        b.addAllCollaboratorAccountIds(collaboratorIds(node));
        if (node.path("webResources").isObject()) {
            b.setWebResources(toWebResources(node.path("webResources")));
        }
        applyIncludes(b, node);
        return b.build();
    }

    /**
     * Maps a REST v2 {@code BlogPost} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    public BlogPost toBlogPost(JsonNode node) {
        BlogPost.Builder b = BlogPost.newBuilder()
                .setId(text(node, "id"))
                .setStatus(wireEnum(BlogPostContentStatus.class, "BLOG_POST_CONTENT_STATUS_",
                        text(node, "status"), BlogPostContentStatus.BLOG_POST_CONTENT_STATUS_UNSPECIFIED))
                .setTitle(text(node, "title"))
                .setSpaceId(text(node, "spaceId"))
                .setAuthorId(text(node, "authorId"));
        setTimestamp(node, "createdAt", b::setCreatedAt);
        setVersion(node, b::setVersion);
        setBody(node, b::setBody);
        b.setWebUrl(absolute(webui(node)));
        b.addAllCollaboratorAccountIds(collaboratorIds(node));
        if (node.path("webResources").isObject()) {
            b.setWebResources(toWebResources(node.path("webResources")));
        }
        applyIncludes(b, node);
        return b.build();
    }

    /**
     * Maps a REST v2 {@code Comment} JSON object to the domain proto.
     * One proto covers footer and inline comments; inline-only fields stay
     * unset on footer comments.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    public Comment toComment(JsonNode node) {
        return toComment(node, CommentKind.COMMENT_KIND_UNSPECIFIED);
    }

    /**
     * Maps a REST v2 {@code Comment} JSON object read from a footer or inline
     * route. The API does not echo the kind, so the caller passes it.
     *
     * @param node the API object
     * @param kind the kind of the route the comment was read from
     * @return the proto; missing fields stay unset
     */
    public Comment toComment(JsonNode node, CommentKind kind) {
        Comment.Builder b = Comment.newBuilder()
                .setId(text(node, "id"))
                .setStatus(wireEnum(ContentStatus.class, "CONTENT_STATUS_", text(node, "status"),
                        ContentStatus.CONTENT_STATUS_UNSPECIFIED))
                .setTitle(text(node, "title"))
                .setBlogPostId(text(node, "blogPostId"))
                .setPageId(text(node, "pageId"))
                .setAttachmentId(text(node, "attachmentId"))
                .setCustomContentId(text(node, "customContentId"))
                .setParentCommentId(text(node, "parentCommentId"))
                .setResolutionStatus(wireEnum(InlineCommentResolutionStatus.class,
                        "INLINE_COMMENT_RESOLUTION_STATUS_", text(node, "resolutionStatus"),
                        InlineCommentResolutionStatus.INLINE_COMMENT_RESOLUTION_STATUS_UNSPECIFIED))
                .setKind(kind);
        setVersion(node, b::setVersion);
        setBody(node, b::setBody);
        if (hasText(node, "resolutionLastModifierId")) {
            b.setResolutionLastModifierId(text(node, "resolutionLastModifierId"));
        }
        if (hasText(node, "resolutionLastModifiedAt")) {
            Timestamp at = timestamp(text(node, "resolutionLastModifiedAt"));
            if (at != null) {
                b.setResolutionLastModifiedAt(at);
            }
        }
        // Inline list responses carry the highlighted-text properties under
        // "properties" (single reads reuse that name for content properties).
        JsonNode inline = node.path("properties");
        if (!inline.has("inlineMarkerRef") && !inline.has("inlineOriginalSelection")) {
            inline = node.path("inlineProperties");
        }
        if (inline.isObject() && (inline.has("inlineMarkerRef")
                || inline.has("inlineOriginalSelection"))) {
            b.setInlineProperties(InlineCommentProperties.newBuilder()
                    .setInlineMarkerRef(text(inline, "inlineMarkerRef"))
                    .setInlineOriginalSelection(text(inline, "inlineOriginalSelection"))
                    .build());
        }
        b.setWebUrl(absolute(webui(node)));
        applyIncludes(b, node);
        return b.build();
    }

    /**
     * Maps a REST v2 {@code Attachment} JSON object to the domain proto.
     * Bytes are not part of the API object: {@code content} stays unset, and
     * the binary is read with {@link ConfluenceClient#openAttachmentStream}.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    public Attachment toAttachment(JsonNode node) {
        Attachment.Builder b = Attachment.newBuilder()
                .setId(text(node, "id"))
                .setStatus(wireEnum(ContentStatus.class, "CONTENT_STATUS_", text(node, "status"),
                        ContentStatus.CONTENT_STATUS_UNSPECIFIED))
                .setTitle(text(node, "title"))
                .setPageId(text(node, "pageId"))
                .setBlogPostId(text(node, "blogPostId"))
                .setCustomContentId(text(node, "customContentId"))
                .setMediaType(text(node, "mediaType"))
                .setMediaTypeDescription(text(node, "mediaTypeDescription"))
                .setComment(text(node, "comment"))
                .setFileId(text(node, "fileId"))
                .setFileSize(node.path("fileSize").isIntegralNumber()
                        ? node.path("fileSize").longValue() : 0L);
        setTimestamp(node, "createdAt", b::setCreatedAt);
        setVersion(node, b::setVersion);
        // Attachments carry their links as direct fields as well as _links;
        // the direct fields win.
        String webui = hasText(node, "webuiLink") ? text(node, "webuiLink") : webui(node);
        b.setWebUrl(absolute(webui));
        String download = hasText(node, "downloadLink") ? text(node, "downloadLink")
                : text(node.path("_links"), "download");
        b.setDownloadUrl(absolute(download));
        b.addAllCollaboratorAccountIds(collaboratorIds(node));
        applyIncludes(b, node);
        return b.build();
    }

    /**
     * Maps a REST v2 {@code Whiteboard} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    public Whiteboard toWhiteboard(JsonNode node) {
        Whiteboard.Builder b = Whiteboard.newBuilder()
                .setId(text(node, "id"))
                .setType(text(node, "type"))
                .setStatus(wireEnum(ContentStatus.class, "CONTENT_STATUS_", text(node, "status"),
                        ContentStatus.CONTENT_STATUS_UNSPECIFIED))
                .setTitle(text(node, "title"))
                .setParentId(text(node, "parentId"))
                .setParentType(wireEnum(ParentContentType.class, "PARENT_CONTENT_TYPE_",
                        text(node, "parentType"), ParentContentType.PARENT_CONTENT_TYPE_UNSPECIFIED))
                .setAuthorId(text(node, "authorId"))
                .setOwnerId(text(node, "ownerId"))
                .setSpaceId(text(node, "spaceId"));
        if (node.path("position").isIntegralNumber()) {
            b.setPosition(node.path("position").intValue());
        }
        setTimestamp(node, "createdAt", b::setCreatedAt);
        setVersion(node, b::setVersion);
        b.setWebUrl(absolute(webui(node)));
        b.addAllCollaboratorAccountIds(collaboratorIds(node));
        applyIncludes(b, node);
        return b.build();
    }

    /**
     * Maps a REST v2 {@code Database} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    public Database toDatabase(JsonNode node) {
        Database.Builder b = Database.newBuilder()
                .setId(text(node, "id"))
                .setType(text(node, "type"))
                .setStatus(wireEnum(ContentStatus.class, "CONTENT_STATUS_", text(node, "status"),
                        ContentStatus.CONTENT_STATUS_UNSPECIFIED))
                .setTitle(text(node, "title"))
                .setParentId(text(node, "parentId"))
                .setParentType(wireEnum(ParentContentType.class, "PARENT_CONTENT_TYPE_",
                        text(node, "parentType"), ParentContentType.PARENT_CONTENT_TYPE_UNSPECIFIED))
                .setAuthorId(text(node, "authorId"))
                .setOwnerId(text(node, "ownerId"))
                .setSpaceId(text(node, "spaceId"));
        if (node.path("position").isIntegralNumber()) {
            b.setPosition(node.path("position").intValue());
        }
        setTimestamp(node, "createdAt", b::setCreatedAt);
        setVersion(node, b::setVersion);
        b.setWebUrl(absolute(webui(node)));
        b.addAllCollaboratorAccountIds(collaboratorIds(node));
        applyIncludes(b, node);
        return b.build();
    }

    /**
     * Maps a REST v2 {@code Folder} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    public Folder toFolder(JsonNode node) {
        Folder.Builder b = Folder.newBuilder()
                .setId(text(node, "id"))
                .setType(text(node, "type"))
                .setStatus(wireEnum(ContentStatus.class, "CONTENT_STATUS_", text(node, "status"),
                        ContentStatus.CONTENT_STATUS_UNSPECIFIED))
                .setTitle(text(node, "title"))
                .setParentId(text(node, "parentId"))
                .setParentType(wireEnum(ParentContentType.class, "PARENT_CONTENT_TYPE_",
                        text(node, "parentType"), ParentContentType.PARENT_CONTENT_TYPE_UNSPECIFIED))
                .setAuthorId(text(node, "authorId"))
                .setOwnerId(text(node, "ownerId"))
                .setSpaceId(text(node, "spaceId"));
        if (node.path("position").isIntegralNumber()) {
            b.setPosition(node.path("position").intValue());
        }
        setTimestamp(node, "createdAt", b::setCreatedAt);
        setVersion(node, b::setVersion);
        b.setWebUrl(absolute(webui(node)));
        b.addAllCollaboratorAccountIds(collaboratorIds(node));
        applyIncludes(b, node);
        return b.build();
    }

    /**
     * Maps a REST v2 {@code CustomContent} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    public CustomContent toCustomContent(JsonNode node) {
        CustomContent.Builder b = CustomContent.newBuilder()
                .setId(text(node, "id"))
                .setType(text(node, "type"))
                .setStatus(wireEnum(ContentStatus.class, "CONTENT_STATUS_", text(node, "status"),
                        ContentStatus.CONTENT_STATUS_UNSPECIFIED))
                .setTitle(text(node, "title"))
                .setSpaceId(text(node, "spaceId"))
                .setPageId(text(node, "pageId"))
                .setBlogPostId(text(node, "blogPostId"))
                .setCustomContentId(text(node, "customContentId"))
                .setAuthorId(text(node, "authorId"));
        setTimestamp(node, "createdAt", b::setCreatedAt);
        setVersion(node, b::setVersion);
        setBody(node, b::setBody);
        b.setWebUrl(absolute(webui(node)));
        b.addAllCollaboratorAccountIds(collaboratorIds(node));
        applyIncludes(b, node);
        return b.build();
    }

    /**
     * The account ids of {@code collaborators} ({@code include-collaborators}):
     * an array of {@code {accountId}} objects; empty when absent.
     *
     * @param node the content object
     * @return the account ids, in API order
     */
    static List<String> collaboratorIds(JsonNode node) {
        List<String> ids = new ArrayList<>();
        node.path("collaborators").forEach(c -> {
            if (hasText(c, "accountId")) {
                ids.add(text(c, "accountId"));
            }
        });
        return ids;
    }

    /**
     * Maps the {@code webResources} object ({@code include-webresources}).
     *
     * @param node the {@code webResources} object
     * @return the proto
     */
    static WebResources toWebResources(JsonNode node) {
        WebResources.Builder b = WebResources.newBuilder().setTags(text(node, "tags"));
        if (node.path("superbatch").isObject()) {
            b.setSuperbatch(WebResourceBatch.newBuilder()
                    .setTags(text(node.path("superbatch"), "tags")));
        }
        return b.build();
    }

    /**
     * Maps a REST v2 {@code SmartLink} ({@code /embeds/{id}}) JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    public SmartLink toSmartLink(JsonNode node) {
        SmartLink.Builder b = SmartLink.newBuilder()
                .setId(text(node, "id"))
                .setType(text(node, "type"))
                .setStatus(wireEnum(ContentStatus.class, "CONTENT_STATUS_", text(node, "status"),
                        ContentStatus.CONTENT_STATUS_UNSPECIFIED))
                .setTitle(text(node, "title"))
                .setParentId(text(node, "parentId"))
                .setParentType(wireEnum(ParentContentType.class, "PARENT_CONTENT_TYPE_",
                        text(node, "parentType"), ParentContentType.PARENT_CONTENT_TYPE_UNSPECIFIED))
                .setAuthorId(text(node, "authorId"))
                .setOwnerId(text(node, "ownerId"))
                .setEmbedUrl(text(node, "embedUrl"))
                .setSpaceId(text(node, "spaceId"));
        if (node.path("position").isIntegralNumber()) {
            b.setPosition(node.path("position").intValue());
        }
        setTimestamp(node, "createdAt", b::setCreatedAt);
        setVersion(node, b::setVersion);
        b.setWebUrl(absolute(webui(node)));
        b.addAllCollaboratorAccountIds(collaboratorIds(node));
        applyIncludes(b, node);
        return b.build();
    }

    /**
     * Maps one {@code /data-policies/spaces} entry.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    public DataPolicy toDataPolicy(JsonNode node) {
        DataPolicy.Builder b = DataPolicy.newBuilder()
                .setId(text(node, "id"))
                .setKey(text(node, "key"))
                .setName(text(node, "name"))
                .setAnyContentBlocked(node.path("dataPolicy").path("anyContentBlocked").asBoolean(false));
        if (node.path("description").isObject()) {
            b.setDescription(toSpaceDescription(node.path("description")));
        }
        JsonNode icon = node.path("icon");
        if (icon.isObject()) {
            b.setIcon(SpaceIcon.newBuilder()
                    .setPath(text(icon, "path"))
                    .setApiDownloadUrl(absolute(text(icon, "apiDownloadLink"))));
        }
        b.setWebUrl(absolute(webui(node)));
        return b.build();
    }

    /**
     * Copies the {@code include-*} expansions present on a single-entity read
     * into the matching repeated fields of the builder, by field name. A
     * field the message does not declare is skipped, so one routine serves
     * every content kind. Space properties land in {@code space_properties}.
     *
     * @param b the builder of the mapped entity
     * @param node the API object
     */
    void applyIncludes(Message.Builder b, JsonNode node) {
        Descriptors.Descriptor type = b.getDescriptorForType();
        boolean space = type.getName().equals("Space");
        addEach(b, "labels", node.path("labels"), IncludeExpansion.INCLUDE_EXPANSION_LABELS,
                ContentMetadataMapper::toLabel);
        addEach(b, "operations", node.path("operations"), IncludeExpansion.INCLUDE_EXPANSION_OPERATIONS,
                MapperSupport::toOperation);
        addEach(b, "likes", node.path("likes"), IncludeExpansion.INCLUDE_EXPANSION_LIKES,
                like -> Like.newBuilder().setAccountId(text(like, "accountId")).build());
        addEach(b, "versions", node.path("versions"), IncludeExpansion.INCLUDE_EXPANSION_VERSIONS,
                ContentMetadataMapper::toVersion);
        addEach(b, "direct_children", node.path("directChildren"),
                IncludeExpansion.INCLUDE_EXPANSION_DIRECT_CHILDREN, ContentMetadataMapper::toTreeEntry);
        if (space) {
            addEach(b, "space_properties", node.path("properties"),
                    IncludeExpansion.INCLUDE_EXPANSION_PROPERTIES, ContentMetadataMapper::toSpaceProperty);
            addEach(b, "permissions", node.path("permissions"),
                    IncludeExpansion.INCLUDE_EXPANSION_PERMISSIONS, PermissionMapper::toSpacePermissionAssignment);
            addEach(b, "role_assignments", node.path("roleAssignments"),
                    IncludeExpansion.INCLUDE_EXPANSION_ROLE_ASSIGNMENTS, PermissionMapper::toSpaceRoleAssignment);
        } else {
            addEach(b, "properties", node.path("properties"),
                    IncludeExpansion.INCLUDE_EXPANSION_PROPERTIES, ContentMetadataMapper::toContentProperty);
        }
        Descriptors.FieldDescriptor favorited = type.findFieldByName("is_favorited_by_current_user");
        if (favorited != null && node.path("isFavoritedByCurrentUser").isBoolean()) {
            b.setField(favorited, node.path("isFavoritedByCurrentUser").asBoolean());
        }
    }

    /**
     * An include expansion is {@code {results: [...], meta: {hasMore, cursor}}};
     * anything else is not an expansion. A preview upstream cut short
     * ({@code meta.hasMore}) is recorded in {@code truncated_includes}; the
     * paging cursor is transport and is dropped.
     */
    private static void addEach(Message.Builder b, String fieldName, JsonNode expansion,
            IncludeExpansion kind, Function<JsonNode, Message> map) {
        Descriptors.FieldDescriptor field = b.getDescriptorForType().findFieldByName(fieldName);
        JsonNode results = expansion.path("results");
        if (field == null || !field.isRepeated() || !results.isArray()) {
            return;
        }
        results.forEach(item -> b.addRepeatedField(field, map.apply(item)));
        Descriptors.FieldDescriptor truncated =
                b.getDescriptorForType().findFieldByName("truncated_includes");
        if (truncated != null && expansion.path("meta").path("hasMore").asBoolean(false)) {
            b.addRepeatedField(truncated, kind.getValueDescriptor());
        }
    }

    /**
     * Composes an absolute URL from a server-relative path. Confluence Cloud
     * returns {@code webui} links without the {@code /wiki} prefix and
     * {@code _links.next} with it, so both forms are handled: paths already
     * carrying the base path resolve against the origin, bare paths against
     * the full base URL.
     *
     * @param url a relative or absolute URL, or blank
     * @return the absolute URL, or empty when {@code url} is blank
     */
    public String absolute(String url) {
        if (url == null || url.isBlank()) {
            return "";
        }
        if (url.startsWith("http")) {
            return url;
        }
        String path = url.startsWith("/") ? url : "/" + url;
        if (!basePath.isEmpty() && path.startsWith(basePath + "/")) {
            return origin + path;
        }
        return baseUrl + path;
    }

    /**
     * The path of a URL under the tenant base URL, so that a client whose
     * REST calls go to another base (an API gateway) resolves it there. A URL
     * outside the tenant base URL is returned unchanged.
     *
     * @param url an absolute or relative URL, or blank
     * @return the part of {@code url} after the tenant base URL, starting with
     *         {@code /}, or {@code url} itself
     */
    public String siteRelative(String url) {
        if (url == null || !url.startsWith(baseUrl + "/")) {
            return url;
        }
        return url.substring(baseUrl.length());
    }

    private static String webui(JsonNode node) {
        return text(node.path("_links"), "webui");
    }

    /**
     * Maps a v1 {@code ContentTemplate} or {@code BlueprintTemplate}.
     *
     * @param node the API object
     * @return the template; the body is set when the answer carries one
     */
    public ContentTemplate toContentTemplate(JsonNode node) {
        ContentTemplate.Builder template = ContentTemplate.newBuilder()
                .setTemplateId(scalar(node.path("templateId")))
                .setReferencingBlueprint(text(node, "referencingBlueprint"))
                .setName(text(node, "name")).setDescription(text(node, "description"))
                .setSpaceKey(text(node.path("space"), "key"))
                .setTemplateType(text(node, "templateType"))
                .setEditorVersion(text(node, "editorVersion"));
        JsonNode origin = node.path("originalTemplate");
        if (origin.isObject()) {
            template.setOriginalTemplate(TemplateOrigin.newBuilder()
                    .setPluginKey(text(origin, "pluginKey")).setModuleKey(text(origin, "moduleKey")));
        }
        node.path("labels").forEach(label -> template.addLabels(toLabel(label)));
        setBody(node, template::setBody);
        return template.build();
    }

    /**
     * Maps a v1 {@code Space}, as a space update answers it.
     *
     * @param node the API object
     * @return the space
     */
    public Space toSpaceV1(JsonNode node) {
        Space.Builder space = Space.newBuilder().setId(scalar(node.path("id")))
                .setKey(text(node, "key")).setName(text(node, "name"))
                .setType(wireEnum(SpaceType.class, "SPACE_TYPE_", text(node, "type"),
                        SpaceType.SPACE_TYPE_UNSPECIFIED))
                .setStatus(wireEnum(SpaceStatus.class, "SPACE_STATUS_", text(node, "status"),
                        SpaceStatus.SPACE_STATUS_UNSPECIFIED))
                .setCurrentActiveAlias(text(node, "alias"))
                .setHomepageId(scalar(node.path("homepage").path("id")))
                .setWebUrl(absolute(webui(node)));
        JsonNode plain = node.path("description").path("plain");
        if (plain.isObject()) {
            space.setDescription(SpaceDescription.newBuilder().setPlain(BodyType.newBuilder()
                    .setFormat(BodyFormat.BODY_FORMAT_PLAIN_TEXT).setValue(text(plain, "value"))));
        }
        return space.build();
    }
}
