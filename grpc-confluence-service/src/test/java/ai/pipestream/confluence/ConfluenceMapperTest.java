package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.SpacePermissionPrincipalType;
import ai.pipestream.confluence.v1.SpacePermissionAssignment;
import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.ContentPermission;
import ai.pipestream.confluence.v1.ContentType;
import ai.pipestream.confluence.v1.DatabaseView;
import ai.pipestream.confluence.v1.DatabaseViewType;
import ai.pipestream.confluence.v1.IncludeExpansion;
import ai.pipestream.confluence.v1.ResolvedContentType;
import ai.pipestream.confluence.v1.RestrictionState;
import ai.pipestream.confluence.v1.SmartLink;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.BlogPostContentStatus;
import ai.pipestream.confluence.v1.AdfNode;
import ai.pipestream.confluence.v1.AdfNodeType;
import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.ClassificationLevel;
import ai.pipestream.confluence.v1.ClassificationLevelColor;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.ContentProperty;
import ai.pipestream.confluence.v1.ContentStatus;
import ai.pipestream.confluence.v1.CustomContent;
import ai.pipestream.confluence.v1.Database;
import ai.pipestream.confluence.v1.DatabaseEntry;
import ai.pipestream.confluence.v1.Folder;
import ai.pipestream.confluence.v1.InlineCommentResolutionStatus;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.PropertyEntry;
import ai.pipestream.confluence.v1.PropertyKey;
import ai.pipestream.confluence.v1.PropertyList;
import ai.pipestream.confluence.v1.PropertyObject;
import ai.pipestream.confluence.v1.PropertyValue;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceProperty;
import ai.pipestream.confluence.v1.SpaceType;
import ai.pipestream.confluence.v1.Task;
import ai.pipestream.confluence.v1.TaskStatus;
import ai.pipestream.confluence.v1.User;
import ai.pipestream.confluence.v1.AccountType;
import ai.pipestream.confluence.v1.Version;
import ai.pipestream.confluence.v1.Whiteboard;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.List;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Mapper round-trips: spec-shaped REST JSON becomes the domain protos, one
 * test per entity kind plus the shared translations (enums, timestamps,
 * property typing, web_url composition).
 */
class ConfluenceMapperTest {

    /** The client's own response parser, so trees match production (floats as BigDecimal). */
    private static final ObjectMapper JSON = ConfluenceClient.responseJson();
    private static final String BASE = "https://pipestreamai.atlassian.net/wiki";

    private final ConfluenceMapper mapper = new ConfluenceMapper(BASE);

    @Test
    void siteRelativeStripsOnlyTheTenantBaseUrl() {
        assertThat(mapper.siteRelative(BASE + "/download/attachments/1/a.png?version=2"))
                .isEqualTo("/download/attachments/1/a.png?version=2");
        assertThat(mapper.siteRelative("https://elsewhere.example/wiki/download/attachments/1/a.png"))
                .isEqualTo("https://elsewhere.example/wiki/download/attachments/1/a.png");
        assertThat(mapper.siteRelative(BASE + "-other/download/x")).isEqualTo(BASE + "-other/download/x");
        assertThat(mapper.siteRelative("/download/attachments/1/a.png")).isEqualTo("/download/attachments/1/a.png");
    }

    private static JsonNode tree(String json) throws Exception {
        return JSON.readTree(json);
    }

    @Test
    void anAdfValueDeeperThanJacksonsDefaultLimitKeepsItsText() throws Exception {
        // 150 nested lists are 600 JSON levels: past Jackson 3's default limit
        // (500), within the client's (ConfluenceClient.MAX_JSON_DEPTH).
        int lists = 150;
        String open = "{\"type\":\"bulletList\",\"content\":[{\"type\":\"listItem\",\"content\":[";
        String rich = "{\"type\":\"doc\",\"version\":1,\"content\":[" + open.repeat(lists)
                + "{\"type\":\"paragraph\",\"content\":[{\"type\":\"text\",\"text\":\"deep\"}]}"
                + "]}]}".repeat(lists) + "]}";
        DatabaseEntry entry = DatabaseDataMapper.toDatabaseEntry(tree("{\"id\":\"e1\",\"databaseId\":\"d1\","
                + "\"values\":{\"f1\":{\"type\":\"text\",\"plain\":\"p\",\"rich\":" + rich + "}}}"));

        AdfNode node = entry.getValuesMap().get("f1").getText().getRich().getContent(0);
        for (int level = 0; level < lists; level++) {
            assertThat(node.getType()).isEqualTo(AdfNodeType.ADF_NODE_TYPE_BULLET_LIST);
            node = node.getContent(0).getContent(0);
        }
        assertThat(node.getContent(0).getText()).isEqualTo("deep");
    }

    @Test
    void anAdfBodyThatIsNoDocumentFailsTheRead() throws Exception {
        assertThatThrownBy(() -> ContentMetadataMapper.toVersion(tree("""
                {"number": 2, "page": {"id": "42", "body": {"atlas_doc_format": {
                  "representation": "atlas_doc_format",
                  "value": "{\\"type\\":\\"doc\\",\\"version\\":1,\\"content\\":[{\\"text\\":\\"no type\\"}]}"}}}}
                """)))
                .isInstanceOf(AdfCodec.UnreadableAdfException.class)
                .hasMessageContaining("names its type");
    }

    @Test
    void anAccessClassSpacePrincipalKeepsItsType() throws Exception {
        SpacePermissionAssignment assignment = PermissionMapper.toSpacePermissionAssignment(tree(
                "{\"id\":\"1\",\"principal\":{\"type\":\"access-class\",\"id\":\"ALL_LICENSED_USERS\"},"
                        + "\"operation\":{\"key\":\"read\",\"targetType\":\"space\"}}"));

        assertThat(assignment.getPrincipal().getType())
                .isEqualTo(SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_ACCESS_CLASS);
        assertThat(assignment.getPrincipal().getId()).isEqualTo("ALL_LICENSED_USERS");
    }

    @Test
    void mapsSpace() throws Exception {
        Space space = mapper.toSpace(tree(ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));

        assertThat(space.getId()).isEqualTo("100");
        assertThat(space.getKey()).isEqualTo("ENG");
        assertThat(space.getName()).isEqualTo("Engineering");
        assertThat(space.getType()).isEqualTo(SpaceType.SPACE_TYPE_GLOBAL);
        assertThat(space.getStatus().name()).isEqualTo("SPACE_STATUS_CURRENT");
        assertThat(space.getAuthorId()).isEqualTo("acc-1");
        assertThat(space.getHomepageId()).isEqualTo("900");
        assertThat(space.getCreatedAt().getSeconds()).isGreaterThan(0);
        assertThat(space.getDescription().getPlain().getFormat())
                .isEqualTo(BodyFormat.BODY_FORMAT_PLAIN_TEXT);
        assertThat(space.getDescription().getView().getValue()).isEqualTo("<p>Engineering space</p>");
        assertThat(space.getIcon().getApiDownloadUrl())
                .isEqualTo(BASE + "/download/avatars/ENG.png");
        // _links.webui is server-relative without /wiki: composed against the base URL.
        assertThat(space.getWebUrl()).isEqualTo(BASE + "/spaces/ENG");
    }

    @Test
    void mapsPageWithStorageBodyAndVersion() throws Exception {
        Page page = mapper.toPage(tree(
                ConfluenceFixtures.pageJson("200", "100", "Design Doc", "2024-03-01T12:00:00.000Z")));

        assertThat(page.getId()).isEqualTo("200");
        assertThat(page.getStatus()).isEqualTo(ContentStatus.CONTENT_STATUS_CURRENT);
        assertThat(page.getTitle()).isEqualTo("Design Doc");
        assertThat(page.getSpaceId()).isEqualTo("100");
        assertThat(page.getParentId()).isEmpty();
        assertThat(page.getVersion().getNumber()).isEqualTo(3);
        assertThat(page.getVersion().getAuthorId()).isEqualTo("acc-2");
        assertThat(page.getVersion().getCreatedAt().getSeconds()).isGreaterThan(0);
        assertThat(page.getBody().getStorage().getFormat())
                .isEqualTo(BodyFormat.BODY_FORMAT_STORAGE_XHTML);
        assertThat(page.getBody().getStorage().getValue()).isEqualTo("<p>Hello Design Doc</p>");
        assertThat(page.getWebUrl()).isEqualTo(BASE + "/spaces/ENG/pages/200/Design+Doc");
    }

    @Test
    void mapsPageWebuiThatAlreadyCarriesWikiPrefix() throws Exception {
        String json = """
                {"id": "1", "status": "current", "title": "t", "spaceId": "9",
                 "_links": {"webui": "/wiki/spaces/ENG/pages/1"}}
                """;
        Page page = mapper.toPage(tree(json));
        // _links.next-style paths carry /wiki already: resolve against the origin.
        assertThat(page.getWebUrl())
                .isEqualTo("https://pipestreamai.atlassian.net/wiki/spaces/ENG/pages/1");
    }

    @Test
    void mapsBlogPostWithItsOwnStatusEnum() throws Exception {
        BlogPost post = mapper.toBlogPost(tree(
                ConfluenceFixtures.blogPostJson("300", "100", "Release notes",
                        "2024-03-02T08:00:00.000Z")));

        assertThat(post.getId()).isEqualTo("300");
        assertThat(post.getStatus()).isEqualTo(BlogPostContentStatus.BLOG_POST_CONTENT_STATUS_CURRENT);
        assertThat(post.getBody().getStorage().getValue()).isEqualTo("<p>Post Release notes</p>");
        assertThat(post.getVersion().getNumber()).isEqualTo(1);
    }

    @Test
    void mapsFooterAndInlineComments() throws Exception {
        Comment footer = mapper.toComment(tree(ConfluenceFixtures.footerCommentJson("c1", "200")));
        assertThat(footer.getId()).isEqualTo("c1");
        assertThat(footer.getPageId()).isEqualTo("200");
        assertThat(footer.getBody().getStorage().getValue()).isEqualTo("<p>Nice</p>");
        assertThat(footer.hasInlineProperties()).isFalse();

        Comment inline = mapper.toComment(tree(ConfluenceFixtures.inlineCommentJson("c2", "200")));
        assertThat(inline.getResolutionStatus())
                .isEqualTo(InlineCommentResolutionStatus.INLINE_COMMENT_RESOLUTION_STATUS_OPEN);
        assertThat(inline.getInlineProperties().getInlineMarkerRef()).isEqualTo("marker-1");
        assertThat(inline.getInlineProperties().getInlineOriginalSelection()).isEqualTo("teh");
    }

    @Test
    void mapsAttachmentMetadataWithLinks() throws Exception {
        Attachment attachment = mapper.toAttachment(tree(
                ConfluenceFixtures.attachmentJson("a1", "200")));

        assertThat(attachment.getId()).isEqualTo("a1");
        assertThat(attachment.getTitle()).isEqualTo("diagram.png");
        assertThat(attachment.getMediaType()).isEqualTo("image/png");
        assertThat(attachment.getFileSize()).isEqualTo(12345L);
        assertThat(attachment.getFileId()).isEqualTo("file-xyz");
        assertThat(attachment.getPageId()).isEqualTo("200");
        assertThat(attachment.getWebUrl())
                .isEqualTo(BASE + "/spaces/ENG/pages/200#attachment-a1");
        assertThat(attachment.getDownloadUrl())
                .isEqualTo(BASE + "/download/attachments/a1/diagram.png");
        // Metadata-only record: no bytes inline.
        assertThat(attachment.hasContent()).isFalse();
    }

    @Test
    void mapsLabel() throws Exception {
        Label label = ContentMetadataMapper.toLabel(tree(ConfluenceFixtures.labelJson("l1", "design")));
        assertThat(label.getId()).isEqualTo("l1");
        assertThat(label.getName()).isEqualTo("design");
        assertThat(label.getPrefix()).isEqualTo("global");
    }

    @Test
    void mapsTask() throws Exception {
        Task task = ContentMetadataMapper.toTask(tree("""
                {
                  "id": "t1",
                  "localId": "loc-1",
                  "spaceId": "100",
                  "pageId": "200",
                  "status": "incomplete",
                  "body": {"view": {"representation": "view", "value": "<p>do it</p>"}},
                  "createdBy": "acc-1",
                  "assignedTo": "acc-2",
                  "createdAt": "2024-02-10T10:00:00.000Z",
                  "updatedAt": "2024-02-10T11:00:00.000Z",
                  "dueAt": "2024-03-01T00:00:00.000Z"
                }
                """));
        assertThat(task.getStatus()).isEqualTo(TaskStatus.TASK_STATUS_INCOMPLETE);
        assertThat(task.getBody().getView().getFormat())
                .isEqualTo(BodyFormat.BODY_FORMAT_RENDERED_XHTML);
        assertThat(task.getDueAt().getSeconds()).isGreaterThan(0);
        assertThat(task.hasCompletedAt()).isFalse();
    }

    @Test
    void mapsUser() throws Exception {
        User user = PeopleMapper.toUser(tree("""
                {
                  "accountId": "acc-1",
                  "accountType": "atlassian",
                  "accountStatus": "active",
                  "displayName": "Ada Lovelace",
                  "publicName": "ada",
                  "email": "ada@example.com",
                  "timeZone": "UTC",
                  "personalSpaceId": "55",
                  "isExternalCollaborator": false,
                  "profilePicture": {"path": "/wiki/aa-avatar/acc-1", "isDefault": true}
                }
                """));
        assertThat(user.getAccountId()).isEqualTo("acc-1");
        assertThat(user.getAccountType()).isEqualTo(AccountType.ACCOUNT_TYPE_ATLASSIAN);
        assertThat(user.getDisplayName()).isEqualTo("Ada Lovelace");
        assertThat(user.getPersonalSpaceId()).isEqualTo("55");
        assertThat(user.getProfilePicture().getIsDefault()).isTrue();
    }

    @Test
    void mapsHierarchicalContent() throws Exception {
        String shape = """
                {
                  "id": "%s",
                  "status": "current",
                  "title": "%s",
                  "parentId": "200",
                  "parentType": "page",
                  "position": 2,
                  "authorId": "acc-1",
                  "ownerId": "acc-1",
                  "spaceId": "100",
                  "createdAt": "2024-02-11T10:00:00.000Z",
                  "version": {"createdAt": "2024-02-11T10:00:00.000Z", "message": "",
                              "number": 1, "minorEdit": false, "authorId": "acc-1"},
                  "_links": {"webui": "/spaces/ENG/%s/%s"}
                }
                """;
        Whiteboard whiteboard = mapper.toWhiteboard(tree(shape.formatted("w1", "Board",
                "whiteboards", "w1")));
        assertThat(whiteboard.getParentType().name()).isEqualTo("PARENT_CONTENT_TYPE_PAGE");
        assertThat(whiteboard.getPosition()).isEqualTo(2);

        Database database = mapper.toDatabase(tree(shape.formatted("d1", "DB",
                "databases", "d1")));
        assertThat(database.getSpaceId()).isEqualTo("100");

        Folder folder = mapper.toFolder(tree(shape.formatted("f1", "Folder",
                "folders", "f1")));
        assertThat(folder.getWebUrl()).isEqualTo(BASE + "/spaces/ENG/folders/f1");

        CustomContent custom = mapper.toCustomContent(tree("""
                {
                  "id": "cc1",
                  "type": "com.example:poll",
                  "status": "current",
                  "title": "Poll",
                  "spaceId": "100",
                  "pageId": "200",
                  "authorId": "acc-1",
                  "createdAt": "2024-02-12T10:00:00.000Z",
                  "body": {"raw": {"representation": "raw", "value": "{\\"q\\":\\"x\\"}"}},
                  "_links": {"webui": "/spaces/ENG/custom/cc1"}
                }
                """));
        assertThat(custom.getType()).isEqualTo("com.example:poll");
        assertThat(custom.getBody().getRaw().getFormat()).isEqualTo(BodyFormat.BODY_FORMAT_RAW);
    }

    @Test
    void mapsPropertyKeysAndTypedValues() throws Exception {
        ContentProperty editor = ContentMetadataMapper.toContentProperty(tree(
                ConfluenceFixtures.propertyJson("p1", "editor", "\"v2\"")));
        assertThat(editor.getKey()).isEqualTo(PropertyKey.PROPERTY_KEY_EDITOR);
        assertThat(editor.getValue().getStringValue()).isEqualTo("v2");

        ContentProperty appearance = ContentMetadataMapper.toContentProperty(tree(
                ConfluenceFixtures.propertyJson("p2", "content-appearance-published", "\"dark\"")));
        assertThat(appearance.getKey())
                .isEqualTo(PropertyKey.PROPERTY_KEY_CONTENT_APPEARANCE_PUBLISHED);

        ContentProperty custom = ContentMetadataMapper.toContentProperty(tree(
                ConfluenceFixtures.propertyJson("p3", "my-plugin-score", "42")));
        assertThat(custom.getKey()).isEqualTo(PropertyKey.PROPERTY_KEY_CUSTOM);
        assertThat(custom.getCustomKey()).isEqualTo("my-plugin-score");
        assertThat(custom.getValue().getValueCase())
                .isEqualTo(PropertyValue.ValueCase.INTEGER_VALUE);
        assertThat(custom.getValue().getIntegerValue()).isEqualTo(42L);

        ContentProperty flag = ContentMetadataMapper.toContentProperty(tree(
                ConfluenceFixtures.propertyJson("p4", "my-plugin-flag", "true")));
        assertThat(flag.getValue().getBoolValue()).isTrue();

        ContentProperty ratio = ContentMetadataMapper.toContentProperty(tree(
                ConfluenceFixtures.propertyJson("p5", "my-plugin-ratio", "1.5")));
        assertThat(ratio.getValue().getDoubleValue()).isEqualTo(1.5d);

        // Objects land in object_value, the schema's own typed tree.
        ContentProperty structured = ContentMetadataMapper.toContentProperty(tree(
                ConfluenceFixtures.propertyJson("p6", "my-plugin-config",
                        "{\"mode\": \"fast\", \"retries\": 3}")));
        assertThat(structured.getValue().getValueCase())
                .isEqualTo(PropertyValue.ValueCase.OBJECT_VALUE);
        PropertyObject config = structured.getValue().getObjectValue();
        assertThat(config.getEntries(0).getKey()).isEqualTo("mode");
        assertThat(config.getEntries(0).getValue().getStringValue()).isEqualTo("fast");
        assertThat(config.getEntries(1).getKey()).isEqualTo("retries");
        assertThat(config.getEntries(1).getValue().getIntegerValue()).isEqualTo(3L);
    }

    @Test
    void mapsSpaceProperty() throws Exception {
        SpaceProperty property = ContentMetadataMapper.toSpaceProperty(tree(
                ConfluenceFixtures.spacePropertyJson("sp1", "custom-theme", "\"blue\"")));

        assertThat(property.getKey()).isEqualTo(PropertyKey.PROPERTY_KEY_CUSTOM);
        assertThat(property.getCustomKey()).isEqualTo("custom-theme");
        assertThat(property.getValue().getStringValue()).isEqualTo("blue");
        assertThat(property.getCreatedBy()).isEqualTo("acc-1");
        assertThat(property.getVersion().getNumber()).isEqualTo(1);
        assertThat(property.getVersion().getCreatedAt().getSeconds()).isGreaterThan(0);
    }

    @Test
    void mapsVersion() throws Exception {
        Version version = ContentMetadataMapper.toVersion(tree("""
                {"createdAt": "2024-02-13T10:00:00.000Z", "message": "v2", "number": 2,
                 "minorEdit": true, "authorId": "acc-9"}
                """));
        assertThat(version.getNumber()).isEqualTo(2);
        assertThat(version.getMinorEdit()).isTrue();
        assertThat(version.getAuthorId()).isEqualTo("acc-9");
    }

    @Test
    void mapsClassificationLevel() throws Exception {
        ClassificationLevel level = PermissionMapper.toClassificationLevel(tree("""
                {"id": "cl1", "status": "PUBLISHED", "order": 2.5, "name": "Restricted",
                 "description": "restricted content", "guideline": "handle with care",
                 "color": "RED_BOLD"}
                """));
        assertThat(level.getStatus().name()).isEqualTo("CLASSIFICATION_LEVEL_STATUS_PUBLISHED");
        assertThat(level.getOrder()).isEqualTo(2.5d);
        assertThat(level.getColor()).isEqualTo(ClassificationLevelColor.CLASSIFICATION_LEVEL_COLOR_RED_BOLD);
    }

    @Test
    void unknownEnumWireValuesMapToUnspecified() throws Exception {
        Page page = mapper.toPage(tree("""
                {"id": "1", "status": "teleported", "title": "t", "spaceId": "9",
                 "parentType": "wormhole"}
                """));
        assertThat(page.getStatus()).isEqualTo(ContentStatus.CONTENT_STATUS_UNSPECIFIED);
        assertThat(page.getParentType().name()).isEqualTo("PARENT_CONTENT_TYPE_UNSPECIFIED");
        assertThat(MapperSupport.bodyFormat("hologram"))
                .isEqualTo(BodyFormat.BODY_FORMAT_UNSPECIFIED);
    }

    @Test
    void parsesRfc3339WithOffsets() {
        assertThat(MapperSupport.timestamp("2024-03-01T12:00:00.000Z").getSeconds())
                .isEqualTo(MapperSupport.timestamp("2024-03-01T14:00:00+02:00").getSeconds());
        assertThat(MapperSupport.timestamp("")).isNull();
        assertThat(MapperSupport.timestamp("not-a-date")).isNull();
    }

    @Test
    void mapsEveryBodyRepresentation() {
        assertThat(MapperSupport.bodyFormat("storage")).isEqualTo(BodyFormat.BODY_FORMAT_STORAGE_XHTML);
        assertThat(MapperSupport.bodyFormat("atlas_doc_format")).isEqualTo(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT);
        assertThat(MapperSupport.bodyFormat("view")).isEqualTo(BodyFormat.BODY_FORMAT_RENDERED_XHTML);
        assertThat(MapperSupport.bodyFormat("export_view")).isEqualTo(BodyFormat.BODY_FORMAT_EXPORT_XHTML);
        assertThat(MapperSupport.bodyFormat("anonymous_export_view")).isEqualTo(BodyFormat.BODY_FORMAT_ANONYMOUS_EXPORT_XHTML);
        assertThat(MapperSupport.bodyFormat("styled_view")).isEqualTo(BodyFormat.BODY_FORMAT_STYLED_XHTML);
        assertThat(MapperSupport.bodyFormat("editor")).isEqualTo(BodyFormat.BODY_FORMAT_EDITOR);
        assertThat(MapperSupport.bodyFormat("wiki")).isEqualTo(BodyFormat.BODY_FORMAT_WIKI);
        assertThat(MapperSupport.bodyFormat("raw")).isEqualTo(BodyFormat.BODY_FORMAT_RAW);
        assertThat(MapperSupport.bodyFormat("plain")).isEqualTo(BodyFormat.BODY_FORMAT_PLAIN_TEXT);
    }

    // ------------------------------------------------------------------
    // Field fidelity (docs/contracts/confluence-fidelity.md)
    // ------------------------------------------------------------------

    @Test
    void includePreviewsCutShortUpstreamAreFlaggedTruncated() throws Exception {
        Page page = mapper.toPage(tree("""
                {"id": "1", "status": "current", "title": "t", "spaceId": "9",
                 "labels": {"results": [{"id": "l1", "name": "a", "prefix": "global"}],
                            "meta": {"hasMore": true, "cursor": "next-labels"},
                            "_links": {"self": "/wiki/api/v2/pages/1/labels"}},
                 "properties": {"results": [], "meta": {"hasMore": false}},
                 "operations": {"results": [{"operation": "read", "targetType": "page"}],
                                "meta": {"hasMore": true}},
                 "likes": {"results": [{"accountId": "acc-1"}], "meta": {"hasMore": true}},
                 "versions": {"results": [{"number": 1}], "meta": {"hasMore": true}},
                 "directChildren": {"results": [{"id": "c1", "status": "current", "type": "page"}],
                                    "meta": {"hasMore": true}}}
                """));
        assertThat(page.getLabelsList()).extracting(Label::getName).containsExactly("a");
        assertThat(page.getOperations(0).getTargetType()).isEqualTo("page");
        assertThat(page.getTruncatedIncludesList()).containsExactly(
                IncludeExpansion.INCLUDE_EXPANSION_LABELS,
                IncludeExpansion.INCLUDE_EXPANSION_OPERATIONS,
                IncludeExpansion.INCLUDE_EXPANSION_LIKES,
                IncludeExpansion.INCLUDE_EXPANSION_VERSIONS,
                IncludeExpansion.INCLUDE_EXPANSION_DIRECT_CHILDREN);

        Space space = mapper.toSpace(tree("""
                {"id": "9", "key": "ENG", "name": "Eng",
                 "properties": {"results": [{"id": "sp", "key": "k", "value": "v"}],
                                "meta": {"hasMore": true}},
                 "permissions": {"results": [{"id": "p1", "principal": {"type": "group", "id": "g"},
                                  "operation": {"key": "read", "targetType": "space"}}],
                                 "meta": {"hasMore": true}},
                 "roleAssignments": {"results": [], "meta": {"hasMore": true}},
                 "labels": {"results": [], "meta": {"hasMore": false}}}
                """));
        assertThat(space.getSpacePropertiesCount()).isEqualTo(1);
        assertThat(space.getTruncatedIncludesList()).containsExactly(
                IncludeExpansion.INCLUDE_EXPANSION_PROPERTIES,
                IncludeExpansion.INCLUDE_EXPANSION_PERMISSIONS,
                IncludeExpansion.INCLUDE_EXPANSION_ROLE_ASSIGNMENTS);

        SmartLink link = mapper.toSmartLink(tree("""
                {"id": "e1", "type": "embed", "status": "current",
                 "properties": {"results": [], "meta": {"hasMore": true}}}
                """));
        assertThat(link.getTruncatedIncludesList())
                .containsExactly(IncludeExpansion.INCLUDE_EXPANSION_PROPERTIES);

        Comment comment = mapper.toComment(tree("""
                {"id": "c1", "status": "current",
                 "likes": {"results": [], "meta": {"hasMore": true}}}
                """));
        assertThat(comment.getTruncatedIncludesList())
                .containsExactly(IncludeExpansion.INCLUDE_EXPANSION_LIKES);

        // No meta (or hasMore false) means the preview is complete.
        Page complete = mapper.toPage(tree("""
                {"id": "1", "labels": {"results": [{"name": "a"}]}}
                """));
        assertThat(complete.getTruncatedIncludesList()).isEmpty();
    }

    @Test
    void mapsVersionHistorySnapshotOfEveryContentKind() throws Exception {
        for (String kind : List.of("page", "blogpost", "attachment", "custom", "comment")) {
            Version version = ContentMetadataMapper.toVersion(tree("""
                    {"createdAt": "2024-02-13T10:00:00.000Z", "message": "m", "number": 4,
                     "minorEdit": false, "authorId": "acc-3",
                     "%s": {"id": "42", "title": "Snapshot",
                            "body": {"storage": {"representation": "storage", "value": "<p>old</p>"},
                                     "atlas_doc_format": {"representation": "atlas_doc_format",
                                                          "value": "{\\"type\\":\\"doc\\",\\"version\\":1,\\"content\\":[{\\"type\\":\\"paragraph\\",\\"content\\":[{\\"type\\":\\"text\\",\\"text\\":\\"old\\"}]}]}"}}}}
                    """.formatted(kind)));
            assertThat(version.getNumber()).as(kind).isEqualTo(4);
            assertThat(version.getEntity().getId()).as(kind).isEqualTo("42");
            assertThat(version.getEntity().getTitle()).as(kind).isEqualTo("Snapshot");
            assertThat(version.getEntity().getBody().getStorage().getValue()).as(kind)
                    .isEqualTo("<p>old</p>");
            assertThat(version.getEntity().getBody().getAtlasDocFormat().getContent(0).getContent(0).getText())
                    .as(kind).isEqualTo("old");
        }
        assertThat(ContentMetadataMapper.toVersion(tree("{\"number\": 1}")).hasEntity()).isFalse();
    }

    @Test
    void arrayPropertyValuesKeepEveryElement() throws Exception {
        ContentProperty list = ContentMetadataMapper.toContentProperty(tree(
                ConfluenceFixtures.propertyJson("p7", "my-plugin-tags",
                        "[\"a\", 2, true, {\"k\": \"v\"}]")));
        assertThat(list.getValue().getValueCase())
                .isEqualTo(PropertyValue.ValueCase.LIST_VALUE);
        PropertyList values = list.getValue().getListValue();
        assertThat(values.getValuesCount()).isEqualTo(4);
        assertThat(values.getValues(0).getStringValue()).isEqualTo("a");
        assertThat(values.getValues(1).getValueCase()).isEqualTo(PropertyValue.ValueCase.INTEGER_VALUE);
        assertThat(values.getValues(1).getIntegerValue()).isEqualTo(2L);
        assertThat(values.getValues(2).getBoolValue()).isTrue();
        assertThat(values.getValues(3).getObjectValue().getEntries(0).getKey()).isEqualTo("k");
        assertThat(values.getValues(3).getObjectValue().getEntries(0).getValue().getStringValue())
                .isEqualTo("v");

        SpaceProperty spaceList = ContentMetadataMapper.toSpaceProperty(tree("""
                {"id": "sp2", "key": "theme-stack", "value": ["dark", "compact"]}
                """));
        assertThat(spaceList.getValue().getListValue().getValuesCount()).isEqualTo(2);
    }

    @Test
    void nestedObjectsAndArraysOfObjectsMapRecursively() throws Exception {
        PropertyValue value = MapperSupport.toPropertyValue(tree("""
                {"outer": {"inner": {"deep": [1, {"x": null}]}},
                 "rows": [{"id": 1, "tags": ["a"]}, {"id": 2, "tags": []}]}
                """));
        PropertyObject root = value.getObjectValue();
        PropertyValue deep = root.getEntries(0).getValue().getObjectValue()
                .getEntries(0).getValue().getObjectValue().getEntries(0).getValue();
        assertThat(root.getEntries(0).getValue().getObjectValue().getEntries(0).getKey())
                .isEqualTo("inner");
        assertThat(deep.getListValue().getValues(0).getIntegerValue()).isEqualTo(1L);
        PropertyEntry x = deep.getListValue().getValues(1).getObjectValue().getEntries(0);
        assertThat(x.getKey()).isEqualTo("x");
        assertThat(x.getValue().getValueCase()).isEqualTo(PropertyValue.ValueCase.NULL_VALUE);

        PropertyList rows = root.getEntries(1).getValue().getListValue();
        assertThat(rows.getValuesCount()).isEqualTo(2);
        PropertyObject second = rows.getValues(1).getObjectValue();
        assertThat(second.getEntries(0).getKey()).isEqualTo("id");
        assertThat(second.getEntries(0).getValue().getIntegerValue()).isEqualTo(2L);
        assertThat(second.getEntries(1).getValue().getValueCase())
                .isEqualTo(PropertyValue.ValueCase.LIST_VALUE);
        assertThat(second.getEntries(1).getValue().getListValue().getValuesCount()).isZero();
        assertThat(rows.getValues(0).getObjectValue().getEntries(1).getValue().getListValue()
                .getValues(0).getStringValue()).isEqualTo("a");
    }

    @Test
    void integersStayIntegersAndOnlyFractionsBecomeDoubles() throws Exception {
        PropertyList values = MapperSupport.toPropertyValue(tree(
                "[0, -7, 9223372036854775807, -9223372036854775808, 1.0, 2.5, 1e3, -0.0]"))
                .getListValue();
        assertThat(values.getValues(0).getValueCase()).isEqualTo(PropertyValue.ValueCase.INTEGER_VALUE);
        assertThat(values.getValues(0).getIntegerValue()).isZero();
        assertThat(values.getValues(1).getIntegerValue()).isEqualTo(-7L);
        assertThat(values.getValues(2).getIntegerValue()).isEqualTo(Long.MAX_VALUE);
        assertThat(values.getValues(3).getIntegerValue()).isEqualTo(Long.MIN_VALUE);
        for (int i = 4; i < 8; i++) {
            assertThat(values.getValues(i).getValueCase()).as("element %d", i)
                    .isEqualTo(PropertyValue.ValueCase.DOUBLE_VALUE);
        }
        assertThat(values.getValues(4).getDoubleValue()).isEqualTo(1.0d);
        assertThat(values.getValues(5).getDoubleValue()).isEqualTo(2.5d);
        assertThat(values.getValues(6).getDoubleValue()).isEqualTo(1000d);
    }

    @Test
    void integersBeyondInt64KeepTheirExactDigits() throws Exception {
        PropertyList values = MapperSupport.toPropertyValue(tree(
                "[9223372036854775808, -9223372036854775809, 123456789012345678901234567890]"))
                .getListValue();
        assertThat(values.getValuesList()).allSatisfy(v -> assertThat(v.getValueCase())
                .isEqualTo(PropertyValue.ValueCase.BIG_INTEGER_VALUE));
        assertThat(values.getValues(0).getBigIntegerValue()).isEqualTo("9223372036854775808");
        assertThat(values.getValues(1).getBigIntegerValue()).isEqualTo("-9223372036854775809");
        assertThat(values.getValues(2).getBigIntegerValue())
                .isEqualTo("123456789012345678901234567890");

        ContentProperty top = ContentMetadataMapper.toContentProperty(tree(
                ConfluenceFixtures.propertyJson("p8", "my-plugin-huge", "18446744073709551616")));
        assertThat(top.getValue().getBigIntegerValue()).isEqualTo("18446744073709551616");
        assertThat(ConfluenceValidator.create().validate(top).isValid()).isTrue();
    }

    @Test
    void decimalsADoubleCannotHoldKeepTheirExactText() throws Exception {
        PropertyList values = MapperSupport.toPropertyValue(tree(
                "[0.1, 1.00000000000000000001, 1e400, -1e-400, 0.30000000000000004, "
                        + "3.14159265358979323846264338327950288, 1.50, 1.000000000000000000010]"))
                .getListValue();
        assertThat(values.getValues(0).getValueCase()).isEqualTo(PropertyValue.ValueCase.DOUBLE_VALUE);
        assertThat(values.getValues(0).getDoubleValue()).isEqualTo(0.1d);
        assertThat(values.getValues(1).getValueCase()).isEqualTo(PropertyValue.ValueCase.DECIMAL_VALUE);
        assertThat(values.getValues(1).getDecimalValue()).isEqualTo("1.00000000000000000001");
        assertThat(values.getValues(2).getDecimalValue()).isEqualTo("1E+400");
        assertThat(values.getValues(3).getDecimalValue()).isEqualTo("-1E-400");
        assertThat(values.getValues(4).getDoubleValue()).isEqualTo(0.30000000000000004d);
        assertThat(values.getValues(5).getDecimalValue())
                .isEqualTo("3.14159265358979323846264338327950288");
        // Equal in value to the double 1.5, so the double holds it.
        assertThat(values.getValues(6).getDoubleValue()).isEqualTo(1.5d);
        // Trailing zeros of an inexact decimal keep the parsed scale.
        assertThat(values.getValues(7).getDecimalValue()).isEqualTo("1.000000000000000000010");

        ContentProperty top = ContentMetadataMapper.toContentProperty(tree(
                ConfluenceFixtures.propertyJson("p11", "my-plugin-precise", "1.00000000000000000001")));
        assertThat(top.getValue().getDecimalValue()).isEqualTo("1.00000000000000000001");
        assertThat(ConfluenceValidator.create().validate(top).isValid()).isTrue();
    }

    @Test
    void bigDecimalParsingLeavesOtherNumericReadsUnchanged() throws Exception {
        ObjectMapper plain = new ObjectMapper();
        String json = "{\"a\": 1.5, \"b\": -2.75, \"c\": 1e3, \"d\": 7, \"e\": 0.1, \"f\": 123.999}";
        JsonNode exact = tree(json);
        JsonNode doubles = plain.readTree(json);
        for (String field : List.of("a", "b", "c", "d", "e", "f")) {
            assertThat(exact.path(field).doubleValue()).as(field).isEqualTo(doubles.path(field).doubleValue());
            assertThat(exact.path(field).asDouble()).as(field).isEqualTo(doubles.path(field).asDouble());
            // The exact accessors refuse a fraction (empty) and the as* coercions truncate it.
            assertThat(exact.path(field).longValueOpt()).as(field).isEqualTo(doubles.path(field).longValueOpt());
            assertThat(exact.path(field).intValueOpt()).as(field).isEqualTo(doubles.path(field).intValueOpt());
            assertThat(exact.path(field).asLong()).as(field).isEqualTo(doubles.path(field).asLong());
            assertThat(exact.path(field).asInt()).as(field).isEqualTo(doubles.path(field).asInt());
            assertThat(exact.path(field).isNumber()).as(field).isTrue();
            assertThat(exact.path(field).isIntegralNumber()).as(field)
                    .isEqualTo(doubles.path(field).isIntegralNumber());
        }
    }

    @Test
    void nullAndEmptyContainersAreExplicit() throws Exception {
        ContentProperty explicitNull = ContentMetadataMapper.toContentProperty(tree(
                ConfluenceFixtures.propertyJson("p9", "my-plugin-none", "null")));
        assertThat(explicitNull.getValue().getValueCase()).isEqualTo(PropertyValue.ValueCase.NULL_VALUE);

        ContentProperty missing = ContentMetadataMapper.toContentProperty(tree(
                "{\"id\": \"p10\", \"key\": \"my-plugin-absent\"}"));
        assertThat(missing.hasValue()).isFalse();

        PropertyValue emptyObject = MapperSupport.toPropertyValue(tree("{}"));
        assertThat(emptyObject.getValueCase()).isEqualTo(PropertyValue.ValueCase.OBJECT_VALUE);
        assertThat(emptyObject.getObjectValue().getEntriesCount()).isZero();

        PropertyValue emptyList = MapperSupport.toPropertyValue(tree("[]"));
        assertThat(emptyList.getValueCase()).isEqualTo(PropertyValue.ValueCase.LIST_VALUE);
        assertThat(emptyList.getListValue().getValuesCount()).isZero();

        assertThat(MapperSupport.toPropertyValue(tree("\"\"")).getValueCase())
                .isEqualTo(PropertyValue.ValueCase.STRING_VALUE);
    }

    @Test
    void objectMembersKeepSourceOrder() throws Exception {
        PropertyObject object = MapperSupport.toPropertyValue(tree(
                "{\"zeta\": 1, \"alpha\": 2, \"mid\": 3, \"Alpha\": 4}")).getObjectValue();
        assertThat(object.getEntriesList()).extracting(PropertyEntry::getKey)
                .containsExactly("zeta", "alpha", "mid", "Alpha");
        assertThat(object.getEntriesList()).extracting(e -> e.getValue().getIntegerValue())
                .containsExactly(1L, 2L, 3L, 4L);
    }

    @Test
    void createdByWinsOverItsDeprecatedAlias() throws Exception {
        RestrictionState both = PermissionMapper.toRestrictionState(tree("""
                {"state": "VIEW_RESTRICTED", "createdAt": "2026-10-01T00:00:00Z",
                 "createdBy": "acc-new", "createdByAaid": "acc-old"}
                """));
        assertThat(both.getCreatedBy()).isEqualTo("acc-new");
        RestrictionState aliasOnly = PermissionMapper.toRestrictionState(tree("""
                {"state": "EDIT_RESTRICTED", "createdByAaid": "acc-old"}
                """));
        assertThat(aliasOnly.getCreatedBy()).isEqualTo("acc-old");
        RestrictionState open = PermissionMapper.toRestrictionState(tree("{\"state\": \"OPEN\"}"));
        assertThat(open.hasCreatedBy()).isFalse();
        assertThat(open.hasCreatedAt()).isFalse();

        ContentPermission permission = PermissionMapper.toContentPermission(tree("""
                {"operation": "update", "principal": {"principalType": "group", "principalId": "g1"},
                 "createdAt": "2026-10-01T00:00:00Z", "createdBy": "acc-new",
                 "createdByAaid": "acc-old"}
                """));
        assertThat(permission.getCreatedBy()).isEqualTo("acc-new");
        assertThat(permission.getPrincipal().getPrincipalId()).isEqualTo("g1");
        assertThat(permission.getCreatedAt().getSeconds()).isGreaterThan(0);
    }

    @Test
    void mapsConvertIdsToTypesIntoTypedKinds() throws Exception {
        List<ResolvedContentType> resolved = ContentMetadataMapper.toResolvedContentTypes(tree("""
                {"results": {"1": "page", "2": "blogpost", "3": "attachment",
                             "4": "footer-comment", "5": "inline-comment",
                             "6": "ac:com.example:poll"}}
                """));
        assertThat(resolved).extracting(ResolvedContentType::getId)
                .containsExactly("1", "2", "3", "4", "5", "6");
        assertThat(resolved).extracting(ResolvedContentType::getType).containsExactly(
                ContentType.CONTENT_TYPE_PAGE,
                ContentType.CONTENT_TYPE_BLOG_POST,
                ContentType.CONTENT_TYPE_ATTACHMENT,
                ContentType.CONTENT_TYPE_FOOTER_COMMENT,
                ContentType.CONTENT_TYPE_INLINE_COMMENT,
                ContentType.CONTENT_TYPE_UNSPECIFIED);
        assertThat(resolved.get(5).getCustomType()).isEqualTo("ac:com.example:poll");
        assertThat(resolved.get(0).getCustomType()).isEmpty();
    }

    @Test
    void mapsDatabaseView() throws Exception {
        DatabaseView view = DatabaseDataMapper.toDatabaseView(tree("""
                {"id": "v1", "name": "Board", "type": "board"}
                """));
        assertThat(view.getId()).isEqualTo("v1");
        assertThat(view.getName()).isEqualTo("Board");
        assertThat(view.getType()).isEqualTo(DatabaseViewType.DATABASE_VIEW_TYPE_BOARD);
    }
}
