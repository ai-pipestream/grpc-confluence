package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.SortField;
import ai.pipestream.confluence.v1.SortOrder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.List;
import com.google.protobuf.Timestamp;
import java.util.HashMap;
import java.util.Map;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The label, version, like, task, user, classification, data policy and property rpcs end to end
 * against the fake REST server.
 */
class ConfluenceCollaborationRpcTest extends ConfluenceRpcTestBase {

    @Test
    void listLabelsRoutesEachScope() {
        String label = ConfluenceFixtures.labelJson("l1", "design");
        for (String path : List.of("/wiki/api/v2/labels", "/wiki/api/v2/spaces/100/labels",
                "/wiki/api/v2/spaces/100/content/labels", "/wiki/api/v2/attachments/a1/labels")) {
            fake.stub(path, ConfluenceFixtures.listJson(null, "", label));
        }
        SortOrder byName = SortOrder.newBuilder().setField(SortField.SORT_FIELD_NAME).build();

        List<Label> all = new ArrayList<>();
        stub.listLabels(ListLabelsRequest.newBuilder().addLabelIds("l1").addLabelIds("l2")
                .addPrefixes(LabelPrefix.LABEL_PREFIX_GLOBAL).addPrefixes(LabelPrefix.LABEL_PREFIX_TEAM)
                .setSort(byName).build()).forEachRemaining(r -> all.add(r.getLabel()));
        assertThat(all).extracting(Label::getName).containsExactly("design");
        assertThat(fake.lastTo("/wiki/api/v2/labels").params()).containsExactlyInAnyOrderEntriesOf(
                Map.of("limit", "100", "label-id", "l1,l2", "prefix", "global,team",
                        "sort", "name"));

        stub.listLabels(ListLabelsRequest.newBuilder().setSpaceId("100")
                .addPrefixes(LabelPrefix.LABEL_PREFIX_MY).build()).forEachRemaining(r -> { });
        assertThat(fake.lastTo("/wiki/api/v2/spaces/100/labels").params()).containsEntry("prefix", "my");
        stub.listLabels(ListLabelsRequest.newBuilder().setContentSpaceId("100").build())
                .forEachRemaining(r -> { });
        assertThat(fake.requestsTo("/wiki/api/v2/spaces/100/content/labels")).hasSize(1);
        stub.listLabels(ListLabelsRequest.newBuilder().setContent(ContentRef.newBuilder()
                .setType(ContentType.CONTENT_TYPE_ATTACHMENT).setId("a1"))
                .addPrefixes(LabelPrefix.LABEL_PREFIX_SYSTEM).build()).forEachRemaining(r -> { });
        assertThat(fake.lastTo("/wiki/api/v2/attachments/a1/labels").params())
                .containsEntry("prefix", "system");

        // Space label routes only know my/team; scoped routes take no label ids.
        assertInvalid(() -> stub.listLabels(ListLabelsRequest.newBuilder().setSpaceId("100")
                .addPrefixes(LabelPrefix.LABEL_PREFIX_GLOBAL).build()).hasNext());
        assertInvalid(() -> stub.listLabels(ListLabelsRequest.newBuilder().setSpaceId("100")
                .addLabelIds("l1").build()).hasNext());
    }

    @Test
    void listVersionsCarriesTheEntitySnapshot() {
        fake.stub("/wiki/api/v2/pages/200/versions", ConfluenceFixtures.listJson(null, "",
                "{\"createdAt\":\"2024-02-02T10:00:00.000Z\",\"message\":\"fix\",\"number\":2,"
                        + "\"minorEdit\":true,\"authorId\":\"acc-1\",\"page\":{\"id\":\"200\","
                        + "\"title\":\"Design Doc\",\"body\":{\"storage\":{\"representation\":"
                        + "\"storage\",\"value\":\"<p>v2</p>\"}}}}"));
        fake.stub("/wiki/api/v2/inline-comments/c2/versions", ConfluenceFixtures.listJson(null, "",
                "{\"number\":1,\"comment\":{\"id\":\"c2\",\"title\":\"\"}}"));

        List<Version> versions = new ArrayList<>();
        stub.listVersions(ListVersionsRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE).setId("200"))
                .setBodyFormat(BodyFormat.BODY_FORMAT_STORAGE_XHTML)
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_MODIFIED_DATE)
                        .setDescending(true))
                .build()).forEachRemaining(r -> versions.add(r.getVersion()));

        assertThat(versions).singleElement().satisfies(v -> {
            assertThat(v.getNumber()).isEqualTo(2);
            assertThat(v.getMinorEdit()).isTrue();
            assertThat(v.getEntity().getTitle()).isEqualTo("Design Doc");
            assertThat(v.getEntity().getBody().getStorage().getValue()).isEqualTo("<p>v2</p>");
        });
        assertThat(fake.lastTo("/wiki/api/v2/pages/200/versions").params())
                .containsExactlyInAnyOrderEntriesOf(Map.of("limit", "100",
                        "body-format", "storage", "sort", "-modified-date"));

        List<Version> commentVersions = new ArrayList<>();
        stub.listVersions(ListVersionsRequest.newBuilder().setContent(ContentRef.newBuilder()
                .setType(ContentType.CONTENT_TYPE_INLINE_COMMENT).setId("c2")).build())
                .forEachRemaining(r -> commentVersions.add(r.getVersion()));
        assertThat(commentVersions.get(0).getEntity().getId()).isEqualTo("c2");
        // Attachment versions take no body format; versions sort by modified date only.
        assertInvalid(() -> stub.listVersions(ListVersionsRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_ATTACHMENT)
                        .setId("a1"))
                .setBodyFormat(BodyFormat.BODY_FORMAT_STORAGE_XHTML).build()).hasNext());
        assertInvalid(() -> stub.listVersions(ListVersionsRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE).setId("200"))
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_TITLE)).build())
                .hasNext());
    }

    @Test
    void listTasksForwardsEveryFilterWithEpochMillis() {
        String task = "{\"id\":\"t1\",\"localId\":\"x\",\"spaceId\":\"100\",\"pageId\":\"200\","
                + "\"status\":\"incomplete\",\"createdBy\":\"acc-1\",\"assignedTo\":\"acc-2\","
                + "\"dueAt\":\"2024-03-01T00:00:00.000Z\"}";
        fake.stub("/wiki/api/v2/tasks", ConfluenceFixtures.listJson(null, "", task));
        Timestamp t1 = Timestamp.newBuilder()
                .setSeconds(T1.getEpochSecond()).setNanos(5_000_000).build();
        Timestamp t2 = Timestamp.newBuilder()
                .setSeconds(T2.getEpochSecond()).build();

        List<Task> tasks = new ArrayList<>();
        stub.listTasks(ListTasksRequest.newBuilder()
                .setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT).setExcludeBlankTasks(true)
                .setStatus(TaskStatus.TASK_STATUS_INCOMPLETE)
                .addTaskIds("t1").addSpaceIds("100").addPageIds("200").addBlogPostIds("300")
                .addCreatedBy("acc-1").addAssignedTo("acc-2").addCompletedBy("acc-3")
                .setCreatedAtFrom(t1).setCreatedAtTo(t2).setDueAtFrom(t1).setDueAtTo(t2)
                .setCompletedAtFrom(t1).setCompletedAtTo(t2)
                .build()).forEachRemaining(r -> tasks.add(r.getTask()));

        assertThat(tasks).singleElement().satisfies(t -> {
            assertThat(t.getStatus()).isEqualTo(TaskStatus.TASK_STATUS_INCOMPLETE);
            assertThat(t.getAssignedTo()).isEqualTo("acc-2");
        });
        String from = String.valueOf(T1.toEpochMilli() + 5);
        String to = String.valueOf(T2.toEpochMilli());
        Map<String, String> expected = new HashMap<>(Map.of(
                "limit", "100", "body-format", "atlas_doc_format", "include-blank-tasks", "false",
                "status", "incomplete", "task-id", "t1", "space-id", "100", "page-id", "200",
                "blogpost-id", "300", "created-by", "acc-1", "assigned-to", "acc-2"));
        expected.putAll(Map.of("completed-by", "acc-3", "created-at-from", from,
                "created-at-to", to, "due-at-from", from, "due-at-to", to,
                "completed-at-from", from, "completed-at-to", to));
        assertThat(fake.lastTo("/wiki/api/v2/tasks").params()).containsExactlyInAnyOrderEntriesOf(expected);
    }

    @Test
    void getTaskDefaultsToStorage() {
        fake.stub("/wiki/api/v2/tasks/t1", "{\"id\":\"t1\",\"status\":\"complete\",\"body\":"
                + "{\"storage\":{\"representation\":\"storage\",\"value\":\"<p>do</p>\"}}}");

        Task task = stub.getTask(GetTaskRequest.newBuilder().setId("t1").build()).getTask();

        assertThat(task.getStatus()).isEqualTo(TaskStatus.TASK_STATUS_COMPLETE);
        assertThat(task.getBody().getStorage().getValue()).isEqualTo("<p>do</p>");
        assertThat(fake.lastTo("/wiki/api/v2/tasks/t1").params())
                .containsExactlyEntriesOf(Map.of("body-format", "storage"));
    }

    @Test
    void batchGetUsersChunksToTheApiMaximum() throws Exception {
        fake.stub("/wiki/api/v2/users-bulk", "{\"results\":[{\"accountId\":\"acc-1\","
                + "\"accountType\":\"atlassian\",\"accountStatus\":\"active\","
                + "\"displayName\":\"Ada\",\"publicName\":\"ada\"}]}");
        BatchGetUsersRequest.Builder request = BatchGetUsersRequest.newBuilder();
        for (int i = 0; i < 300; i++) {
            request.addAccountIds("acc-" + i);
        }
        request.addAccountIds("acc-0"); // duplicates collapse

        BatchGetUsersResponse response = stub.batchGetUsers(request.build());

        assertThat(response.getUsersList()).hasSize(2);
        assertThat(response.getUsers(0).getAccountType()).isEqualTo(AccountType.ACCOUNT_TYPE_ATLASSIAN);
        List<FakeConfluenceServer.RecordedRequest> calls = fake.requestsTo("/wiki/api/v2/users-bulk");
        assertThat(calls).hasSize(2).allSatisfy(c -> assertThat(c.method()).isEqualTo("POST"));
        ObjectMapper json = new ObjectMapper();
        assertThat(json.readTree(calls.get(0).body()).path("accountIds")).hasSize(250);
        assertThat(json.readTree(calls.get(1).body()).path("accountIds")).hasSize(50);
        assertThat(json.readTree(calls.get(1).body()).path("accountIds").get(0).asString())
                .isEqualTo("acc-250");
    }

    @Test
    void classificationLevelsListAndResolvePerTarget() {
        String level = "{\"id\":\"cl1\",\"status\":\"PUBLISHED\",\"order\":1,\"name\":\"Internal\","
                + "\"description\":\"d\",\"guideline\":\"g\",\"color\":\"RED_BOLD\"}";
        fake.stub("/wiki/api/v2/classification-levels", "[" + level + "]");
        fake.stub("/wiki/api/v2/pages/200/classification-level", level);
        fake.stub("/wiki/api/v2/whiteboards/w1/classification-level", level);
        fake.stub("/wiki/api/v2/spaces/100/classification-level/default", level);

        ListClassificationLevelsResponse levels = stub.listClassificationLevels(
                ListClassificationLevelsRequest.getDefaultInstance());
        assertThat(levels.getLevelsList()).singleElement().satisfies(l -> {
            assertThat(l.getStatus()).isEqualTo(ClassificationLevelStatus.CLASSIFICATION_LEVEL_STATUS_PUBLISHED);
            assertThat(l.getColor()).isEqualTo(ClassificationLevelColor.CLASSIFICATION_LEVEL_COLOR_RED_BOLD);
        });

        stub.getClassificationLevel(GetClassificationLevelRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE).setId("200"))
                .setStatus(ContentStatus.CONTENT_STATUS_DRAFT).build());
        assertThat(fake.lastTo("/wiki/api/v2/pages/200/classification-level").params())
                .containsExactlyEntriesOf(Map.of("status", "draft"));
        assertThat(stub.getClassificationLevel(GetClassificationLevelRequest.newBuilder()
                .setSpaceId("100").build()).getLevel().getName()).isEqualTo("Internal");
        stub.getClassificationLevel(GetClassificationLevelRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_WHITEBOARD)
                        .setId("w1")).build());
        // Whiteboard classification has no status parameter; folders have no classification.
        assertInvalid(() -> stub.getClassificationLevel(GetClassificationLevelRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_WHITEBOARD)
                        .setId("w1"))
                .setStatus(ContentStatus.CONTENT_STATUS_ARCHIVED).build()));
        assertInvalid(() -> stub.getClassificationLevel(GetClassificationLevelRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_FOLDER)
                        .setId("f1")).build()));
    }

    @Test
    void dataPolicyRpcsMapTheirRoutes() {
        fake.stub("/wiki/api/v2/data-policies/spaces", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"100\",\"key\":\"ENG\",\"name\":\"Engineering\","
                        + "\"dataPolicy\":{\"anyContentBlocked\":true}}"));
        fake.stub("/wiki/api/v2/data-policies/metadata", "{\"anyContentBlocked\":true}");

        List<DataPolicy> policies = new ArrayList<>();
        stub.listDataPolicySpaces(ListDataPolicySpacesRequest.newBuilder().addIds("100")
                .addKeys("ENG").setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_KEY)
                        .setDescending(true)).build())
                .forEachRemaining(r -> policies.add(r.getDataPolicy()));

        assertThat(policies).singleElement().satisfies(p -> {
            assertThat(p.getKey()).isEqualTo("ENG");
            assertThat(p.getAnyContentBlocked()).isTrue();
        });
        assertThat(fake.lastTo("/wiki/api/v2/data-policies/spaces").params())
                .containsExactlyInAnyOrderEntriesOf(Map.of("limit", "100", "ids", "100",
                        "keys", "ENG", "sort", "-key"));
        assertThat(stub.getDataPolicyMetadata(GetDataPolicyMetadataRequest.getDefaultInstance())
                .getDataPolicyMetadata().getAnyContentBlocked()).isTrue();
    }

    @Test
    void contentAndSpacePropertiesForwardKeyAndSort() {
        String property = ConfluenceFixtures.propertyJson("p1", "editor", "\"v2\"");
        fake.stub("/wiki/api/v2/comments/c1/properties", ConfluenceFixtures.listJson(null, "", property));
        fake.stub("/wiki/api/v2/embeds/e1/properties", ConfluenceFixtures.listJson(null, "", property));
        fake.stub("/wiki/api/v2/spaces/100/properties", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.spacePropertyJson("sp1", "theme", "{\"a\":1}")));

        List<ContentProperty> properties = new ArrayList<>();
        stub.listContentProperties(ListContentPropertiesRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_FOOTER_COMMENT)
                        .setId("c1"))
                .setKey("editor").setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_KEY)
                        .setDescending(true)).build())
                .forEachRemaining(r -> properties.add(r.getProperty()));
        assertThat(properties).singleElement().satisfies(p -> {
            assertThat(p.getKey()).isEqualTo(PropertyKey.PROPERTY_KEY_EDITOR);
            assertThat(p.getValue().getStringValue()).isEqualTo("v2");
        });
        assertThat(fake.lastTo("/wiki/api/v2/comments/c1/properties").params())
                .containsExactlyInAnyOrderEntriesOf(Map.of("limit", "100", "key", "editor",
                        "sort", "-key"));
        stub.listContentProperties(ListContentPropertiesRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_SMART_LINK)
                        .setId("e1")).build()).forEachRemaining(r -> { });
        assertThat(fake.requestsTo("/wiki/api/v2/embeds/e1/properties")).hasSize(1);

        List<SpaceProperty> spaceProperties = new ArrayList<>();
        stub.listSpaceProperties(ListSpacePropertiesRequest.newBuilder().setSpaceId("100")
                .setKey("theme").build()).forEachRemaining(r -> spaceProperties.add(r.getProperty()));
        assertThat(spaceProperties.get(0).getCustomKey()).isEqualTo("theme");
        assertThat(fake.lastTo("/wiki/api/v2/spaces/100/properties").params())
                .containsExactlyInAnyOrderEntriesOf(Map.of("limit", "100", "key", "theme"));
    }

    @Test
    void listLabelsFansOutOnePrefixPerCallOnScopedRoutes() {
        fake.stub("/wiki/api/v2/spaces/100/labels?limit=100&prefix=team",
                ConfluenceFixtures.listJson(null, "", ConfluenceFixtures.labelJson("l2", "roadmap")));
        fake.stub("/wiki/api/v2/spaces/100/labels?limit=100&prefix=my",
                ConfluenceFixtures.listJson(null, "", ConfluenceFixtures.labelJson("l1", "mine")));

        List<Label> labels = new ArrayList<>();
        stub.listLabels(ListLabelsRequest.newBuilder().setSpaceId("100")
                .addPrefixes(LabelPrefix.LABEL_PREFIX_TEAM).addPrefixes(LabelPrefix.LABEL_PREFIX_MY)
                .addPrefixes(LabelPrefix.LABEL_PREFIX_TEAM) // duplicates collapse
                .build()).forEachRemaining(r -> labels.add(r.getLabel()));

        assertThat(labels).extracting(Label::getName).containsExactly("roadmap", "mine");
        assertThat(fake.requestsTo("/wiki/api/v2/spaces/100/labels"))
                .extracting(r -> r.params().get("prefix")).containsExactly("team", "my");
    }

    @Test
    void batchGetUsersRefusesAnUndefinedNextLink() {
        fake.stub("/wiki/api/v2/users-bulk", "{\"results\":[{\"accountId\":\"acc-1\",\"accountType\":\"atlassian\",\"accountStatus\":\"active\",\"displayName\":\"Ada\",\"publicName\":\"ada\"}],"
                + "\"_links\":{\"base\":\"https://x.atlassian.net/wiki\","
                + "\"next\":\"/wiki/api/v2/users-bulk?cursor=abc\"}}");

        assertThatThrownBy(() -> stub.batchGetUsers(BatchGetUsersRequest.newBuilder()
                .addAccountIds("acc-1").build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(
                        e.getStatus().getCode()).isEqualTo(Status.Code.INTERNAL));

        // `_links.base` alone (the documented shape) is fine.
        fake.stub("/wiki/api/v2/users-bulk", "{\"results\":[{\"accountId\":\"acc-1\",\"accountType\":\"atlassian\",\"accountStatus\":\"active\",\"displayName\":\"Ada\",\"publicName\":\"ada\"}],"
                + "\"_links\":{\"base\":\"https://x.atlassian.net/wiki\"}}");
        assertThat(stub.batchGetUsers(BatchGetUsersRequest.newBuilder().addAccountIds("acc-1")
                .build()).getUsersList()).extracting(User::getAccountId).containsExactly("acc-1");
    }

    @Test
    void getVersionReadsTheDetailedVersionPerContentKind() {
        String detail = "{\"number\":3,\"authorId\":\"acc-1\",\"message\":\"m\","
                + "\"createdAt\":\"2024-03-01T00:00:00.000Z\",\"minorEdit\":true,"
                + "\"contentTypeModified\":false,\"collaborators\":[\"acc-1\",\"acc-2\"],"
                + "\"prevVersion\":2,\"nextVersion\":4}";
        fake.stub("/wiki/api/v2/pages/200/versions/3", detail);
        fake.stub("/wiki/api/v2/inline-comments/c2/versions/3", detail);

        DetailedVersion version = stub.getVersion(GetVersionRequest.newBuilder()
                .setContent(ref(ContentType.CONTENT_TYPE_PAGE, "200")).setNumber(3).build()).getVersion();
        assertThat(version.getNumber()).isEqualTo(3);
        assertThat(version.getAuthorId()).isEqualTo("acc-1");
        assertThat(version.getMinorEdit()).isTrue();
        assertThat(version.getCollaboratorsList()).containsExactly("acc-1", "acc-2");
        assertThat(version.getPrevVersion()).isEqualTo(2);
        assertThat(version.getNextVersion()).isEqualTo(4);
        assertThat(version.getCreatedAt().getSeconds()).isEqualTo(T1.getEpochSecond());

        assertThat(stub.getVersion(GetVersionRequest.newBuilder()
                .setContent(ref(ContentType.CONTENT_TYPE_INLINE_COMMENT, "c2")).setNumber(3).build())
                .getVersion().getNumber()).isEqualTo(3);
        assertInvalid(() -> stub.getVersion(GetVersionRequest.newBuilder()
                .setContent(ref(ContentType.CONTENT_TYPE_WHITEBOARD, "w1")).setNumber(3).build()));
        assertInvalid(() -> stub.getVersion(GetVersionRequest.newBuilder()
                .setContent(ref(ContentType.CONTENT_TYPE_PAGE, "200")).build()));
    }

    @Test
    void listLikesStreamsAcrossPagesAndGetLikeCountReadsTheCount() {
        fake.stub("/wiki/api/v2/footer-comments/c1/likes/users", ConfluenceFixtures.listJson("n2",
                "/wiki/api/v2/footer-comments/c1/likes/users", "{\"accountId\":\"acc-1\"}"));
        fake.stub("/wiki/api/v2/footer-comments/c1/likes/users?cursor=n2",
                ConfluenceFixtures.listJson(null, "", "{\"accountId\":\"acc-2\"}"));
        fake.stub("/wiki/api/v2/blogposts/300/likes/count", "{\"count\":42}");

        List<Like> likes = new ArrayList<>();
        stub.listLikes(ListLikesRequest.newBuilder()
                .setContent(ref(ContentType.CONTENT_TYPE_FOOTER_COMMENT, "c1")).build())
                .forEachRemaining(r -> likes.add(r.getLike()));
        assertThat(likes).extracting(Like::getAccountId).containsExactly("acc-1", "acc-2");
        assertThat(fake.requestsTo("/wiki/api/v2/footer-comments/c1/likes/users").getFirst().params())
                .containsExactlyEntriesOf(Map.of("limit", "100"));

        assertThat(stub.getLikeCount(GetLikeCountRequest.newBuilder()
                .setContent(ref(ContentType.CONTENT_TYPE_BLOG_POST, "300")).build()).getCount())
                .isEqualTo(42);
        assertInvalid(() -> stub.getLikeCount(GetLikeCountRequest.newBuilder()
                .setContent(ref(ContentType.CONTENT_TYPE_ATTACHMENT, "a1")).build()));
        assertInvalid(() -> stub.listLikes(ListLikesRequest.newBuilder()
                .setContent(ref(ContentType.CONTENT_TYPE_FOLDER, "f1")).build()).hasNext());
    }

    @Test
    void getContentAndSpacePropertyById() {
        fake.stub("/wiki/api/v2/comments/c1/properties/p1",
                ConfluenceFixtures.propertyJson("p1", "editor", "\"v2\""));
        fake.stub("/wiki/api/v2/databases/d1/properties/p2",
                ConfluenceFixtures.propertyJson("p2", "my-key", "7"));
        fake.stub("/wiki/api/v2/spaces/100/properties/sp1",
                ConfluenceFixtures.spacePropertyJson("sp1", "theme", "{\"a\":1}"));

        ContentProperty comment = stub.getContentProperty(GetContentPropertyRequest.newBuilder()
                .setContent(ref(ContentType.CONTENT_TYPE_INLINE_COMMENT, "c1")).setPropertyId("p1")
                .build()).getProperty();
        assertThat(comment.getId()).isEqualTo("p1");
        assertThat(comment.getKey()).isEqualTo(PropertyKey.PROPERTY_KEY_EDITOR);
        ContentProperty database = stub.getContentProperty(GetContentPropertyRequest.newBuilder()
                .setContent(ref(ContentType.CONTENT_TYPE_DATABASE, "d1")).setPropertyId("p2")
                .build()).getProperty();
        assertThat(database.getCustomKey()).isEqualTo("my-key");
        assertThat(database.getValue().getIntegerValue()).isEqualTo(7);

        SpaceProperty space = stub.getSpaceProperty(GetSpacePropertyRequest.newBuilder()
                .setSpaceId("100").setPropertyId("sp1").build()).getProperty();
        assertThat(space.getId()).isEqualTo("sp1");
        assertThat(space.getCustomKey()).isEqualTo("theme");

        assertInvalid(() -> stub.getContentProperty(GetContentPropertyRequest.newBuilder()
                .setContent(ref(ContentType.CONTENT_TYPE_PAGE, "200")).build()));
        assertInvalid(() -> stub.getSpaceProperty(GetSpacePropertyRequest.newBuilder()
                .setSpaceId("100").build()));
    }

    @Test
    void appPropertiesListAndGetByKey() {
        fake.stub("/wiki/api/v2/app/properties", ConfluenceFixtures.listJson(null, "",
                "{\"key\":\"config\",\"value\":{\"enabled\":true}}",
                "{\"key\":\"count\",\"value\":3}"));
        fake.stub("/wiki/api/v2/app/properties/my key", "{\"key\":\"my key\",\"value\":\"x\"}");

        List<AppProperty> properties = new ArrayList<>();
        stub.listAppProperties(ListAppPropertiesRequest.getDefaultInstance())
                .forEachRemaining(r -> properties.add(r.getProperty()));
        assertThat(properties).extracting(AppProperty::getCustomKey).containsExactly("config", "count");
        assertThat(properties.get(1).getValue().getIntegerValue()).isEqualTo(3);

        AppProperty one = stub.getAppProperty(GetAppPropertyRequest.newBuilder().setKey("my key").build())
                .getProperty();
        assertThat(one.getCustomKey()).isEqualTo("my key");
        assertThat(one.getValue().getStringValue()).isEqualTo("x");
        assertInvalid(() -> stub.getAppProperty(GetAppPropertyRequest.getDefaultInstance()));
    }
}
