package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ConfluenceEventAction;
import ai.pipestream.confluence.v1.ConfluenceEventObject;
import ai.pipestream.confluence.v1.SyncRequest;
import ai.pipestream.confluence.v1.WatchChangesResponse;
import tools.jackson.databind.ObjectMapper;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The whiteboard, database, Smart Link and folder events, the live doc events
 * and the space permission event of the Forge app, as the Forge events
 * reference (developer.atlassian.com/platform/forge/events-reference/confluence/)
 * documents their payloads: each maps to a typed event and resolves to a
 * re-read of what it names.
 */
class ConfluenceChangeForgeEventsTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private FakeConfluenceServer fake;
    private ConfluenceChangeGrpcService service;
    private final List<WatchChangesResponse> sent = new ArrayList<>();
    private ConfluenceChangeGrpcService.Emitter out;

    @BeforeEach
    void start() throws Exception {
        fake = FakeConfluenceServer.start();
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder().baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai").apiToken("token-123").build();
        ConfluenceClient client = new ConfluenceClient(config.baseUrl(), config.email(),
                config.apiToken(), Duration.ZERO);
        service = new ConfluenceChangeGrpcService(ConfluenceGrpcService.builder()
                .defaultConnection(config, client)
                .build(), null, Clock.systemUTC());
        out = new ConfluenceChangeGrpcService.Emitter(new StreamObserver<>() {
            @Override
            public void onNext(WatchChangesResponse value) {
                sent.add(value);
            }

            @Override
            public void onError(Throwable t) {
                throw new AssertionError(t);
            }

            @Override
            public void onCompleted() {
                // Not ended by these tests.
            }
        }, "");
    }

    @AfterEach
    void stop() {
        fake.close();
    }

    /** The reference's page event payload, with the content's type, subtype and extra fields. */
    private static ConfluenceEvent contentEvent(String eventType, String id, String type,
            String extra) throws Exception {
        return ForgeEventQueue.event("evt:000000000000001:k", JSON.readTree("""
                {"eventType":"%s",
                 "atlassianId":"4ad9aa0c52dc1b420a791d12",
                 "eventCreatedDate":"2021-01-20T06:29:21.907Z",
                 "suppressNotifications":false,
                 "selfGenerated":false,
                 %s
                 "content":{"id":"%s","type":"%s","status":"current","title":"A brand new item",
                   "space":{"id":827392002,"key":"SP","alias":"SP","name":"Project: Sample Project",
                            "type":"global","status":"current"},
                   "version":{"when":"2021-01-20T06:29:21.707Z","number":1}}}
                """.formatted(eventType, extra, id, type)));
    }

    private List<ConfluenceChange> changes() {
        return sent.stream().filter(WatchChangesResponse::hasChange)
                .map(WatchChangesResponse::getChange).toList();
    }

    private static String node(String id, String type) {
        return "{\"id\":\"" + id + "\",\"type\":\"" + type + "\",\"title\":\"A brand new item\","
                + "\"spaceId\":\"827392002\",\"status\":\"current\"}";
    }

    @Test
    void theTreeItemEventsMapAndAreReReadAsTheirItem() throws Exception {
        record Case(String event, String id, String type, String segment,
                ConfluenceEventObject object, ConfluenceEventAction action, String extra,
                Predicate<ConfluenceEntity> holds) {
        }
        List<Case> cases = List.of(
                new Case("avi:confluence:created:whiteboard", "838205441", "whiteboard",
                        "whiteboards", ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_WHITEBOARD,
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, "",
                        ConfluenceEntity::hasWhiteboard),
                new Case("avi:confluence:moved:folder", "838205442", "folder", "folders",
                        ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_FOLDER,
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_MOVED, "",
                        ConfluenceEntity::hasFolder),
                new Case("avi:confluence:copied:database", "838205443", "database", "databases",
                        ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_DATABASE,
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_COPIED, "",
                        ConfluenceEntity::hasDatabase),
                new Case("avi:confluence:created:embed", "838205444", "embed", "embeds",
                        ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_EMBED,
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, "",
                        ConfluenceEntity::hasSmartLink),
                new Case("avi:confluence:moved:whiteboard", "838205445", "whiteboard",
                        "whiteboards", ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_WHITEBOARD,
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_MOVED, "",
                        ConfluenceEntity::hasWhiteboard),
                new Case("avi:confluence:copied:embed", "838205446", "embed", "embeds",
                        ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_EMBED,
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_COPIED, "",
                        ConfluenceEntity::hasSmartLink));
        for (Case c : cases) {
            sent.clear();
            fake.stub("/wiki/api/v2/" + c.segment() + "/" + c.id(), node(c.id(), c.type()));
            ConfluenceEvent event = contentEvent(c.event(), c.id(), c.type(), c.extra());

            assertThat(event.getObject()).as(c.event()).isEqualTo(c.object());
            assertThat(event.getAction()).as(c.event()).isEqualTo(c.action());
            assertThat(event.getContentId()).isEqualTo(c.id());
            assertThat(event.getContentType()).isEqualTo(c.type());
            assertThat(event.getSpaceId()).isEqualTo("827392002");
            assertThat(event.getSpaceKey()).isEqualTo("SP");

            service.resolve(SyncRequest.getDefaultInstance(), event, out);

            // The item's security records ride along; the item itself is sent once.
            assertThat(changes()).as(c.event())
                    .filteredOn(ch -> ch.getEntity().getEntityId().equals(c.id()))
                    .singleElement().satisfies(change -> {
                assertThat(change.getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_UPSERT);
                assertThat(change.getEntity().getEntityId()).isEqualTo(c.id());
                assertThat(c.holds().test(change.getEntity())).isTrue();
                assertThat(change.getEvent()).isEqualTo(event);
            });
        }
    }

    @Test
    void thePageMoveAndCopyEventsCarryTheOldParentAndTheOrigin() throws Exception {
        // The reference documents prevContent (the old page) for moved:page and
        // originContentId for copied:page only. Its Content type lists no
        // parentId; the mapping reads prevContent.parentId when it is sent.
        ConfluenceEvent moved = contentEvent("avi:confluence:moved:page", "838205441", "page",
                "\"prevContent\":{\"id\":\"838205441\",\"type\":\"page\",\"status\":"
                        + "\"current\",\"title\":\"A brand new item\",\"parentId\":\"700\"},");
        ConfluenceEvent copied = contentEvent("avi:confluence:copied:page", "838205442", "page",
                "\"originContentId\":\"838205400\",");

        assertThat(moved.getAction()).isEqualTo(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_MOVED);
        assertThat(moved.getObject()).isEqualTo(ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE);
        assertThat(moved.getPreviousParentId()).isEqualTo("700");
        assertThat(moved.getOriginContentId()).isEmpty();
        assertThat(copied.getAction()).isEqualTo(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_COPIED);
        assertThat(copied.getContentId()).isEqualTo("838205442");
        assertThat(copied.getOriginContentId()).isEqualTo("838205400");
        assertThat(copied.getPreviousParentId()).isEmpty();
    }

    @Test
    void theLiveDocEventsMapToTheirActionsAndReReadThePage() throws Exception {
        fake.stub("/wiki/api/v2/pages/838205441", ConfluenceFixtures.pageJson("838205441",
                "827392002", "Live notes", "2021-01-20T06:29:21.707Z"));
        for (String sub : List.of("footer-comments", "inline-comments", "attachments", "labels",
                "properties")) {
            fake.stub("/wiki/api/v2/pages/838205441/" + sub, ConfluenceFixtures.emptyListJson());
        }
        record Case(String event, ConfluenceEventAction action, String trigger) {
        }
        for (Case c : List.of(
                new Case("avi:confluence:initialized:page",
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_INITIALIZED, ""),
                new Case("avi:confluence:started:page",
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_STARTED, "edit_page"),
                new Case("avi:confluence:snapshotted:page",
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_SNAPSHOTTED, "edit_page"),
                new Case("avi:confluence:published:page",
                        ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PUBLISHED, "edit_page"))) {
            sent.clear();
            String extra = c.trigger().isEmpty() ? "" : "\"updateTrigger\":\"" + c.trigger() + "\",";
            ConfluenceEvent event = ForgeEventQueue.event("evt:000000000000002:k",
                    JSON.readTree(contentPayload(c.event(), extra)));

            assertThat(event.getObject()).isEqualTo(ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE);
            assertThat(event.getAction()).as(c.event()).isEqualTo(c.action());
            assertThat(event.getContentSubType()).isEqualTo("live");
            assertThat(event.getUpdateTrigger()).isEqualTo(c.trigger());

            service.resolve(SyncRequest.getDefaultInstance(), event, out);

            assertThat(changes()).as(c.event()).filteredOn(ch -> ch.getEntity().hasPage())
                    .singleElement().satisfies(change -> {
                        assertThat(change.getOperation())
                                .isEqualTo(ChangeOperation.CHANGE_OPERATION_UPSERT);
                        assertThat(change.getEntity().getPage().getId()).isEqualTo("838205441");
                    });
        }
    }

    /** A live doc event: the page payload with {@code subType} live. */
    private static String contentPayload(String eventType, String extra) {
        return """
                {"eventType":"%s","atlassianId":"4ad9aa0c52dc1b420a791d12",
                 "eventCreatedDate":"2021-01-20T06:29:21.907Z","suppressNotifications":false,
                 "selfGenerated":false,%s
                 "content":{"id":"838205441","type":"page","subType":"live","status":"current",
                   "title":"Live notes",
                   "space":{"id":827392002,"key":"SP","alias":"SP","name":"Project: Sample Project",
                            "type":"global","status":"current"},
                   "version":{"when":"2021-01-20T06:29:21.707Z","number":1}}}
                """.formatted(eventType, extra);
    }

    @Test
    void aSpacePermissionEventReReadsTheSpaceAndItsGrants() throws Exception {
        ConfluenceEvent event = ForgeEventQueue.event("evt:000000000000003:k", JSON.readTree("""
                {"eventType":"avi:confluence:permissions_updated:space:V2",
                 "atlassianId":"4ad9aa0c52dc1b420a791d12",
                 "eventCreatedDate":"2021-01-20T06:29:21.907Z",
                 "space":{"id":827392002,"key":"SP","alias":"SP","name":"Project: Sample Project",
                          "type":"global","status":"current",
                          "history":{"createdDate":"2021-01-20T06:29:20.501Z"}}}"""));
        fake.stub("/wiki/api/v2/spaces/827392002",
                ConfluenceFixtures.spaceJson("827392002", "SP", "Project: Sample Project"));
        fake.stub("/wiki/api/v2/spaces/827392002/permissions", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"sp-1\",\"principal\":{\"type\":\"group\",\"id\":\"g1\"},"
                        + "\"operation\":{\"key\":\"read\",\"targetType\":\"space\"}}"));
        fake.stub("/wiki/api/v2/spaces/827392002/role-assignments", ConfluenceFixtures.listJson(
                null, "", "{\"principal\":{\"principalType\":\"GROUP\",\"principalId\":"
                        + "\"g1\"},\"roleId\":\"r1\"}"));

        assertThat(event.getObject()).isEqualTo(ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_SPACE);
        assertThat(event.getAction())
                .isEqualTo(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PERMISSIONS_UPDATED);
        assertThat(event.getSpaceId()).isEqualTo("827392002");
        assertThat(event.getSpaceKey()).isEqualTo("SP");

        service.resolve(SyncRequest.getDefaultInstance(), event, out);

        assertThat(changes()).filteredOn(c -> c.getEntity().hasSpace()).singleElement()
                .satisfies(change -> {
                    assertThat(change.getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_UPSERT);
                    assertThat(change.getEntity().getSpace().getKey()).isEqualTo("SP");
                });
        // The grant and the role assignment the event is about reach the stream.
        assertThat(changes()).filteredOn(c -> c.getEntity().hasSpacePermissionAssignment())
                .singleElement().satisfies(c -> assertThat(c.getEntity()
                        .getSpacePermissionAssignment().getId()).isEqualTo("sp-1"));
        assertThat(changes()).filteredOn(c -> c.getEntity().hasSpaceRoleAssignment())
                .singleElement().satisfies(c -> assertThat(c.getEntity().getSpaceRoleAssignment()
                        .getRoleId()).isEqualTo("r1"));
        assertThat(changes()).filteredOn(c -> c.getEntity().hasSpaceAccess())
                .singleElement().satisfies(c -> assertThat(c.getEntity().getEntityId())
                        .isEqualTo("space:827392002/access"));
    }
}
