package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AddGroupMemberRequest;
import ai.pipestream.confluence.v1.AddLabelsRequest;
import ai.pipestream.confluence.v1.AttachmentUpdate;
import ai.pipestream.confluence.v1.CommentCreate;
import ai.pipestream.confluence.v1.CommentUpdate;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.ContentBody;
import ai.pipestream.confluence.v1.ContentRef;
import ai.pipestream.confluence.v1.ContentType;
import ai.pipestream.confluence.v1.CreateContentPropertyRequest;
import ai.pipestream.confluence.v1.CreateFolderRequest;
import ai.pipestream.confluence.v1.CreateFooterCommentRequest;
import ai.pipestream.confluence.v1.CreateGroupRequest;
import ai.pipestream.confluence.v1.CreateInlineCommentRequest;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.CreateSpacePropertyRequest;
import ai.pipestream.confluence.v1.CreateSpaceRequest;
import ai.pipestream.confluence.v1.LabelInput;
import ai.pipestream.confluence.v1.PropertyKey;
import ai.pipestream.confluence.v1.PropertyValue;
import ai.pipestream.confluence.v1.StorageBody;
import ai.pipestream.confluence.v1.UpdateAttachmentPropertiesRequest;
import ai.pipestream.confluence.v1.UpdateContentPropertyRequest;
import ai.pipestream.confluence.v1.UpdateFooterCommentRequest;
import ai.pipestream.confluence.v1.UpdateInlineCommentRequest;
import ai.pipestream.confluence.v1.UpdatePageRequest;
import ai.pipestream.confluence.v1.UpdateSpacePropertyRequest;
import ai.pipestream.confluence.v1.UpdateSpaceRequest;
import ai.pipestream.confluence.v1.UploadAttachmentHeader;
import ai.pipestream.confluence.v1.WikiBody;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.DeleteMode;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FieldFitPolicy;
import ai.pipestream.integration.v1.FitPolicy;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.KindCapabilities;
import ai.pipestream.integration.v1.SourceOfRecord;
import ai.pipestream.integration.v1.WriteContentChunk;
import ai.pipestream.integration.v1.WriteContentEnd;
import ai.pipestream.integration.v1.WriteHeader;
import ai.pipestream.integration.v1.WriteNote;
import ai.pipestream.integration.v1.WriteNoteCase;
import ai.pipestream.integration.v1.WriteOperation;
import ai.pipestream.integration.v1.WriteReceipt;
import ai.pipestream.integration.v1.WriteRequest;
import ai.pipestream.integration.v1.WriteResponse;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import com.google.rpc.ErrorInfo;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Write of the connector platform's {@code ConnectorService} against the
 * fake site, called with the context the platform's catalog resolves: each
 * write is answered once, a receipt carries the revision a later read of
 * the entity sends, and a write the connector cannot make as asked is
 * refused with the contract's reason before Confluence is changed.
 */
class ConfluenceWriteTest {

    private static final String V2 = "/wiki/api/v2/";
    private static final String V1_CONTENT = "/wiki/rest/api/content/";
    private static final Instant NOW = Instant.parse("2024-03-10T12:00:00Z");
    private static final FakeConfluenceServer.Stub NO_CONTENT = new FakeConfluenceServer.Stub(204, "", Map.of());

    private final List<String[]> spaces = new CopyOnWriteArrayList<>();
    private FakeConfluenceServer fake;
    private ConfluenceConnectorGrpcService service;
    private PlatformStack platform;
    private PassRecorder recorder;
    private String connectionId;

    @BeforeEach
    void startStack() throws Exception {
        fake = FakeConfluenceServer.start();
        service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO),
                () -> NOW);
        platform = PlatformStack.start(service);
        recorder = new PassRecorder(platform.ledgerWrite());
        EngSite.stub(fake, spaces);
        fake.stub(V2 + "spaces/100", ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"));
        fake.stub(V2 + "pages/200", page("200", "Design Doc"));
        fake.stub(V2 + "footer-comments/c1", ConfluenceFixtures.footerCommentJson("c1", "200"));
        fake.stub(V2 + "inline-comments/c2", ConfluenceFixtures.inlineCommentJson("c2", "200"));
        fake.stub(V2 + "attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200"));
        connectionId = platform.connect(settings().build(), "token-123").getConnectionId();
    }

    @AfterEach
    void stopStack() {
        platform.close();
        service.close();
        fake.close();
    }

    // ======================================================================
    // WHAT THE CONNECTOR DECLARES
    // ======================================================================

    @Test
    void describeNamesThePatchOfEachWrittenKindAndEveryNamedTypeIsRegistered() {
        Map<String, EntityKind> kinds = platform.connector().describe(DescribeRequest.getDefaultInstance())
                .getConnector().getKindsList().stream().collect(Collectors.toMap(EntityKind::getKind, kind -> kind));

        KindCapabilities page = kinds.get("page").getCapabilities();
        assertThat(page.getCreateType()).isEqualTo("ai.pipestream.confluence.v1.CreatePageRequest");
        assertThat(page.getWriteType()).isEqualTo("ai.pipestream.confluence.v1.UpdatePageRequest");
        assertThat(page.getSupportsCreate()).isTrue();
        assertThat(page.getSupportsDelete()).isTrue();
        assertThat(page.getSupportsContentWrite()).isFalse();
        assertThat(kinds.get("comment").getCapabilities().getCreateType())
                .isEqualTo("ai.pipestream.confluence.v1.CommentCreate");
        assertThat(kinds.get("comment").getCapabilities().getWriteType())
                .isEqualTo("ai.pipestream.confluence.v1.CommentUpdate");
        KindCapabilities attachment = kinds.get("attachment").getCapabilities();
        assertThat(attachment.getCreateType()).isEqualTo("ai.pipestream.confluence.v1.UploadAttachmentHeader");
        assertThat(attachment.getWriteType()).isEqualTo("ai.pipestream.confluence.v1.AttachmentUpdate");
        assertThat(attachment.getSupportsContentWrite()).isTrue();
        // Created and deleted, never changed.
        KindCapabilities whiteboard = kinds.get("whiteboard").getCapabilities();
        assertThat(whiteboard.getCreateType()).isEqualTo("ai.pipestream.confluence.v1.CreateWhiteboardRequest");
        assertThat(whiteboard.getWriteType()).isEmpty();
        assertThat(whiteboard.getSupportsDelete()).isTrue();

        List<String> written = kinds.values().stream()
                .filter(kind -> kind.getActionsList().stream()
                        .anyMatch(action -> action.getAction() == Action.ACTION_WRITE))
                .map(EntityKind::getKind).sorted().toList();
        assertThat(written).containsExactly("attachment", "blog_post", "comment", "content_property", "database",
                "folder", "group", "group_member", "label", "page", "smart_link", "space", "space_property",
                "whiteboard");
        // A CREATE names its kind by the type of its patch alone.
        assertThat(kinds.values().stream().map(kind -> kind.getCapabilities().getCreateType())
                .filter(type -> !type.isEmpty())).doesNotHaveDuplicates().hasSize(14);
        KindCapabilities label = kinds.get("label").getCapabilities();
        assertThat(label.getCreateType()).isEqualTo("ai.pipestream.confluence.v1.AddLabelsRequest");
        assertThat(label.getWriteType()).isEmpty();
        assertThat(kinds.get("space_property").getCapabilities().getWriteType())
                .isEqualTo("ai.pipestream.confluence.v1.UpdateSpacePropertyRequest");
        // Access controls and users are not written through Write.
        for (String kind : List.of("user", "content_permission", "restriction_state", "space_role_assignment")) {
            assertThat(kinds.get(kind).getCapabilities().getSupportsDelete()).as(kind).isFalse();
        }
    }

    // ======================================================================
    // CREATE
    // ======================================================================

    @Test
    void aCreatedPageIsReadBackAndTheReceiptCarriesTheRevisionTheNextReadSends() throws Exception {
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(page("900", "Runbook")));
        fake.stub(V2 + "pages/900", page("900", "Runbook"));

        WriteReceipt receipt = ack(write(create("w1", ref("space", "100"), CreatePageRequest.newBuilder()
                .setTitle("Runbook").setBody(storage("<p>Hello Runbook</p>")).build())).get("w1"));

        FakeConfluenceServer.RecordedRequest post = fake.lastTo("POST", V2 + "pages");
        assertThat(post.body()).contains("\"spaceId\":\"100\"", "\"title\":\"Runbook\"",
                "\"representation\":\"storage\"").doesNotContain("parentId");
        assertThat(receipt.getEntity()).isEqualTo(ref("page", "900"));
        assertThat(receipt.getWebUrl()).isEqualTo(fake.baseUrl() + "/spaces/ENG/pages/900/Runbook");
        assertThat(receipt.getWrittenAt()).isEqualTo(Timestamp.newBuilder().setSeconds(NOW.getEpochSecond()).build());
        assertThat(receipt.getUnchanged()).isFalse();
        assertThat(receipt.getReplayed()).isFalse();
        assertThat(receipt.getNotesList()).isEmpty();
        assertThat(receipt.getWarningsList()).isEmpty();

        // The observation that follows the write carries the receipt's revision: the platform's echo rule.
        Entity observed = fetch("page", "900");
        assertThat(receipt.getRevisionId()).hasSize(64).isEqualTo(observed.getRevisionId());
        recorder.recordOne(observed);
        assertThat(platform.ledger().getAsset(GetAssetRequest.newBuilder().setRef(ref("page", "900")).build())
                .getAsset().getRevisionId()).isEqualTo(receipt.getRevisionId());
    }

    @Test
    void aWriteOverFourMebibytesReachesConfluenceThroughTheServer() throws Exception {
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(page("900", "Runbook")));
        fake.stub(V2 + "pages/900", page("900", "Runbook"));
        String body = "<p>" + "x".repeat(5 * 1024 * 1024) + "</p>";

        Server server = ConfluenceServer.startNetty(Transports.PLAINTEXT, 0, service);
        ManagedChannel channel = ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext()
                .build();
        try {
            WriteRequest write = create("w1", ref("space", "100"),
                    CreatePageRequest.newBuilder().setTitle("Runbook").setBody(storage(body)).build());
            WriteReceipt receipt = ack(WriteCalls.send(ConnectorServiceGrpc.newStub(channel), write)
                    .get(30, TimeUnit.SECONDS).get("w1"));

            assertThat(receipt.getEntity()).isEqualTo(ref("page", "900"));
            assertThat(fake.lastTo("POST", V2 + "pages").body()).hasSizeGreaterThan(body.length());
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    @Test
    void aPageUnderAContentItemTakesItsSpaceFromThatItem() throws Exception {
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(page("900", "Runbook")));
        fake.stub(V2 + "pages/900", page("900", "Runbook"));

        ack(write(create("w1", ref("page", "200"), CreatePageRequest.newBuilder().setTitle("Runbook").build()))
                .get("w1"));
        assertThat(fake.lastTo("POST", V2 + "pages").body()).contains("\"spaceId\":\"100\"", "\"parentId\":\"200\"");
        assertThat(methods(V2 + "pages/200")).containsExactly("GET");

        // A patch that names the space spares the read of the parent.
        fake.clearRequests();
        ack(write(create("w2", ref("folder", "f1"), CreatePageRequest.newBuilder().setTitle("Runbook")
                .setSpaceId("100").build())).get("w2"));
        assertThat(fake.lastTo("POST", V2 + "pages").body()).contains("\"spaceId\":\"100\"", "\"parentId\":\"f1\"");
        assertThat(fake.requestsTo(V2 + "folders/f1")).isEmpty();
    }

    @Test
    void aCreateThatDoesNotFitItsKindIsRefusedBeforeConfluenceIsChanged() throws Exception {
        CreatePageRequest patch = CreatePageRequest.newBuilder().setTitle("Runbook").build();
        Map<String, WriteResponse> answers = write(
                create("space", ref("space", "100"), patch.toBuilder().setSpaceId("101").build()),
                create("parent", ref("page", "200"), patch.toBuilder().setSpaceId("100").setParentId("201").build()),
                create("content-under-space", ref("space", "100"), patch.toBuilder().setParentId("200").build()),
                create("type", ref("space", "100"), settings().build()),
                frame(header("no-patch").setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                        .setParent(ref("space", "100"))));
        for (String id : List.of("space", "parent", "content-under-space", "type", "no-patch")) {
            assertThat(code(answers.get(id))).as(id).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(reasons(answers.get(id))).as(id).containsExactly("WRITE_INVALID_PATCH");
        }

        Map<String, WriteResponse> refused = write(
                frame(header("target").setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                        .setTarget(ref("page", "200")).setParent(ref("space", "100")).setPatch(Any.pack(patch))),
                frame(header("no-parent").setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                        .setPatch(Any.pack(patch))),
                create("under-a-comment", ref("comment", "c1"), patch),
                create("other-connection", ref("space", "100").toBuilder().setConnectionId("elsewhere").build(),
                        patch),
                frame(header("expected").setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                        .setParent(ref("space", "100")).setPatch(Any.pack(patch)).setExpectedRevisionId("abc")));
        for (String id : List.of("target", "no-parent", "under-a-comment", "other-connection", "expected")) {
            assertThat(code(refused.get(id))).as(id).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(reasons(refused.get(id))).as(id).isEmpty();
        }
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aParentThatDoesNotExistIsATargetMissing() throws Exception {
        WriteResponse answer = write(create("w1", ref("page", "999"),
                CreatePageRequest.newBuilder().setTitle("Runbook").build())).get("w1");

        assertThat(code(answer)).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(reasons(answer)).containsExactly("WRITE_TARGET_MISSING");
        assertThat(methods(V2 + "pages")).isEmpty();
    }

    @Test
    void whatConfluenceRefusesComesBackWithTheContractsReason() throws Exception {
        fake.stub("POST", V2 + "pages", 400, "{\"errors\":[{\"title\":\"A page with this title already exists\"}]}");
        WriteResponse invalid = write(create("w1", ref("space", "100"),
                CreatePageRequest.newBuilder().setTitle("Design Doc").build())).get("w1");
        assertThat(code(invalid)).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(reasons(invalid)).containsExactly("WRITE_INVALID_PATCH");
        assertThat(invalid.getError().getMessage()).contains("already exists");

        fake.stub("POST", V2 + "pages", 413, "{\"message\":\"Requests can be at most 5242880 bytes\"}");
        WriteResponse large = write(create("w3", ref("space", "100"),
                CreatePageRequest.newBuilder().setTitle("Large Doc").build())).get("w3");
        assertThat(code(large)).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(reasons(large)).containsExactly("WRITE_INVALID_PATCH");
        assertThat(large.getError().getMessage()).contains("5242880");

        fake.stub("POST", V2 + "pages", 401, "{}");
        WriteResponse rejected = write(create("w2", ref("space", "100"),
                CreatePageRequest.newBuilder().setTitle("Runbook").build())).get("w2");
        assertThat(code(rejected)).isEqualTo(Status.Code.UNAUTHENTICATED);
        assertThat(reasons(rejected)).containsExactly("UPSTREAM_UNAUTHENTICATED");
    }

    @Test
    void aWriteThatCannotBeReadBackIsStillAcknowledgedWithAWarningAndNoRevision() throws Exception {
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(page("900", "Runbook")));
        fake.stub(V2 + "pages/900", new FakeConfluenceServer.Stub(403, "{\"message\":\"no\"}", Map.of()));

        WriteReceipt receipt = ack(write(create("w1", ref("space", "100"),
                CreatePageRequest.newBuilder().setTitle("Runbook").build())).get("w1"));

        assertThat(receipt.getEntity()).isEqualTo(ref("page", "900"));
        assertThat(receipt.getRevisionId()).isEmpty();
        assertThat(receipt.getWarningsList()).singleElement().satisfies(warning -> {
            assertThat(warning.getCode()).isEqualTo(Status.Code.PERMISSION_DENIED.value());
            assertThat(warning.getMessage()).contains("the write was made", "page 900");
        });
    }

    // ======================================================================
    // UPDATE
    // ======================================================================

    @Test
    void aTitleOnlyChangeOfAPageGoesThroughTheTitleRouteAndGivesANewRevision() throws Exception {
        String before = fetch("page", "200").getRevisionId();
        fake.stub("PUT", V2 + "pages/200/title", FakeConfluenceServer.Stub.json(page("200", "Design Doc v2")));
        fake.when("PUT", V2 + "pages/200/title", () -> fake.stub(V2 + "pages/200", page("200", "Design Doc v2")));
        fake.clearRequests();

        WriteReceipt receipt = ack(write(update("w1", ref("page", "200"),
                UpdatePageRequest.newBuilder().setTitle("Design Doc v2").build())).get("w1"));

        assertThat(fake.lastTo("PUT", V2 + "pages/200/title").body())
                .contains("\"title\":\"Design Doc v2\"", "\"status\":\"current\"").doesNotContain("body");
        assertThat(fake.requests()).extracting(request -> request.method() + " " + request.path())
                .containsExactly("GET " + V2 + "pages/200", "PUT " + V2 + "pages/200/title", "GET " + V2 + "pages/200");
        assertThat(receipt.getEntity()).isEqualTo(ref("page", "200"));
        assertThat(receipt.getRevisionId()).isNotEqualTo(before).isEqualTo(fetch("page", "200").getRevisionId());
        assertThat(receipt.getNotesList()).isEmpty();
    }

    @Test
    void aPatchLeavesWhatItDoesNotNameAsItIsAndWritesOnTheVersionItRead() throws Exception {
        fake.stub("PUT", V2 + "pages/200", FakeConfluenceServer.Stub.json(page("200", "Design Doc")));

        // The body alone: the title and status stay, the version is the one read plus one.
        ack(write(update("w1", ref("page", "200"), UpdatePageRequest.newBuilder()
                .setBody(storage("<p>New</p>")).setVersionMessage("from the platform").build())).get("w1"));
        String body = fake.lastTo("PUT", V2 + "pages/200").body();
        assertThat(body).contains("\"title\":\"Design Doc\"", "\"status\":\"current\"", "\"number\":4",
                "\"message\":\"from the platform\"", "<p>New</p>");

        // The owner alone: Confluence takes no update without a body, so the stored one is sent again.
        ack(write(update("w2", ref("page", "200"), UpdatePageRequest.newBuilder().setOwnerId("acc-9").build()))
                .get("w2"));
        assertThat(fake.lastTo("PUT", V2 + "pages/200").body())
                .contains("\"ownerId\":\"acc-9\"", "<p>Hello Design Doc</p>", "\"number\":4");

        // A version the caller names is the one sent.
        ack(write(update("w3", ref("page", "200"), UpdatePageRequest.newBuilder().setTitle("Other")
                .setExpectedVersion(7).build())).get("w3"));
        assertThat(fake.lastTo("PUT", V2 + "pages/200").body()).contains("\"number\":8", "\"title\":\"Other\"");
    }

    @Test
    void aPatchThatAsksForWhatIsStoredChangesNothing() throws Exception {
        String revision = fetch("page", "200").getRevisionId();
        fake.clearRequests();

        WriteReceipt receipt = ack(write(update("w1", ref("page", "200"), UpdatePageRequest.newBuilder()
                .setTitle("Design Doc").setBody(storage("<p>Hello Design Doc</p>")).build())).get("w1"));

        assertThat(receipt.getUnchanged()).isTrue();
        assertThat(receipt.getRevisionId()).isEqualTo(revision);
        assertThat(receipt.getEntity()).isEqualTo(ref("page", "200"));
        assertThat(fake.requests()).extracting(FakeConfluenceServer.RecordedRequest::method).containsOnly("GET");
    }

    @Test
    void aStaleExpectedRevisionIsAConflictAndSoIsConfluencesOwn() throws Exception {
        String current = fetch("page", "200").getRevisionId();
        UpdatePageRequest patch = UpdatePageRequest.newBuilder().setBody(storage("<p>New</p>")).build();
        fake.clearRequests();

        WriteResponse stale = write(frame(update(header("w1"), ref("page", "200"), patch)
                .setExpectedRevisionId("0000"))).get("w1");
        assertThat(code(stale)).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(reasons(stale)).containsExactly("WRITE_CONFLICT");
        assertThat(stale.getError().getMessage()).contains(current, "0000");
        assertThat(fake.requests()).extracting(FakeConfluenceServer.RecordedRequest::method).containsOnly("GET");

        // The current revision passes; another writer between the read and the write is Confluence's 409.
        fake.stub("PUT", V2 + "pages/200", 409, "{\"errors\":[{\"title\":\"Version must be incremented\"}]}");
        WriteResponse raced = write(frame(update(header("w2"), ref("page", "200"), patch)
                .setExpectedRevisionId(current))).get("w2");
        assertThat(code(raced)).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(reasons(raced)).containsExactly("WRITE_CONFLICT");

        fake.stub("PUT", V2 + "pages/200", FakeConfluenceServer.Stub.json(page("200", "Design Doc")));
        assertThat(write(frame(update(header("w3"), ref("page", "200"), patch).setExpectedRevisionId(current)))
                .get("w3").hasAck()).isTrue();
    }

    @Test
    void aTargetThatDoesNotExistOrIsNotWrittenIsRefused() throws Exception {
        UpdatePageRequest patch = UpdatePageRequest.newBuilder().setTitle("x").build();
        Map<String, WriteResponse> answers = write(
                update("gone", ref("page", "999"), patch),
                update("label", ref("label", "page:200/label/l1"), patch),
                update("whiteboard", ref("whiteboard", "w1"), patch),
                update("wrong-type", ref("page", "200"), CreatePageRequest.getDefaultInstance()),
                update("other-id", ref("page", "200"), patch.toBuilder().setId("201").build()),
                frame(header("no-target").setPatch(Any.pack(patch))),
                frame(update(header("with-parent"), ref("page", "200"), patch).setParent(ref("space", "100"))),
                frame(update(header("copy"), ref("page", "200"), patch)
                        .setSourceOfRecord(SourceOfRecord.getDefaultInstance())));

        assertThat(code(answers.get("gone"))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(reasons(answers.get("gone"))).containsExactly("WRITE_TARGET_MISSING");
        for (String id : List.of("label", "whiteboard", "copy")) {
            assertThat(code(answers.get(id))).as(id).isEqualTo(Status.Code.FAILED_PRECONDITION);
            assertThat(reasons(answers.get(id))).as(id).containsExactly("WRITE_UNSUPPORTED");
        }
        for (String id : List.of("wrong-type", "other-id")) {
            assertThat(code(answers.get(id))).as(id).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(reasons(answers.get(id))).as(id).containsExactly("WRITE_INVALID_PATCH");
        }
        for (String id : List.of("no-target", "with-parent")) {
            assertThat(code(answers.get(id))).as(id).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(reasons(answers.get(id))).as(id).isEmpty();
        }
        assertThat(fake.requests()).extracting(FakeConfluenceServer.RecordedRequest::method).containsOnly("GET");
    }

    @Test
    void aValueConfluenceStoresInAnotherFormIsReportedAsAWriteNote() throws Exception {
        String given = "<p>New  body</p>";
        String stored = page("200", "Design Doc").replace("<p>Hello Design Doc</p>", "<p>New body</p>");
        fake.stub("PUT", V2 + "pages/200", FakeConfluenceServer.Stub.json(stored));
        fake.when("PUT", V2 + "pages/200", () -> fake.stub(V2 + "pages/200", stored));

        WriteReceipt receipt = ack(write(update("w1", ref("page", "200"),
                UpdatePageRequest.newBuilder().setBody(storage(given)).build())).get("w1"));

        assertThat(receipt.getNotesList()).singleElement().satisfies(note -> {
            assertThat(note.getNoteCase()).isEqualTo(WriteNoteCase.WRITE_NOTE_CASE_NORMALIZED);
            assertThat(note.getTargetField()).isEqualTo("body");
            assertThat(note.getOriginalBytes()).isEqualTo(given.length());
            assertThat(note.getStoredBytes()).isEqualTo("<p>New body</p>".length());
            assertThat(note.getOriginalSha256()).isEqualTo(sha256(given.getBytes(StandardCharsets.UTF_8)));
        });

        // Wiki markup is never kept as given.
        WriteReceipt wiki = ack(write(update("w2", ref("page", "200"), UpdatePageRequest.newBuilder()
                .setBody(ContentBody.newBuilder().setWiki(WikiBody.newBuilder().setValue("h1. New"))).build()))
                .get("w2"));
        assertThat(wiki.getNotesList()).extracting(WriteNote::getNoteCase)
                .containsExactly(WriteNoteCase.WRITE_NOTE_CASE_NORMALIZED);
    }

    @Test
    void aFitPolicyTheConnectorDoesNotApplyIsAWarningOnTheReceipt() throws Exception {
        fake.stub("PUT", V2 + "pages/200/title", FakeConfluenceServer.Stub.json(page("200", "Other")));

        WriteReceipt receipt = ack(write(frame(update(header("w1"), ref("page", "200"),
                UpdatePageRequest.newBuilder().setTitle("Other").build())
                .addFitPolicies(FieldFitPolicy.newBuilder().setPolicy(FitPolicy.FIT_POLICY_STRICT))
                .addFitPolicies(FieldFitPolicy.newBuilder().setTargetField("title")
                        .setPolicy(FitPolicy.FIT_POLICY_TRUNCATE)))).get("w1"));

        assertThat(receipt.getWarningsList()).singleElement().satisfies(warning ->
                assertThat(warning.getMessage()).contains("FIT_POLICY_TRUNCATE", "title", "not applied"));
    }

    // ======================================================================
    // COMMENTS
    // ======================================================================

    @Test
    void aCommentIsCreatedUnderItsParentAsTheKindThePatchNames() throws Exception {
        fake.stub("POST", V2 + "footer-comments",
                FakeConfluenceServer.Stub.json(ConfluenceFixtures.footerCommentJson("c9", "200")));
        fake.stub(V2 + "footer-comments/c9", ConfluenceFixtures.footerCommentJson("c9", "200"));
        fake.stub("POST", V2 + "inline-comments",
                FakeConfluenceServer.Stub.json(ConfluenceFixtures.inlineCommentJson("c8", "200")));
        fake.stub(V2 + "inline-comments/c8", ConfluenceFixtures.inlineCommentJson("c8", "200"));

        Map<String, WriteResponse> answers = write(
                create("footer", ref("page", "200"), CommentCreate.newBuilder().setFooter(
                        CreateFooterCommentRequest.newBuilder().setBody(storage("<p>Nice</p>"))).build()),
                create("reply", ref("comment", "c2"), CommentCreate.newBuilder().setInline(
                        CreateInlineCommentRequest.newBuilder().setBody(storage("<p>Typo?</p>"))).build()),
                create("inline-on-attachment", ref("attachment", "a1"), CommentCreate.newBuilder().setInline(
                        CreateInlineCommentRequest.newBuilder().setBody(storage("<p>x</p>"))).build()),
                create("other-parent", ref("page", "200"), CommentCreate.newBuilder().setFooter(
                        CreateFooterCommentRequest.newBuilder().setBlogPostId("300")).build()),
                create("no-arm", ref("page", "200"), CommentCreate.getDefaultInstance()));

        assertThat(ack(answers.get("footer")).getEntity()).isEqualTo(ref("comment", "c9"));
        assertThat(fake.lastTo("POST", V2 + "footer-comments").body()).contains("\"pageId\":\"200\"")
                .doesNotContain("parentCommentId");
        assertThat(ack(answers.get("reply")).getEntity()).isEqualTo(ref("comment", "c8"));
        assertThat(fake.lastTo("POST", V2 + "inline-comments").body()).contains("\"parentCommentId\":\"c2\"")
                .doesNotContain("pageId");
        for (String id : List.of("inline-on-attachment", "other-parent", "no-arm")) {
            assertThat(reasons(answers.get(id))).as(id).containsExactly("WRITE_INVALID_PATCH");
        }
        assertThat(fake.requests().stream().filter(request -> request.method().equals("POST"))).hasSize(2);
    }

    @Test
    void aCommentIsChangedThroughTheArmOfItsOwnKind() throws Exception {
        fake.stub("PUT", V2 + "inline-comments/c2",
                FakeConfluenceServer.Stub.json(ConfluenceFixtures.inlineCommentJson("c2", "200")));
        fake.stub("PUT", V2 + "footer-comments/c1",
                FakeConfluenceServer.Stub.json(ConfluenceFixtures.footerCommentJson("c1", "200")));

        Map<String, WriteResponse> answers = write(
                update("resolve", ref("comment", "c2"), CommentUpdate.newBuilder().setInline(
                        UpdateInlineCommentRequest.newBuilder().setResolved(true)).build()),
                update("reopen", ref("comment", "c2"), CommentUpdate.newBuilder().setInline(
                        UpdateInlineCommentRequest.newBuilder().setResolved(false)).build()),
                update("body", ref("comment", "c1"), CommentUpdate.newBuilder().setFooter(
                        UpdateFooterCommentRequest.newBuilder().setBody(storage("<p>Nicer</p>"))).build()),
                update("same", ref("comment", "c1"), CommentUpdate.newBuilder().setFooter(
                        UpdateFooterCommentRequest.newBuilder().setBody(storage("<p>Nice</p>"))).build()),
                update("wrong-arm", ref("comment", "c1"), CommentUpdate.newBuilder().setInline(
                        UpdateInlineCommentRequest.newBuilder().setResolved(true)).build()));

        assertThat(answers.get("resolve").hasAck()).isTrue();
        assertThat(fake.lastTo("PUT", V2 + "inline-comments/c2").body()).contains("\"resolved\":true", "\"number\":2")
                .doesNotContain("body");
        // The comment is open already.
        assertThat(ack(answers.get("reopen")).getUnchanged()).isTrue();
        assertThat(answers.get("body").hasAck()).isTrue();
        assertThat(fake.lastTo("PUT", V2 + "footer-comments/c1").body()).contains("<p>Nicer</p>", "\"number\":2");
        assertThat(ack(answers.get("same")).getUnchanged()).isTrue();
        assertThat(reasons(answers.get("wrong-arm"))).containsExactly("WRITE_INVALID_PATCH");
        assertThat(fake.requests().stream().filter(request -> request.method().equals("PUT"))).hasSize(2);
    }

    // ======================================================================
    // ATTACHMENTS
    // ======================================================================

    @Test
    void anAttachmentIsCreatedFromTheChunksThatFollowItsHeader() throws Exception {
        byte[] bytes = bytes(300_000);
        fake.stub("POST", V1_CONTENT + "200/child/attachment", 200, "{\"results\":[{\"id\":\"a9\"}]}");
        fake.stub(V2 + "attachments/a9", ConfluenceFixtures.attachmentJson("a9", "200"));

        WriteReceipt receipt = ack(write(
                frame(header("w1").setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParent(ref("page", "200"))
                        .setPatch(Any.pack(UploadAttachmentHeader.newBuilder().setFileName("diagram.png")
                                .setComment("from the platform").build()))
                        .setContent(Content.newBuilder().setMediaType("image/png").setSizeBytes(bytes.length)
                                .setSha256(sha256(bytes)))),
                chunk("w1", bytes, 0, 100_000), chunk("w1", bytes, 100_000, 300_000),
                end("w1", sha256(bytes).toUpperCase(Locale.ROOT))).get("w1"));

        FakeConfluenceServer.RecordedRequest upload = fake.lastTo("POST", V1_CONTENT + "200/child/attachment");
        assertThat(upload.header("content-type")).startsWith("multipart/form-data");
        assertThat(upload.body()).contains("filename=\"diagram.png\"", "Content-Type: image/png",
                "from the platform");
        assertThat(receipt.getEntity()).isEqualTo(ref("attachment", "a9"));
        assertThat(receipt.getContentBytes()).isEqualTo(bytes.length);
        assertThat(receipt.getRevisionId()).isEqualTo(fetch("attachment", "a9").getRevisionId());
    }

    @Test
    void contentThatIsNotWhatItsFramesDeclareIsRefusedAndNothingIsStored() throws Exception {
        byte[] bytes = bytes(1000);
        fake.stub("POST", V1_CONTENT + "200/child/attachment", 200, "{\"results\":[{\"id\":\"a9\"}]}");
        fake.stub(V2 + "attachments/a9", ConfluenceFixtures.attachmentJson("a9", "200"));
        Any patch = Any.pack(UploadAttachmentHeader.newBuilder().setFileName("diagram.png").build());
        WriteHeader.Builder attach = header("").setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                .setParent(ref("page", "200")).setPatch(patch);

        Map<String, WriteResponse> answers = write(
                frame(attach.clone().setWriteId("digest").setContent(Content.newBuilder().setMediaType("image/png"))),
                chunk("digest", bytes, 0, 1000), end("digest", sha256(new byte[1])),
                frame(attach.clone().setWriteId("short").setContent(Content.newBuilder().setSizeBytes(2000))),
                chunk("short", bytes, 0, 1000), end("short", ""),
                frame(attach.clone().setWriteId("long").setContent(Content.newBuilder().setSizeBytes(10))),
                chunk("long", bytes, 0, 1000), end("long", ""),
                frame(attach.clone().setWriteId("unfinished").setContent(Content.newBuilder().setSizeBytes(1000))),
                chunk("unfinished", bytes, 0, 500));

        for (String id : List.of("digest", "short", "long", "unfinished")) {
            assertThat(code(answers.get(id))).as(id).isEqualTo(Status.Code.INVALID_ARGUMENT);
        }
        assertThat(answers.get("digest").getError().getMessage()).contains("SHA-256");
        assertThat(answers.get("short").getError().getMessage()).contains("1000 bytes, not the 2000");
        assertThat(answers.get("long").getError().getMessage()).contains("longer than the 10 bytes");
        assertThat(answers.get("unfinished").getError().getMessage()).contains("the stream ended before");
        assertThat(fake.requestsTo(V2 + "attachments/a9")).isEmpty();
    }

    @Test
    void anAttachmentTakesNewBytesAsANewVersionOrNewPropertiesButNotBothInOneWrite() throws Exception {
        byte[] bytes = bytes(2000);
        fake.stub("POST", V1_CONTENT + "200/child/attachment/a1/data", 200, "{\"id\":\"a1\"}");
        fake.stub("PUT", V1_CONTENT + "200/child/attachment/a1", 200, "{\"id\":\"a1\"}");
        AttachmentUpdate rename = AttachmentUpdate.newBuilder().setProperties(
                UpdateAttachmentPropertiesRequest.newBuilder().setTitle("overview.png")).build();

        Map<String, WriteResponse> answers = write(
                frame(header("bytes").setTarget(ref("attachment", "a1")).setContent(Content.getDefaultInstance())),
                chunk("bytes", bytes, 0, 2000), end("bytes", ""),
                update("rename", ref("attachment", "a1"), rename),
                update("same", ref("attachment", "a1"), AttachmentUpdate.newBuilder().setProperties(
                        UpdateAttachmentPropertiesRequest.newBuilder().setTitle("diagram.png")
                                .setMediaType("image/png")).build()),
                frame(update(header("both"), ref("attachment", "a1"), rename)
                        .setContent(Content.getDefaultInstance())),
                chunk("both", bytes, 0, 2000), end("both", ""),
                update("no-arm", ref("attachment", "a1"), AttachmentUpdate.getDefaultInstance()),
                frame(update(header("page-bytes"), ref("page", "200"), UpdatePageRequest.getDefaultInstance())
                        .setContent(Content.getDefaultInstance())),
                chunk("page-bytes", bytes, 0, 2000), end("page-bytes", ""));

        assertThat(ack(answers.get("bytes")).getContentBytes()).isEqualTo(2000);
        // The stored file name and media type go with bytes that name none.
        assertThat(fake.lastTo("POST", V1_CONTENT + "200/child/attachment/a1/data").body())
                .contains("filename=\"diagram.png\"", "Content-Type: image/png");
        assertThat(answers.get("rename").hasAck()).isTrue();
        assertThat(fake.lastTo("PUT", V1_CONTENT + "200/child/attachment/a1").body())
                .contains("\"title\":\"overview.png\"", "\"number\":2");
        assertThat(ack(answers.get("same")).getUnchanged()).isTrue();
        assertThat(reasons(answers.get("both"))).containsExactly("WRITE_INVALID_PATCH");
        assertThat(reasons(answers.get("no-arm"))).containsExactly("WRITE_INVALID_PATCH");
        assertThat(reasons(answers.get("page-bytes"))).containsExactly("WRITE_UNSUPPORTED");
    }

    // ======================================================================
    // DELETE
    // ======================================================================

    @Test
    void aPageIsMovedToTheTrashOrDeletedFromItForGood() throws Exception {
        fake.stub("DELETE", V2 + "pages/200", NO_CONTENT);

        WriteReceipt recycled = ack(write(delete("w1", ref("page", "200"), DeleteMode.DELETE_MODE_UNSPECIFIED))
                .get("w1"));
        assertThat(recycled.getEntity()).isEqualTo(ref("page", "200"));
        assertThat(recycled.getRevisionId()).isEmpty();
        assertThat(recycled.getUnchanged()).isFalse();
        assertThat(deletes(V2 + "pages/200")).containsExactly("");

        // For good: into the trash, then out of it.
        fake.clearRequests();
        assertThat(write(delete("w2", ref("page", "200"), DeleteMode.DELETE_MODE_PERMANENT)).get("w2").hasAck())
                .isTrue();
        assertThat(deletes(V2 + "pages/200")).containsExactly("", "purge=true");

        // A page in the trash already: nothing to recycle, one call to delete it for good.
        fake.stub(V2 + "pages/200", page("200", "Design Doc").replace("\"status\": \"current\"",
                "\"status\": \"trashed\""));
        fake.clearRequests();
        assertThat(ack(write(delete("w3", ref("page", "200"), DeleteMode.DELETE_MODE_RECYCLE)).get("w3"))
                .getUnchanged()).isTrue();
        assertThat(deletes(V2 + "pages/200")).isEmpty();
        assertThat(write(delete("w4", ref("page", "200"), DeleteMode.DELETE_MODE_PERMANENT)).get("w4").hasAck())
                .isTrue();
        assertThat(deletes(V2 + "pages/200")).containsExactly("purge=true");

        // A draft has no trash.
        fake.stub(V2 + "pages/200", page("200", "Design Doc").replace("\"status\": \"current\"",
                "\"status\": \"draft\""));
        fake.clearRequests();
        assertThat(reasons(write(delete("w5", ref("page", "200"), DeleteMode.DELETE_MODE_RECYCLE)).get("w5")))
                .containsExactly("WRITE_UNSUPPORTED");
        assertThat(write(delete("w6", ref("page", "200"), DeleteMode.DELETE_MODE_PERMANENT)).get("w6").hasAck())
                .isTrue();
        assertThat(deletes(V2 + "pages/200")).containsExactly("draft=true");
    }

    @Test
    void aPurgeThatFailsAfterTheMoveToTheTrashSaysWhereTheEntityIsNow() throws Exception {
        fake.intercept(request -> request.method().equals("DELETE")
                ? request.query().contains("purge") ? new FakeConfluenceServer.Stub(403, "{\"message\":\"no\"}",
                        Map.of()) : NO_CONTENT
                : null);

        WriteResponse answer = write(delete("w1", ref("page", "200"), DeleteMode.DELETE_MODE_PERMANENT)).get("w1");

        assertThat(code(answer)).isEqualTo(Status.Code.PERMISSION_DENIED);
        assertThat(answer.getError().getMessage()).contains("was moved to the trash");
    }

    @Test
    void aDeleteModeConfluenceDoesNotHaveForAKindIsRefused() throws Exception {
        fake.stub("DELETE", V2 + "footer-comments/c1", NO_CONTENT);
        fake.stub("DELETE", V2 + "inline-comments/c2", NO_CONTENT);
        fake.stub("DELETE", V2 + "whiteboards/w1", NO_CONTENT);
        fake.stub("DELETE", V2 + "embeds/e1", NO_CONTENT);

        Map<String, WriteResponse> answers = write(
                delete("comment-recycle", ref("comment", "c1"), DeleteMode.DELETE_MODE_RECYCLE),
                delete("comment", ref("comment", "c1"), DeleteMode.DELETE_MODE_PERMANENT),
                delete("inline", ref("comment", "c2"), DeleteMode.DELETE_MODE_PERMANENT),
                delete("whiteboard-permanent", ref("whiteboard", "w1"), DeleteMode.DELETE_MODE_PERMANENT),
                delete("whiteboard", ref("whiteboard", "w1"), DeleteMode.DELETE_MODE_RECYCLE),
                delete("smart-link", ref("smart_link", "e1"), DeleteMode.DELETE_MODE_UNSPECIFIED),
                frame(header("patched").setOperation(WriteOperation.WRITE_OPERATION_DELETE)
                        .setTarget(ref("page", "200")).setPatch(Any.pack(UpdatePageRequest.getDefaultInstance()))),
                delete("gone", ref("page", "999"), DeleteMode.DELETE_MODE_RECYCLE),
                delete("label", ref("label", "page:200/label/l1"), DeleteMode.DELETE_MODE_RECYCLE));

        assertThat(reasons(answers.get("comment-recycle"))).containsExactly("WRITE_UNSUPPORTED");
        assertThat(reasons(answers.get("whiteboard-permanent"))).containsExactly("WRITE_UNSUPPORTED");
        assertThat(reasons(answers.get("label"))).containsExactly("WRITE_UNSUPPORTED");
        assertThat(reasons(answers.get("gone"))).containsExactly("WRITE_TARGET_MISSING");
        assertThat(code(answers.get("patched"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        for (String id : List.of("comment", "inline", "whiteboard", "smart-link")) {
            assertThat(answers.get(id).hasAck()).as(id).isTrue();
        }
        assertThat(fake.requests().stream().filter(request -> request.method().equals("DELETE"))
                .map(FakeConfluenceServer.RecordedRequest::path))
                .containsExactlyInAnyOrder(V2 + "footer-comments/c1", V2 + "inline-comments/c2",
                        V2 + "whiteboards/w1", V2 + "embeds/e1");
    }

    // ======================================================================
    // LABELS, PROPERTIES, SPACES, GROUPS
    // ======================================================================

    @Test
    void aLabelIsAddedToAPageReadBackByItsIdAndDeletedByItsName() throws Exception {
        // Confluence answers every label of the page, the one it already had too.
        fake.stub("POST", V1_CONTENT + "200/label", FakeConfluenceServer.Stub.json(
                "{\"results\":[{\"prefix\":\"global\",\"name\":\"design\",\"id\":\"l1\"},"
                        + "{\"prefix\":\"global\",\"name\":\"reviewed\",\"id\":\"l2\"}],\"size\":2}"));
        fake.stub(V2 + "pages/200/labels", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.labelJson("l1", "design"), ConfluenceFixtures.labelJson("l2", "reviewed")));
        fake.stub("DELETE", V1_CONTENT + "200/label", NO_CONTENT);

        WriteReceipt created = ack(write(create("w1", ref("page", "200"), AddLabelsRequest.newBuilder()
                .addLabels(LabelInput.newBuilder().setName("Reviewed")).build())).get("w1"));

        assertThat(fake.lastTo("POST", V1_CONTENT + "200/label").body()).contains("\"name\":\"Reviewed\"");
        assertThat(created.getEntity()).isEqualTo(ref("label", "page:200/label/l2"));
        assertThat(created.getRevisionId()).hasSize(64)
                .isEqualTo(fetch("label", "page:200/label/l2").getRevisionId());

        WriteReceipt deleted = ack(write(delete("w2", ref("label", "page:200/label/l2"),
                DeleteMode.DELETE_MODE_PERMANENT)).get("w2"));
        assertThat(deleted.getEntity()).isEqualTo(ref("label", "page:200/label/l2"));
        assertThat(deleted.getRevisionId()).isEmpty();
        assertThat(deletes(V1_CONTENT + "200/label")).singleElement().asString().contains("name=reviewed");
    }

    @Test
    void aContentPropertyKeepsWhatThePatchLeavesUnsetAndWritesOnTheVersionItRead() throws Exception {
        String made = ConfluenceFixtures.propertyJson("p7", "reviewer", "\"sam\"");
        fake.stub("POST", V2 + "pages/200/properties", FakeConfluenceServer.Stub.json(made));
        fake.stub("PUT", V2 + "pages/200/properties/p7", FakeConfluenceServer.Stub.json(made));
        fake.stub("DELETE", V2 + "pages/200/properties/p7", NO_CONTENT);
        fake.stub(V2 + "pages/200/properties/p7", made);
        EntityRef property = ref("content_property", "page:200/property/p7");

        WriteReceipt created = ack(write(create("w1", ref("page", "200"), CreateContentPropertyRequest.newBuilder()
                .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey("reviewer")
                .setValue(PropertyValue.newBuilder().setStringValue("sam")).build())).get("w1"));
        assertThat(fake.lastTo("POST", V2 + "pages/200/properties").body())
                .contains("\"key\":\"reviewer\"", "\"value\":\"sam\"");
        assertThat(created.getEntity()).isEqualTo(property);
        assertThat(created.getRevisionId()).isEqualTo(fetch("content_property", property.getNativeId())
                .getRevisionId());

        // The value alone: the key stays, the version is the one read plus one.
        ack(write(update("w2", property, UpdateContentPropertyRequest.newBuilder()
                .setValue(PropertyValue.newBuilder().setStringValue("kim")).build())).get("w2"));
        assertThat(fake.lastTo("PUT", V2 + "pages/200/properties/p7").body())
                .contains("\"key\":\"reviewer\"", "\"value\":\"kim\"", "\"number\":3");

        // The value it has already: nothing is sent.
        fake.clearRequests();
        assertThat(ack(write(update("w3", property, UpdateContentPropertyRequest.newBuilder()
                .setValue(PropertyValue.newBuilder().setStringValue("sam")).build())).get("w3")).getUnchanged())
                .isTrue();
        assertThat(methods(V2 + "pages/200/properties/p7")).containsOnly("GET");

        // A custom key alone renames the property and keeps its value; a version message alone is sent too.
        ack(write(update("w5", property, UpdateContentPropertyRequest.newBuilder().setCustomKey("approver")
                .build())).get("w5"));
        assertThat(fake.lastTo("PUT", V2 + "pages/200/properties/p7").body())
                .contains("\"key\":\"approver\"", "\"value\":\"sam\"");
        assertThat(ack(write(update("w6", property, UpdateContentPropertyRequest.newBuilder()
                .setVersionMessage("checked").build())).get("w6")).getUnchanged()).isFalse();
        assertThat(fake.lastTo("PUT", V2 + "pages/200/properties/p7").body())
                .contains("\"key\":\"reviewer\"", "\"message\":\"checked\"");

        assertThat(ack(write(delete("w4", property, DeleteMode.DELETE_MODE_PERMANENT)).get("w4"))
                .getRevisionId()).isEmpty();
        assertThat(deletes(V2 + "pages/200/properties/p7")).hasSize(1);
    }

    @Test
    void aSpacePropertyIsWrittenOnTheSpaceItsIdNames() throws Exception {
        String made = ConfluenceFixtures.spacePropertyJson("sp7", "owner", "\"docs\"");
        fake.stub("POST", V2 + "spaces/100/properties", FakeConfluenceServer.Stub.json(made));
        fake.stub("PUT", V2 + "spaces/100/properties/sp7", FakeConfluenceServer.Stub.json(made));
        fake.stub("DELETE", V2 + "spaces/100/properties/sp7", NO_CONTENT);
        fake.stub(V2 + "spaces/100/properties/sp7", made);
        EntityRef property = ref("space_property", "space:100/property/sp7");

        WriteReceipt created = ack(write(create("w1", ref("space", "100"), CreateSpacePropertyRequest.newBuilder()
                .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey("owner")
                .setValue(PropertyValue.newBuilder().setStringValue("docs")).build())).get("w1"));
        assertThat(created.getEntity()).isEqualTo(property);
        assertThat(created.getRevisionId()).isEqualTo(fetch("space_property", property.getNativeId())
                .getRevisionId());

        ack(write(update("w2", property, UpdateSpacePropertyRequest.newBuilder()
                .setValue(PropertyValue.newBuilder().setStringValue("eng")).build())).get("w2"));
        assertThat(fake.lastTo("PUT", V2 + "spaces/100/properties/sp7").body())
                .contains("\"key\":\"owner\"", "\"value\":\"eng\"", "\"number\":2");

        assertThat(write(delete("w3", property, DeleteMode.DELETE_MODE_PERMANENT)).get("w3").hasAck()).isTrue();
        assertThat(deletes(V2 + "spaces/100/properties/sp7")).hasSize(1);
    }

    @Test
    void aGroupIsCreatedUnderNothingAndAMemberUnderItsGroup() throws Exception {
        String group = "{\"type\":\"group\",\"name\":\"writers\",\"id\":\"g9\"}";
        String members = "/wiki/rest/api/group/g9/membersByGroupId";
        String member = "{\"accountId\":\"acc-1\",\"accountType\":\"atlassian\",\"displayName\":\"A\"}";
        fake.stub("POST", "/wiki/rest/api/group", 201, group);
        fake.stub("/wiki/rest/api/group/by-id", group);
        fake.stub(members, "{\"results\":[]}");
        fake.stub("POST", "/wiki/rest/api/group/userByGroupId", 201, "");
        fake.when("POST", "/wiki/rest/api/group/userByGroupId",
                () -> fake.stub(members, "{\"results\":[" + member + "]}"));
        fake.stub("DELETE", "/wiki/rest/api/group/userByGroupId", NO_CONTENT);
        fake.stub("DELETE", "/wiki/rest/api/group/by-id", NO_CONTENT);

        WriteReceipt created = ack(write(frame(header("w1").setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                .setPatch(Any.pack(CreateGroupRequest.newBuilder().setName("writers").build())))).get("w1"));
        assertThat(created.getEntity()).isEqualTo(ref("group", "g9"));
        assertThat(created.getRevisionId()).isEqualTo(fetch("group", "g9").getRevisionId());

        WriteReceipt added = ack(write(create("w2", ref("group", "g9"),
                AddGroupMemberRequest.newBuilder().setAccountId("acc-1").build())).get("w2"));
        assertThat(fake.lastTo("POST", "/wiki/rest/api/group/userByGroupId").body()).contains("acc-1");
        assertThat(added.getEntity()).isEqualTo(ref("group_member", "group:g9/member/acc-1"));
        assertThat(added.getRevisionId()).isEqualTo(fetch("group_member", "group:g9/member/acc-1")
                .getRevisionId());

        assertThat(write(delete("w3", ref("group_member", "group:g9/member/acc-1"),
                DeleteMode.DELETE_MODE_PERMANENT)).get("w3").hasAck()).isTrue();
        assertThat(write(delete("w4", ref("group", "g9"), DeleteMode.DELETE_MODE_PERMANENT)).get("w4").hasAck())
                .isTrue();
        assertThat(methods("/wiki/rest/api/group/userByGroupId")).containsExactly("POST", "DELETE");
        assertThat(deletes("/wiki/rest/api/group/by-id")).singleElement().asString().contains("id=g9");
    }

    @Test
    void aSpaceIsChangedByItsKeyAndItsDeleteWaitsForTheTaskConfluenceStarts() throws Exception {
        fake.stub("PUT", "/wiki/rest/api/space/ENG", FakeConfluenceServer.Stub.json(
                "{\"id\":100,\"key\":\"ENG\",\"name\":\"Engineering 2\",\"type\":\"global\",\"status\":\"current\"}"));
        fake.when("PUT", "/wiki/rest/api/space/ENG", () -> fake.stub(V2 + "spaces/100",
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering 2")));
        String before = fetch("space", "100").getRevisionId();

        WriteReceipt renamed = ack(write(update("w1", ref("space", "100"),
                UpdateSpaceRequest.newBuilder().setName("Engineering 2").build())).get("w1"));
        assertThat(fake.lastTo("PUT", "/wiki/rest/api/space/ENG").body()).contains("\"name\":\"Engineering 2\"");
        assertThat(renamed.getRevisionId()).isNotEqualTo(before).isEqualTo(fetch("space", "100").getRevisionId());

        // The name it has already: nothing is sent.
        fake.clearRequests();
        assertThat(ack(write(update("w2", ref("space", "100"),
                UpdateSpaceRequest.newBuilder().setName("Engineering 2").build())).get("w2")).getUnchanged()).isTrue();
        assertThat(methods("/wiki/rest/api/space/ENG")).isEmpty();

        fake.stub("DELETE", "/wiki/rest/api/space/ENG", 202, "{\"id\":\"t4\"}");
        fake.stub("/wiki/rest/api/longtask/t4", "{\"id\":\"t4\",\"finished\":true,\"successful\":true}");
        WriteReceipt deleted = ack(write(delete("w3", ref("space", "100"), DeleteMode.DELETE_MODE_PERMANENT))
                .get("w3"));
        assertThat(deleted.getEntity()).isEqualTo(ref("space", "100"));
        assertThat(deleted.getRevisionId()).isEmpty();
        assertThat(methods("/wiki/rest/api/longtask/t4")).containsExactly("GET");

        // A task that ended with errors: the write failed, and the answer names the task.
        fake.stub("/wiki/rest/api/longtask/t4", "{\"id\":\"t4\",\"finished\":true,\"successful\":false,"
                + "\"errors\":[{\"translation\":\"no permission\"}]}");
        WriteResponse failed = write(delete("w4", ref("space", "100"), DeleteMode.DELETE_MODE_PERMANENT)).get("w4");
        assertThat(code(failed)).isEqualTo(Status.Code.ABORTED);
        assertThat(failed.getError().getMessage()).contains("t4", "no permission");
    }

    @Test
    void aSpaceIsCreatedUnderNothing() throws Exception {
        fake.stub("POST", V2 + "spaces", FakeConfluenceServer.Stub.json(
                ConfluenceFixtures.spaceJson("101", "OPS", "Operations")));
        fake.stub(V2 + "spaces/101", ConfluenceFixtures.spaceJson("101", "OPS", "Operations"));

        WriteReceipt created = ack(write(frame(header("w1").setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                .setPatch(Any.pack(CreateSpaceRequest.newBuilder().setName("Operations").setKey("OPS").build()))))
                .get("w1"));

        assertThat(fake.lastTo("POST", V2 + "spaces").body()).contains("\"name\":\"Operations\"", "\"key\":\"OPS\"");
        assertThat(created.getEntity()).isEqualTo(ref("space", "101"));
        assertThat(created.getRevisionId()).isEqualTo(fetch("space", "101").getRevisionId());
    }

    @Test
    void aLabelPropertySpaceOrGroupWriteThatDoesNotFitIsRefusedBeforeConfluenceIsChanged() throws Exception {
        AddLabelsRequest label = AddLabelsRequest.newBuilder()
                .addLabels(LabelInput.newBuilder().setName("reviewed")).build();
        Map<String, WriteResponse> patches = write(
                create("two-labels", ref("page", "200"), label.toBuilder()
                        .addLabels(LabelInput.newBuilder().setName("draft")).build()),
                create("other-content", ref("page", "200"), label.toBuilder().setContentId("201").build()),
                create("no-account", ref("group", "g9"), AddGroupMemberRequest.getDefaultInstance()),
                create("other-space", ref("space", "100"), CreateSpacePropertyRequest.newBuilder()
                        .setSpaceId("101").build()),
                create("property-type", ref("page", "200"), CreateContentPropertyRequest.newBuilder()
                        .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_BLOG_POST)).build()),
                frame(header("no-name").setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                        .setPatch(Any.pack(CreateGroupRequest.getDefaultInstance()))),
                update("other-key", ref("space", "100"),
                        UpdateSpaceRequest.newBuilder().setSpaceKey("OPS").setName("x").build()));
        for (String id : List.of("two-labels", "other-content", "no-account", "other-space", "property-type",
                "no-name", "other-key")) {
            assertThat(code(patches.get(id))).as(id).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(reasons(patches.get(id))).as(id).containsExactly("WRITE_INVALID_PATCH");
        }

        Map<String, WriteResponse> refused = write(
                create("label-on-attachment", ref("attachment", "a1"), label),
                create("group-in-space", ref("space", "100"), CreateGroupRequest.newBuilder().setName("w").build()),
                create("space-under-page", ref("page", "200"),
                        CreateSpaceRequest.newBuilder().setName("Ops").setKey("OPS").build()),
                delete("bad-id", ref("label", "page:200/l2"), DeleteMode.DELETE_MODE_PERMANENT),
                delete("owner-kind", ref("label", "attachment:a1/label/l2"), DeleteMode.DELETE_MODE_PERMANENT),
                delete("platform-kind", ref("label", "blog_post:300/label/l2"), DeleteMode.DELETE_MODE_PERMANENT),
                delete("slash", ref("content_property", "page:200/property/p7/x"),
                        DeleteMode.DELETE_MODE_PERMANENT),
                delete("group-slash", ref("group", "g9/x"), DeleteMode.DELETE_MODE_PERMANENT));
        for (String id : List.of("label-on-attachment", "group-in-space", "space-under-page", "bad-id",
                "owner-kind", "platform-kind", "slash", "group-slash")) {
            assertThat(code(refused.get(id))).as(id).isEqualTo(Status.Code.INVALID_ARGUMENT);
        }

        fake.stub("/wiki/rest/api/group/by-id", "{\"type\":\"group\",\"name\":\"writers\",\"id\":\"g9\"}");
        Map<String, WriteResponse> unsupported = write(
                delete("space-recycle", ref("space", "100"), DeleteMode.DELETE_MODE_RECYCLE),
                delete("group-default", ref("group", "g9"), DeleteMode.DELETE_MODE_UNSPECIFIED));
        for (String id : List.of("space-recycle", "group-default")) {
            assertThat(reasons(unsupported.get(id))).as(id).containsExactly("WRITE_UNSUPPORTED");
        }
        assertThat(fake.requests()).extracting(FakeConfluenceServer.RecordedRequest::method).containsOnly("GET");
    }

    // ======================================================================
    // DRY RUN, DEPENDENCIES, IDEMPOTENCY
    // ======================================================================

    @Test
    void aDryRunChecksAndReadsAndChangesNothing() throws Exception {
        byte[] bytes = bytes(500);
        Map<String, WriteResponse> answers = write(
                frame(create(header("create"), ref("space", "100"),
                        CreatePageRequest.newBuilder().setTitle("Runbook").build()).setDryRun(true)),
                frame(update(header("update"), ref("page", "200"),
                        UpdatePageRequest.newBuilder().setTitle("Other").build()).setDryRun(true)),
                frame(header("delete").setOperation(WriteOperation.WRITE_OPERATION_DELETE)
                        .setTarget(ref("page", "200")).setDryRun(true)),
                frame(create(header("missing-parent"), ref("page", "999"),
                        CreatePageRequest.newBuilder().setTitle("Runbook").setSpaceId("100").build())
                        .setDryRun(true)),
                frame(header("attach").setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                        .setParent(ref("page", "200")).setDryRun(true)
                        .setPatch(Any.pack(UploadAttachmentHeader.newBuilder().setFileName("a.bin").build()))
                        .setContent(Content.getDefaultInstance())),
                chunk("attach", bytes, 0, 500), end("attach", sha256(bytes)));

        assertThat(ack(answers.get("create")).hasEntity()).isFalse();
        assertThat(ack(answers.get("update")).getEntity()).isEqualTo(ref("page", "200"));
        assertThat(ack(answers.get("delete")).getEntity()).isEqualTo(ref("page", "200"));
        assertThat(ack(answers.get("attach")).getContentBytes()).isEqualTo(500);
        for (String id : List.of("create", "update", "delete", "attach")) {
            assertThat(ack(answers.get(id)).getRevisionId()).as(id).isEmpty();
            assertThat(ack(answers.get(id)).hasWrittenAt()).as(id).isFalse();
            assertThat(ack(answers.get(id)).getReceipt()).as(id).startsWith("dry run");
        }
        assertThat(reasons(answers.get("missing-parent"))).containsExactly("WRITE_TARGET_MISSING");
        assertThat(fake.requests()).extracting(FakeConfluenceServer.RecordedRequest::method).containsOnly("GET");
        assertThat(fake.requestsTo(V2 + "spaces/100")).hasSize(1);
    }

    @Test
    void aWriteWaitsForTheWritesItDependsOnAndCreatesUnderWhatAnEarlierOneCreated() throws Exception {
        fake.stub("POST", V2 + "folders", FakeConfluenceServer.Stub.json("{\"id\":\"f9\",\"type\":\"folder\","
                + "\"title\":\"Drafts\",\"spaceId\":\"100\",\"status\":\"current\"}"));
        fake.stub(V2 + "folders/f9", "{\"id\":\"f9\",\"type\":\"folder\",\"title\":\"Drafts\","
                + "\"spaceId\":\"100\",\"status\":\"current\"}");
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(page("900", "Runbook")));
        fake.stub(V2 + "pages/900", page("900", "Runbook"));
        fake.stub("PUT", V2 + "pages/900/title", FakeConfluenceServer.Stub.json(page("900", "Runbook v2")));

        Map<String, WriteResponse> answers = write(
                create("folder", ref("space", "100"), CreateFolderRequest.newBuilder().setTitle("Drafts").build()),
                frame(header("page").setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParentWriteId("folder")
                        .setPatch(Any.pack(CreatePageRequest.newBuilder().setTitle("Runbook").build()))),
                frame(update(header("retitle"), ref("page", "900"),
                        UpdatePageRequest.newBuilder().setTitle("Runbook v2").build()).addDependsOn("page")));

        assertThat(ack(answers.get("folder")).getEntity()).isEqualTo(ref("folder", "f9"));
        assertThat(ack(answers.get("page")).getEntity()).isEqualTo(ref("page", "900"));
        assertThat(answers.get("retitle").hasAck()).isTrue();
        assertThat(fake.lastTo("POST", V2 + "pages").body()).contains("\"parentId\":\"f9\"", "\"spaceId\":\"100\"");
        List<String> changes = fake.requests().stream().filter(request -> !request.method().equals("GET"))
                .map(request -> request.method() + " " + request.path()).toList();
        assertThat(changes).containsExactly("POST " + V2 + "folders", "POST " + V2 + "pages",
                "PUT " + V2 + "pages/900/title");
    }

    @Test
    void aWriteWhoseDependencyFailedIsNotAttempted() throws Exception {
        fake.stub("POST", V2 + "folders", 403, "{\"message\":\"no\"}");

        Map<String, WriteResponse> answers = write(
                create("folder", ref("space", "100"), CreateFolderRequest.newBuilder().setTitle("Drafts").build()),
                frame(header("page").setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParentWriteId("folder")
                        .setPatch(Any.pack(CreatePageRequest.newBuilder().setTitle("Runbook").build()))),
                frame(update(header("retitle"), ref("page", "200"),
                        UpdatePageRequest.newBuilder().setTitle("Other").build()).addDependsOn("page")),
                frame(update(header("unknown"), ref("page", "200"),
                        UpdatePageRequest.newBuilder().setTitle("Other").build()).addDependsOn("never-sent")),
                frame(header("under-an-update").setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                        .setParentWriteId("retitle")
                        .setPatch(Any.pack(CreatePageRequest.newBuilder().setTitle("Runbook").build()))));

        assertThat(code(answers.get("folder"))).isEqualTo(Status.Code.PERMISSION_DENIED);
        for (String id : List.of("page", "retitle", "under-an-update")) {
            assertThat(code(answers.get(id))).as(id).isEqualTo(Status.Code.FAILED_PRECONDITION);
            assertThat(reasons(answers.get(id))).as(id).containsExactly("WRITE_DEPENDENCY_FAILED");
        }
        assertThat(code(answers.get("unknown"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(fake.requests().stream().filter(request -> !request.method().equals("GET"))
                .map(FakeConfluenceServer.RecordedRequest::path)).containsExactly(V2 + "folders");
    }

    @Test
    void aWriteRepeatedUnderItsIdempotencyKeyIsAnsweredWithTheFirstReceipt() throws Exception {
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(page("900", "Runbook")));
        fake.stub(V2 + "pages/900", page("900", "Runbook"));
        CreatePageRequest patch = CreatePageRequest.newBuilder().setTitle("Runbook").build();

        WriteReceipt first = ack(write(frame(create(header("w1"), ref("space", "100"), patch)
                .setIdempotencyKey("key-1"))).get("w1"));
        WriteReceipt second = ack(write(frame(create(header("again"), ref("space", "100"), patch)
                .setIdempotencyKey("key-1").setRunId("another run"))).get("again"));

        assertThat(first.getIdempotencyKey()).isEqualTo("key-1");
        assertThat(first.getReplayed()).isFalse();
        assertThat(second).isEqualTo(first.toBuilder().setReplayed(true).build());
        assertThat(fake.requests().stream().filter(request -> request.method().equals("POST"))).hasSize(1);

        // The key belongs to the write it first ran with.
        WriteResponse other = write(frame(create(header("w3"), ref("space", "100"),
                patch.toBuilder().setTitle("Other").build()).setIdempotencyKey("key-1"))).get("w3");
        assertThat(code(other)).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(other.getError().getMessage()).contains("key-1");

        // A failed write keeps no record, and a dry run neither reads nor leaves one.
        fake.stub("POST", V2 + "pages", 403, "{\"message\":\"no\"}");
        assertThat(write(frame(create(header("w4"), ref("space", "100"), patch).setIdempotencyKey("key-2")))
                .get("w4").hasError()).isTrue();
        assertThat(ack(write(frame(create(header("w5"), ref("space", "100"), patch).setIdempotencyKey("key-2")
                .setDryRun(true))).get("w5")).getReplayed()).isFalse();
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(page("900", "Runbook")));
        assertThat(ack(write(frame(create(header("w6"), ref("space", "100"), patch).setIdempotencyKey("key-2")))
                .get("w6")).getReplayed()).isFalse();
    }

    @Test
    void anEntityConfluenceDoesNotServeYetIsReadBackAgain() throws Exception {
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(page("900", "Runbook")));
        fake.stub(V2 + "pages/900", page("900", "Runbook"));
        fake.stubOnce(V2 + "pages/900", new FakeConfluenceServer.Stub(404, "{\"message\":\"not yet\"}", Map.of()));

        WriteReceipt receipt = ack(write(create("w1", ref("space", "100"),
                CreatePageRequest.newBuilder().setTitle("Runbook").build())).get("w1"));

        assertThat(receipt.getRevisionId()).hasSize(64);
        assertThat(receipt.getWarningsList()).isEmpty();
        assertThat(fake.requestsTo(V2 + "pages/900")).hasSize(2);
    }

    @Test
    void aStreamHoldsAsManyOpenUploadsAsItRunsWritesAtATime() throws Exception {
        Any patch = Any.pack(UploadAttachmentHeader.newBuilder().setFileName("a.bin").build());
        List<WriteRequest> frames = new ArrayList<>();
        for (int upload = 0; upload < WriteHandlers.MUTATE_CONCURRENCY; upload++) {
            frames.add(frame(header("upload-" + upload).setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                    .setParent(ref("page", "200")).setPatch(patch).setDryRun(true)
                    .setContent(Content.getDefaultInstance())));
        }
        frames.add(update("one-more", ref("page", "200"), UpdatePageRequest.newBuilder().setTitle("Design Doc")
                .build()));
        for (int upload = 0; upload < WriteHandlers.MUTATE_CONCURRENCY; upload++) {
            frames.add(end("upload-" + upload, ""));
        }
        frames.add(update("after", ref("page", "200"), UpdatePageRequest.newBuilder().setTitle("Design Doc")
                .build()));

        Map<String, WriteResponse> answers = write(frames.toArray(WriteRequest[]::new));

        assertThat(code(answers.get("one-more"))).isEqualTo(Status.Code.RESOURCE_EXHAUSTED);
        assertThat(answers.get("upload-0").hasAck()).isTrue();
        assertThat(ack(answers.get("after")).getUnchanged()).isTrue();
        assertThat(answers).hasSize(WriteHandlers.MUTATE_CONCURRENCY + 2);
    }

    // ======================================================================
    // FRAMING
    // ======================================================================

    @Test
    void aFrameThatBreaksTheFramingEndsTheCall() {
        UpdatePageRequest patch = UpdatePageRequest.newBuilder().setTitle("Design Doc").build();
        List<WriteRequest[]> broken = List.of(
                new WriteRequest[] {WriteRequest.getDefaultInstance()},
                new WriteRequest[] {frame(update(header(""), ref("page", "200"), patch))},
                new WriteRequest[] {update("w1", ref("page", "200"), patch), update("w1", ref("page", "200"), patch)},
                new WriteRequest[] {chunk("never", new byte[1], 0, 1)},
                new WriteRequest[] {update("w1", ref("page", "200"), patch), end("w1", "")});

        for (WriteRequest[] frames : broken) {
            assertThat(failure(frames).getStatus().getCode()).as(List.of(frames).toString())
                    .isEqualTo(Status.Code.INVALID_ARGUMENT);
        }
    }

    @Test
    void aWriteOnAConnectionTheConnectorCannotReadIsAnsweredOnItsOwn() throws Exception {
        Map<String, WriteResponse> answers = write(
                frame(update(header("no-settings"), ref("page", "200"),
                        UpdatePageRequest.newBuilder().setTitle("Design Doc").build()).clearConnection()),
                update("fine", ref("page", "200"), UpdatePageRequest.newBuilder().setTitle("Design Doc").build()));

        assertThat(code(answers.get("no-settings"))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(reasons(answers.get("no-settings"))).isEmpty();
        assertThat(ack(answers.get("fine")).getUnchanged()).isTrue();
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    /** Sends the frames of one Write call and answers the one final response of each write, by write id. */
    private Map<String, WriteResponse> write(WriteRequest... frames) throws Exception {
        try {
            return call(frames).get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            throw new AssertionError("the call failed", e.getCause());
        }
    }

    /** The failure a Write call ends with. */
    private StatusRuntimeException failure(WriteRequest... frames) {
        try {
            call(frames).get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            return (StatusRuntimeException) e.getCause();
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        throw new AssertionError("the call did not fail");
    }

    private CompletableFuture<Map<String, WriteResponse>> call(WriteRequest... frames) {
        return WriteCalls.send(platform.connectorAsync(), frames);
    }

    private static WriteReceipt ack(WriteResponse response) {
        assertThat(response).as("the write was answered").isNotNull();
        assertThat(response.hasAck()).as(response.toString()).isTrue();
        return response.getAck();
    }

    private static Status.Code code(WriteResponse response) {
        assertThat(response).as("the write was answered").isNotNull();
        assertThat(response.hasError()).as(response.toString()).isTrue();
        return Status.fromCodeValue(response.getError().getCode()).getCode();
    }

    private static List<String> reasons(WriteResponse response) throws Exception {
        assertThat(response).as("the write was answered").isNotNull();
        assertThat(response.hasError()).as(response.toString()).isTrue();
        List<String> reasons = new ArrayList<>();
        for (Any detail : response.getError().getDetailsList()) {
            if (detail.is(ErrorInfo.class)) {
                ErrorInfo info = detail.unpack(ErrorInfo.class);
                assertThat(info.getDomain()).isEqualTo("integration.pipestream.ai");
                reasons.add(info.getReason());
            }
        }
        return reasons;
    }

    private WriteHeader.Builder header(String writeId) {
        return WriteHeader.newBuilder().setWriteId(writeId).setConnection(platform.context(connectionId));
    }

    private static WriteHeader.Builder create(WriteHeader.Builder header, EntityRef parent, Message patch) {
        return header.setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParent(parent).setPatch(Any.pack(patch));
    }

    private WriteRequest create(String writeId, EntityRef parent, Message patch) {
        return frame(create(header(writeId), parent, patch));
    }

    private static WriteHeader.Builder update(WriteHeader.Builder header, EntityRef target, Message patch) {
        return header.setTarget(target).setPatch(Any.pack(patch));
    }

    private WriteRequest update(String writeId, EntityRef target, Message patch) {
        return frame(update(header(writeId), target, patch));
    }

    private WriteRequest delete(String writeId, EntityRef target, DeleteMode mode) {
        return frame(header(writeId).setOperation(WriteOperation.WRITE_OPERATION_DELETE).setTarget(target)
                .setDeleteMode(mode));
    }

    private static WriteRequest frame(WriteHeader.Builder header) {
        return WriteRequest.newBuilder().setHeader(header).build();
    }

    private static WriteRequest chunk(String writeId, byte[] bytes, int from, int to) {
        return WriteRequest.newBuilder().setChunk(WriteContentChunk.newBuilder().setWriteId(writeId)
                .setData(ByteString.copyFrom(bytes, from, to - from))).build();
    }

    private static WriteRequest end(String writeId, String sha256) {
        return WriteRequest.newBuilder().setEnd(WriteContentEnd.newBuilder().setWriteId(writeId).setSha256(sha256))
                .build();
    }

    /** The entity as Fetch reads it now. */
    private Entity fetch(String kind, String nativeId) {
        return platform.connector().fetch(FetchRequest.newBuilder().setConnection(platform.context(connectionId))
                .setRef(ref(kind, nativeId)).build()).next().getFrame().getEntity();
    }

    /** The methods of the requests a path got, in order. */
    private List<String> methods(String path) {
        return fake.requestsTo(path).stream().map(FakeConfluenceServer.RecordedRequest::method).toList();
    }

    /** The queries of the DELETE requests a path got, in order. */
    private List<String> deletes(String path) {
        return fake.requestsTo(path).stream().filter(request -> request.method().equals("DELETE"))
                .map(FakeConfluenceServer.RecordedRequest::query).toList();
    }

    private static String page(String id, String title) {
        return ConfluenceFixtures.pageJson(id, "100", title, EngSite.T2.toString());
    }

    private static ContentBody storage(String value) {
        return ContentBody.newBuilder().setStorage(StorageBody.newBuilder().setValue(value)).build();
    }

    private static byte[] bytes(int length) {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) ('a' + i % 23);
        }
        return bytes;
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId("confluence").setConnectionId(connectionId)
                .setKind(kind).setNativeId(nativeId).build();
    }

    private ConnectorSettings.Builder settings() {
        return ConnectorSettings.newBuilder().setBaseUrl(fake.baseUrl()).setEmail("bot@pipestream.ai");
    }
}
