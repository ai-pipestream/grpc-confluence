package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.FetchOptions;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.integration.v1.DiscoverRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.FetchCompleted;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.RecordAssetResponse;
import com.google.protobuf.Any;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import ai.pipestream.integration.v1.AclCompleteness;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Fetch of the connector platform's {@code ConnectorService} against the
 * fake site, called with the context the platform's catalog resolves: the
 * envelope of one entity is the one a pass sends for it, so the platform's
 * ledger takes it as a replay, and an attachment's bytes follow it in
 * chunks with their size and digest.
 */
class ConfluenceFetchTest {

    private static final String V2 = "/wiki/api/v2/";
    private static final String DOWNLOAD = "/wiki/download/attachments/a1/diagram.png";
    private static final Instant NOW = Instant.parse("2024-03-10T12:00:00Z");
    /** What a pass of the fake site sends and a fetch reads by id, as kind and native id. */
    private static final List<String> FETCHED = List.of("space 100", "page 200", "page 201", "blog_post 300",
            "comment c1", "comment c2", "attachment a1", "folder f1", "whiteboard w1", "database d1",
            "smart_link e1");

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
        // What the lists of the site hold, by id.
        fake.stub(V2 + "spaces/100", ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"));
        fake.stub(V2 + "pages/200", ConfluenceFixtures.pageJson("200", "100", "Design Doc", EngSite.T2.toString()));
        fake.stub(V2 + "pages/201", EngSite.childPage());
        fake.stub(V2 + "blogposts/300",
                ConfluenceFixtures.blogPostJson("300", "100", "Release notes", EngSite.T1.toString()));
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
    // THE ENVELOPE
    // ======================================================================

    @Test
    void aFetchedEntityIsTheEnvelopeAPassSendsAndTheLedgerTakesItAsAReplay() {
        Map<String, Entity> sent = pass(true);
        assertThat(sent).containsKeys(FETCHED.toArray(String[]::new));

        for (String label : FETCHED) {
            Fetched fetched = fetch(request(label).setIncludeSecurity(true));

            assertThat(fetched.order()).as(label)
                    .containsExactly(FetchFrame.FrameCase.ENTITY, FetchFrame.FrameCase.COMPLETED);
            assertThat(fetched.completed()).as(label).isEqualTo(FetchCompleted.getDefaultInstance());
            assertThat(fetched.entity().getObservedAt().getSeconds()).as(label).isPositive();
            assertThat(fetched.entity().toBuilder().clearObservedAt().build()).as(label)
                    .isEqualTo(sent.get(label).toBuilder().clearObservedAt().build());
            assertThat(PassRecorder.fingerprint(fetched.entity())).as(label)
                    .isEqualTo(PassRecorder.fingerprint(sent.get(label)));
            RecordAssetResponse recorded = recorder.recordOne(fetched.entity());
            assertThat(recorded.getWritten()).as(label + " is a replay").isFalse();
            assertThat(recorded.getAccessWritten()).as(label + " has the access the pass sent").isFalse();
        }
    }

    @Test
    void aReplyAPassListsWithoutItsPageIsTheEnvelopeFetchReadsById() {
        // The reply listings name no page; a read by id does.
        fake.stub(V2 + "footer-comments/c1/children", ConfluenceFixtures.listJson(null, "",
                reply(ConfluenceFixtures.footerCommentJson("c3", "200"), "c1")));
        fake.stub(V2 + "footer-comments/c3/children", ConfluenceFixtures.listJson(null, "",
                reply(ConfluenceFixtures.footerCommentJson("c4", "200"), "c3")));
        fake.stub(V2 + "inline-comments/c2/children", ConfluenceFixtures.listJson(null, "",
                reply(ConfluenceFixtures.inlineCommentJson("i9", "200"), "c2")));
        fake.stub(V2 + "footer-comments/c3", withParent(ConfluenceFixtures.footerCommentJson("c3", "200"), "c1"));
        fake.stub(V2 + "footer-comments/c4", withParent(ConfluenceFixtures.footerCommentJson("c4", "200"), "c3"));
        fake.stub(V2 + "inline-comments/i9", withParent(ConfluenceFixtures.inlineCommentJson("i9", "200"), "c2"));

        Map<String, Entity> sent = pass(false);

        for (String label : List.of("comment c3", "comment c4", "comment i9")) {
            assertThat(sent).containsKey(label);
            Fetched fetched = fetch(request(label));

            assertThat(fetched.entity().toBuilder().clearObservedAt().build()).as(label)
                    .isEqualTo(sent.get(label).toBuilder().clearObservedAt().build());
            assertThat(recorder.recordOne(fetched.entity()).getWritten()).as(label + " is a replay").isFalse();
        }
    }

    /** A comment as a reply listing serves it: under {@code parent}, with no page. */
    private static String reply(String comment, String parent) {
        return withParent(comment, parent).replace("\"pageId\": \"200\",", "");
    }

    /** A comment as a read by id serves a reply: under {@code parent}. */
    private static String withParent(String comment, String parent) {
        return comment.replace("\"status\": \"current\",",
                "\"status\": \"current\", \"parentCommentId\": \"" + parent + "\",");
    }

    @Test
    void aLabelAndAPropertyAreReadThroughTheItemOrSpaceTheirNativeIdNames() {
        Map<String, Entity> sent = pass(true);

        for (String label : List.of("label page:200/label/l1", "content_property page:200/property/p1",
                "space_property space:100/property/sp1")) {
            assertThat(sent).containsKey(label);
            Fetched fetched = fetch(request(label).setIncludeSecurity(true));

            assertThat(fetched.order()).as(label)
                    .containsExactly(FetchFrame.FrameCase.ENTITY, FetchFrame.FrameCase.COMPLETED);
            assertThat(fetched.entity().toBuilder().clearObservedAt().build()).as(label)
                    .isEqualTo(sent.get(label).toBuilder().clearObservedAt().build());
            assertThat(recorder.recordOne(fetched.entity()).getWritten()).as(label + " is a replay").isFalse();
        }
        // A label the page does not carry.
        assertThat(failure(request("label page:200/label/l9")).getStatus().getCode())
                .isEqualTo(Status.Code.NOT_FOUND);
    }

    @Test
    void anAccessControlEntityIsReadThroughTheItemOrSpaceItsNativeIdStartsWith() {
        Map<String, Entity> sent = pass(true);

        for (String label : List.of("content_permission page:200/permission/read/user/abc",
                "restriction_state page:200/restriction-state", "access_chain page:200/access",
                "restriction_state folder:f1/restriction-state", "access_chain whiteboard:w1/access",
                "space_permission_assignment space:100/permission/sp-1", "space_access space:100/access")) {
            assertThat(sent).containsKey(label);
            Fetched fetched = fetch(request(label).setIncludeSecurity(true));

            assertThat(fetched.entity().toBuilder().clearObservedAt().build()).as(label)
                    .isEqualTo(sent.get(label).toBuilder().clearObservedAt().build());
            assertThat(recorder.recordOne(fetched.entity()).getWritten()).as(label + " is a replay").isFalse();
            // The access control is read whether or not the fetch asks for security.
            assertThat(fetch(request(label)).entity().getRevisionId()).as(label)
                    .isEqualTo(fetched.entity().getRevisionId());
        }
        // A permission the page does not carry.
        assertThat(failure(request("content_permission page:200/permission/update/user/abc")).getStatus().getCode())
                .isEqualTo(Status.Code.NOT_FOUND);
    }

    @Test
    void aUserAGroupAndAMemberOfAGroupAreReadById() {
        fake.stub("/wiki/rest/api/group/by-id", "{\"type\":\"group\",\"name\":\"staff\",\"id\":\"g1\"}");
        Map<String, Entity> sent = pass(true);

        for (String label : List.of("group g1", "group_member group:g1/member/m1", "user abc", "user m1")) {
            assertThat(sent).containsKey(label);
            Fetched fetched = fetch(request(label).setIncludeSecurity(true));

            assertThat(fetched.entity().toBuilder().clearObservedAt().build()).as(label)
                    .isEqualTo(sent.get(label).toBuilder().clearObservedAt().build());
            assertThat(recorder.recordOne(fetched.entity()).getWritten()).as(label + " is a replay").isFalse();
            assertThat(fetch(request(label)).entity().getRevisionId()).as(label)
                    .isEqualTo(fetched.entity().getRevisionId());
        }
        // A user the group does not hold, and an id that names no group.
        assertThat(failure(request("group_member group:g1/member/abc")).getStatus().getCode())
                .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(failure(request("group_member g1/abc")).getStatus().getCode())
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void aFetchWithoutSecurityReadsNoSecurityRouteAndSendsTheSamePayloadWithoutAccess() {
        for (String label : List.of("space 100", "page 200", "blog_post 300", "whiteboard w1")) {
            Entity secured = fetch(request(label).setIncludeSecurity(true)).entity();
            int before = fake.requests().size();

            Entity plain = fetch(request(label)).entity();

            assertThat(fake.requests().subList(before, fake.requests().size())).as(label)
                    .extracting(FakeConfluenceServer.RecordedRequest::path)
                    .containsExactly(V2 + path(label));
            assertThat(secured.hasAccess()).as(label).isTrue();
            assertThat(plain.hasAccess()).as(label).isFalse();
            assertThat(plain.toBuilder().clearObservedAt().build()).as(label)
                    .isEqualTo(secured.toBuilder().clearObservedAt().clearAccess().build());
        }
    }

    @Test
    void aRefusedSecurityRouteMarksTheFetchedEntitysAccessUnavailable() {
        fake.stub(V2 + "pages/201/permissions", new FakeConfluenceServer.Stub(403,
                "{\"message\":\"not allowed\"}", Map.of()));

        Entity refused = fetch(request("page 201").setIncludeSecurity(true)).entity();
        Entity read = fetch(request("page 200").setIncludeSecurity(true)).entity();

        assertThat(refused.getAccess().getCompleteness())
                .isEqualTo(AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE);
        assertThat(refused.getAccess().getControlsList()).extracting(EntityRef::getNativeId)
                .containsExactly("page:201/access", "space:100/access");
        assertThat(read.getAccess().getCompleteness())
                .isEqualTo(AclCompleteness.ACL_COMPLETENESS_COMPLETE);
    }

    @Test
    void aCommentIsReadAsAFooterCommentAndThenAsAnInlineOne() throws Exception {
        Entity footer = fetch(request("comment c1")).entity();
        assertThat(fake.requests()).extracting(FakeConfluenceServer.RecordedRequest::path)
                .containsExactly(V2 + "footer-comments/c1", V2 + "pages/200");
        assertThat(footer.getPayload().unpack(Comment.class).getKind()).isEqualTo(CommentKind.COMMENT_KIND_FOOTER);
        assertThat(footer.getScope()).isEqualTo(ref("space", "100"));
        assertThat(footer.getParentsList()).containsExactly(ref("page", "200"));

        int before = fake.requests().size();
        Entity inline = fetch(request("comment c2")).entity();
        assertThat(fake.requests().subList(before, fake.requests().size()))
                .extracting(FakeConfluenceServer.RecordedRequest::path)
                .containsExactly(V2 + "footer-comments/c2", V2 + "inline-comments/c2", V2 + "pages/200");
        assertThat(inline.getPayload().unpack(Comment.class).getKind()).isEqualTo(CommentKind.COMMENT_KIND_INLINE);
    }

    @Test
    void anotherBodyFormatThanTheConnectionsMarksABodyPartial() throws Exception {
        Entity adf = fetch(request("page 200").setOptions(Any.pack(FetchOptions.newBuilder()
                .setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT).build()))).entity();
        assertThat(fake.lastTo(V2 + "pages/200").params()).containsEntry("body-format", "atlas_doc_format");
        assertThat(adf.getPartial()).isTrue();

        Entity storage = fetch(request("page 200").setOptions(Any.pack(FetchOptions.newBuilder()
                .setBodyFormat(BodyFormat.BODY_FORMAT_STORAGE_XHTML).build()))).entity();
        assertThat(fake.lastTo(V2 + "pages/200").params()).containsEntry("body-format", "storage");
        assertThat(storage.getPartial()).isFalse();
        assertThat(storage.getPayload().unpack(Page.class).getBody().getStorage().getValue())
                .isEqualTo("<p>Hello Design Doc</p>");

        // An attachment has no body a format changes.
        assertThat(fetch(request("attachment a1").setOptions(Any.pack(FetchOptions.newBuilder()
                .setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT).build()))).entity().getPartial()).isFalse();

        // A connection that reads ADF takes ADF as its canonical body.
        String adfConnection = platform.connect(
                settings().setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT).build(), "token-123")
                .getConnectionId();
        Entity canonical = fetch(FetchRequest.newBuilder().setConnection(platform.context(adfConnection))
                .setRef(ref("page", "200").toBuilder().setConnectionId(adfConnection))).entity();
        assertThat(fake.lastTo(V2 + "pages/200").params()).containsEntry("body-format", "atlas_doc_format");
        assertThat(canonical.getPartial()).isFalse();
    }

    @Test
    void aFetchAfterAChangeWritesANewRevisionOfTheRow() {
        pass(false);
        fake.stub(V2 + "pages/200",
                ConfluenceFixtures.pageJson("200", "100", "Design Doc v2", "2024-03-09T00:00:00Z"));

        RecordAssetResponse recorded = recorder.recordOne(fetch(request("page 200")).entity());

        assertThat(recorded.getWritten()).isTrue();
        assertThat(platform.ledger().getAsset(GetAssetRequest.newBuilder().setRef(ref("page", "200")).build())
                .getAsset().getTitle()).isEqualTo("Design Doc v2");
    }

    @Test
    void theSpaceDiscoverSendsIsTheSpaceAPassSends() {
        Entity sent = pass(false).get("space 100");

        List<Entity> discovered = new ArrayList<>();
        platform.connector().discover(DiscoverRequest.newBuilder()
                .setConnection(platform.context(connectionId)).build())
                .forEachRemaining(response -> discovered.add(response.getEntity()));

        assertThat(discovered).hasSize(1);
        assertThat(discovered.getFirst().toBuilder().clearObservedAt().build())
                .isEqualTo(sent.toBuilder().clearObservedAt().build());
        assertThat(recorder.recordOne(discovered.getFirst()).getWritten()).isFalse();
    }

    // ======================================================================
    // CONTENT
    // ======================================================================

    @Test
    void anAttachmentsBytesFollowItsEnvelopeInChunksWithTheirSizeAndDigest() throws Exception {
        byte[] bytes = new byte[2 * ConfluenceGrpcService.DEFAULT_DOWNLOAD_CHUNK_BYTES + 17];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (i * 31 + i / 251);
        }
        fake.stub(DOWNLOAD, FakeConfluenceServer.Binary.of(bytes));

        Fetched fetched = fetch(request("attachment a1").setIncludeContent(true));

        assertThat(fetched.order()).containsExactly(FetchFrame.FrameCase.ENTITY,
                FetchFrame.FrameCase.CONTENT_CHUNK, FetchFrame.FrameCase.CONTENT_CHUNK,
                FetchFrame.FrameCase.CONTENT_CHUNK, FetchFrame.FrameCase.COMPLETED);
        assertThat(fetched.entity().getContent().getMediaType()).isEqualTo("image/png");
        assertThat(fetched.entity().getContent().getReference()).endsWith("/download/attachments/a1/diagram.png");
        assertThat(fetched.entity().getContent().hasInline()).isFalse();
        assertThat(fetched.content()).isEqualTo(bytes);
        assertThat(fetched.completed().getContentBytes()).isEqualTo(bytes.length);
        assertThat(fetched.completed().getSha256())
                .isEqualTo(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)));
    }

    @Test
    void aConnectionWithAnApiBaseUrlReadsTheBytesThereAndKeepsTheReferenceOnTheSite() {
        String gateway = "/ex/confluence/11111111-2222-3333-4444-555555555555";
        String site = "https://example.invalid/wiki";
        fake.stub(gateway + V2 + "attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200"));
        fake.stub(gateway + V2 + "pages/200",
                ConfluenceFixtures.pageJson("200", "100", "Design Doc", EngSite.T2.toString()));
        fake.stub(gateway + DOWNLOAD, FakeConfluenceServer.Binary.of("png-bytes".getBytes(StandardCharsets.UTF_8)));
        String scoped = platform.connect(settings().setBaseUrl(site)
                .setApiBaseUrl(fake.baseUrl().replace("/wiki", gateway + "/wiki")).build(), "token-123")
                .getConnectionId();
        fake.clearRequests();

        Fetched fetched = fetch(FetchRequest.newBuilder().setConnection(platform.context(scoped))
                .setRef(ref("attachment", "a1").toBuilder().setConnectionId(scoped)).setIncludeContent(true));

        assertThat(fetched.entity().getContent().getReference())
                .isEqualTo(site + "/download/attachments/a1/diagram.png");
        assertThat(new String(fetched.content(), StandardCharsets.UTF_8)).isEqualTo("png-bytes");
        assertThat(fake.requests()).isNotEmpty().allSatisfy(request ->
                assertThat(request.path()).startsWith(gateway + "/wiki/"));
        assertThat(fake.requestsTo(gateway + DOWNLOAD)).hasSize(1);
    }

    @Test
    void contentIsStreamedOnlyWhenAskedForAndOnlyForAnEntityThatHasBytes() {
        Fetched envelopeOnly = fetch(request("attachment a1"));
        assertThat(envelopeOnly.order())
                .containsExactly(FetchFrame.FrameCase.ENTITY, FetchFrame.FrameCase.COMPLETED);
        assertThat(envelopeOnly.completed()).isEqualTo(FetchCompleted.getDefaultInstance());

        Fetched page = fetch(request("page 200").setIncludeContent(true));
        assertThat(page.order()).containsExactly(FetchFrame.FrameCase.ENTITY, FetchFrame.FrameCase.COMPLETED);
        assertThat(page.completed()).isEqualTo(FetchCompleted.getDefaultInstance());

        assertThat(fake.requests()).extracting(FakeConfluenceServer.RecordedRequest::path).doesNotContain(DOWNLOAD);
    }

    @Test
    void contentAboveTheCallersCeilingIsRefusedWithTheContractsReason() throws Exception {
        // The attachment declares 12345 bytes.
        StatusRuntimeException declared = failure(request("attachment a1").setIncludeContent(true).setMaxBytes(100));
        assertThat(declared.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(ConnectorErrorsTest.reasons(declared)).containsExactly("CONTENT_TOO_LARGE");
        assertThat(fake.requests()).extracting(FakeConfluenceServer.RecordedRequest::path).doesNotContain(DOWNLOAD);

        // The download is larger than what the attachment declares.
        fake.stub(V2 + "attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200")
                .replace("\"fileSize\": 12345", "\"fileSize\": 10"));
        fake.stub(DOWNLOAD, FakeConfluenceServer.Binary.of(new byte[5000]));
        StatusRuntimeException downloaded = failure(
                request("attachment a1").setIncludeContent(true).setMaxBytes(100));
        assertThat(downloaded.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(ConnectorErrorsTest.reasons(downloaded)).containsExactly("CONTENT_TOO_LARGE");

        // No declared length at all: the bytes read are counted.
        FakeConfluenceServer.Binary chunked = FakeConfluenceServer.Binary.held(new byte[5000], -1);
        chunked.allow(5000);
        fake.stub(DOWNLOAD, chunked);
        StatusRuntimeException counted = failure(request("attachment a1").setIncludeContent(true).setMaxBytes(100));
        assertThat(counted.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(ConnectorErrorsTest.reasons(counted)).containsExactly("CONTENT_TOO_LARGE");

        // The ceiling is on the bytes alone: an envelope without content is not refused.
        assertThat(fetch(request("attachment a1").setMaxBytes(1)).entity().getRef()).isEqualTo(ref("attachment", "a1"));
        // A ceiling the content fits under lets it through.
        fake.stub(DOWNLOAD, FakeConfluenceServer.Binary.of(new byte[10]));
        assertThat(fetch(request("attachment a1").setIncludeContent(true).setMaxBytes(10)).completed()
                .getContentBytes()).isEqualTo(10);
    }

    // ======================================================================
    // REFUSALS
    // ======================================================================

    @Test
    void aRequestTheConnectorCannotRunIsRefusedBeforeAnyRequest() {
        EntityRef page = ref("page", "200");
        for (FetchRequest.Builder invalid : List.of(
                request().setRef(page.toBuilder().setConnectorId("sharepoint")),
                request().setRef(page.toBuilder().setConnectionId("another-connection")),
                request().setRef(page.toBuilder().clearNativeId()),
                request(),
                request().setRef(ref("database_entry", "database:d1/entry/row1")),
                request().setRef(ref("access_chain", "200")),
                request().setRef(ref("space_access", "page:200/access")),
                request().setRef(ref("restriction_state", "space:100/restriction-state")),
                request().setRef(ref("content_permission", "attachment:a1/permission/read/user/abc")),
                request().setRef(ref("label", "l1")),
                request().setRef(ref("label", "attachment:a1/label/l1")),
                request().setRef(ref("content_property", "p1")),
                request().setRef(ref("space_property", "page:200/property/p1")),
                request().setRef(ref("nonsense", "1")),
                request().setRef(page).setMaxBytes(-1),
                request().setRef(page).setOptions(Any.pack(settings().build())),
                request().setRef(page).setOptions(Any.pack(FetchOptions.newBuilder()
                        .setBodyFormat(BodyFormat.BODY_FORMAT_RENDERED_XHTML).build())))) {
            assertThat(failure(invalid).getStatus().getCode()).as(invalid.toString())
                    .isEqualTo(Status.Code.INVALID_ARGUMENT);
        }
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aFetchByRevisionServesTheCurrentRevisionOnly() throws Exception {
        Entity current = fetch(request("page 200")).entity();
        assertThat(current.getRevisionId()).hasSize(64);

        assertThat(fetch(request("page 200").setRevisionId(current.getRevisionId())).entity().getRevisionId())
                .isEqualTo(current.getRevisionId());

        StatusRuntimeException past = failure(request("page 200").setRevisionId("7"));
        assertThat(past.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(ConnectorErrorsTest.reasons(past)).containsExactly("CONTENT_UNAVAILABLE");
    }

    @Test
    void anEntityConfluenceDoesNotServeFailsTheFetchWithConfluencesAnswer() throws Exception {
        assertThat(failure(request("page 999")).getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(failure(request("comment zz")).getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(failure(request("smart_link zz")).getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);

        fake.stub(V2 + "pages/200", new FakeConfluenceServer.Stub(401, "{\"message\":\"no\"}", Map.of()));
        StatusRuntimeException rejected = failure(request("page 200"));
        assertThat(rejected.getStatus().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
        assertThat(ConnectorErrorsTest.reasons(rejected)).containsExactly("UPSTREAM_UNAUTHENTICATED");
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    /**
     * What one Fetch stream sent.
     *
     * @param order the frames, in order
     * @param entity the envelope
     * @param content the bytes of the content chunks, joined
     * @param completed the terminal frame
     */
    private record Fetched(List<FetchFrame.FrameCase> order, Entity entity, byte[] content,
            FetchCompleted completed) {
    }

    private Fetched fetch(FetchRequest.Builder request) {
        List<FetchFrame.FrameCase> order = new ArrayList<>();
        ByteArrayOutputStream content = new ByteArrayOutputStream();
        Entity[] entity = new Entity[1];
        FetchCompleted[] completed = new FetchCompleted[1];
        platform.connector().fetch(request.build()).forEachRemaining(response -> {
            FetchFrame frame = response.getFrame();
            order.add(frame.getFrameCase());
            switch (frame.getFrameCase()) {
                case ENTITY -> entity[0] = frame.getEntity();
                case CONTENT_CHUNK -> content.writeBytes(frame.getContentChunk().toByteArray());
                case COMPLETED -> completed[0] = frame.getCompleted();
                default -> throw new AssertionError("a frame with nothing set");
            }
        });
        assertThat(order.getFirst()).isEqualTo(FetchFrame.FrameCase.ENTITY);
        assertThat(order.getLast()).isEqualTo(FetchFrame.FrameCase.COMPLETED);
        return new Fetched(order, entity[0], content.toByteArray(), completed[0]);
    }

    /** The failure a Fetch ends with. */
    private StatusRuntimeException failure(FetchRequest.Builder request) {
        try {
            platform.connector().fetch(request.build()).forEachRemaining(response -> {
            });
        } catch (StatusRuntimeException e) {
            return e;
        }
        throw new AssertionError("the fetch did not fail");
    }

    /** A Fetch request of the test's connection, with the context the catalog resolves. */
    private FetchRequest.Builder request() {
        return FetchRequest.newBuilder().setConnection(platform.context(connectionId));
    }

    /** A Fetch request for an entity named as kind and native id. */
    private FetchRequest.Builder request(String label) {
        int space = label.indexOf(' ');
        return request().setRef(ref(label.substring(0, space), label.substring(space + 1)));
    }

    /** The v2 route of an entity named as kind and native id. */
    private static String path(String label) {
        int space = label.indexOf(' ');
        String segment = switch (label.substring(0, space)) {
            case "space" -> "spaces";
            case "page" -> "pages";
            case "blog_post" -> "blogposts";
            case "whiteboard" -> "whiteboards";
            default -> throw new AssertionError(label);
        };
        return segment + "/" + label.substring(space + 1);
    }

    /** Runs one full pass, records it in the ledger and answers its entities by kind and native id. */
    private Map<String, Entity> pass(boolean security) {
        PassRecorder.Pass pass = recorder.record(connectionId, platform.connector().extract(ExtractRequest.newBuilder()
                .setConnection(platform.context(connectionId)).setIncludeSecurity(security).build()));
        Map<String, Entity> sent = new LinkedHashMap<>();
        for (Entity entity : pass.entities()) {
            sent.put(entity.getRef().getKind() + " " + entity.getRef().getNativeId(), entity);
        }
        return sent;
    }

    private EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId("confluence").setConnectionId(connectionId)
                .setKind(kind).setNativeId(nativeId).build();
    }

    private ConnectorSettings.Builder settings() {
        return ConnectorSettings.newBuilder().setBaseUrl(fake.baseUrl()).setEmail("bot@pipestream.ai");
    }
}
