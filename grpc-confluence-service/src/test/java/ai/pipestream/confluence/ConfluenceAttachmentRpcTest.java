package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.ContentIncludes;
import ai.pipestream.confluence.v1.GetAttachmentRequest;
import ai.pipestream.confluence.v1.GetAttachmentResponse;
import ai.pipestream.confluence.v1.ListAttachmentsRequest;
import ai.pipestream.confluence.v1.ListAttachmentsResponse;
import ai.pipestream.confluence.v1.SortField;
import ai.pipestream.confluence.v1.SortOrder;
import ai.pipestream.server.GrpcTransport;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import io.grpc.Context;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import java.io.ByteArrayOutputStream;
import java.util.Iterator;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The attachment read and download rpcs end to end against the fake REST server. */
class ConfluenceAttachmentRpcTest extends ConfluenceRpcTestBase {

    @Test
    void getAttachmentMetadataOnlyByDefault() {
        fake.stub("/wiki/api/v2/attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200"));

        GetAttachmentResponse response = stub.getAttachment(
                GetAttachmentRequest.newBuilder().setId("a1").build());

        assertThat(response.getAttachment().getTitle()).isEqualTo("diagram.png");
        assertThat(response.getAttachment().getFileSize()).isEqualTo(12345L);
        assertThat(response.getAttachment().hasContent()).isFalse();
        assertThat(VALIDATOR.validate(response.getAttachment()).violations()).isEmpty();
    }

    @Test
    void getAttachmentWithContentDownloadsThroughTheClient() {
        fake.stub("/wiki/api/v2/attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200"));
        fake.stub("/wiki/download/attachments/a1/diagram.png", "png-bytes");

        GetAttachmentResponse response = stub.getAttachment(GetAttachmentRequest.newBuilder()
                .setId("a1").setIncludeContent(true).build());

        assertThat(response.getAttachment().hasContent()).isTrue();
        assertThat(response.getAttachment().getContent().toString(StandardCharsets.UTF_8))
                .isEqualTo("png-bytes");
    }

    @Test
    void getAttachmentHasNoInlineCapByDefault() {
        long thirtyMiB = 30L * 1024 * 1024;
        fake.stub("/wiki/api/v2/attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200")
                .replace("\"fileSize\": 12345", "\"fileSize\": " + thirtyMiB));
        fake.stub("/wiki/download/attachments/a1/diagram.png", "png-bytes");

        GetAttachmentResponse response = stub.getAttachment(GetAttachmentRequest.newBuilder()
                .setId("a1").setIncludeContent(true).build());

        assertThat(ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES).isZero();
        assertThat(response.getAttachment().getFileSize()).isEqualTo(thirtyMiB);
        assertThat(response.getAttachment().hasContent()).isTrue();
    }

    @Test
    void getAttachmentAboveTheInlineCapIsFailedPrecondition() throws Exception {
        server.shutdown();
        channel.shutdownNow();
        startServer(ConfluenceGrpcService.builder()
                .defaultConnection(config, client)
                .attachmentMaxBytes(100)
                .build());
        fake.stub("/wiki/api/v2/attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200"));

        assertThatThrownBy(() -> stub.getAttachment(GetAttachmentRequest.newBuilder()
                .setId("a1").setIncludeContent(true).build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class,
                        e -> {
                            assertThat(e.getStatus().getCode())
                                    .isEqualTo(Status.Code.FAILED_PRECONDITION);
                            assertThat(e.getStatus().getDescription()).contains("inline cap");
                        });
    }

    @Test
    void listAttachmentsStreamsPageAttachments() {
        fake.stub("/wiki/api/v2/pages/200/attachments",
                ConfluenceFixtures.listJson(null, "",
                        ConfluenceFixtures.attachmentJson("a1", "200")));

        List<ListAttachmentsResponse> items = new ArrayList<>();
        stub.listAttachments(ListAttachmentsRequest.newBuilder().setPageId("200").build())
                .forEachRemaining(items::add);

        assertThat(items).extracting(r -> r.getAttachment().getId()).containsExactly("a1");
        assertThat(items.get(0).getAttachment().getTitle()).isEqualTo("diagram.png");
        assertThat(VALIDATOR.validate(items.get(0).getAttachment()).violations()).isEmpty();
    }

    @Test
    void listAttachmentsStreamsBlogPostAttachments() {
        fake.stub("/wiki/api/v2/blogposts/300/attachments",
                ConfluenceFixtures.listJson(null, "",
                        ConfluenceFixtures.attachmentJson("a2", "300")));

        List<ListAttachmentsResponse> items = new ArrayList<>();
        stub.listAttachments(ListAttachmentsRequest.newBuilder().setBlogPostId("300").build())
                .forEachRemaining(items::add);

        assertThat(items).extracting(r -> r.getAttachment().getId()).containsExactly("a2");
    }

    @Test
    void listAttachmentsWithoutAContainerListsTheWorkspace() {
        fake.stub("/wiki/api/v2/attachments", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.attachmentJson("a1", "200")));

        List<ListAttachmentsResponse> items = new ArrayList<>();
        stub.listAttachments(ListAttachmentsRequest.newBuilder()
                .addStatuses(ContentStatus.CONTENT_STATUS_CURRENT)
                .addStatuses(ContentStatus.CONTENT_STATUS_TRASHED)
                .setMediaType("image/png").setFilename("diagram.png")
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_MODIFIED_DATE)
                        .setDescending(true))
                .build()).forEachRemaining(items::add);

        assertThat(items).extracting(r -> r.getAttachment().getId()).containsExactly("a1");
        assertThat(fake.lastTo("/wiki/api/v2/attachments").params()).containsExactlyInAnyOrderEntriesOf(
                Map.of("limit", "100", "status", "current,trashed",
                        "mediaType", "image/png", "filename", "diagram.png",
                        "sort", "-modified-date"));
    }

    @Test
    void listAttachmentsOfCustomContentAndLabels() {
        fake.stub("/wiki/api/v2/custom-content/cc1/attachments", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.attachmentJson("a3", "200")));
        fake.stub("/wiki/api/v2/labels/l1/attachments", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.attachmentJson("a4", "200")));

        List<ListAttachmentsResponse> custom = new ArrayList<>();
        stub.listAttachments(ListAttachmentsRequest.newBuilder().setCustomContentId("cc1")
                .setFilename("diagram.png").build()).forEachRemaining(custom::add);
        assertThat(custom).extracting(r -> r.getAttachment().getId()).containsExactly("a3");
        assertThat(fake.lastTo("/wiki/api/v2/custom-content/cc1/attachments").params())
                .containsEntry("filename", "diagram.png");

        List<ListAttachmentsResponse> labelled = new ArrayList<>();
        stub.listAttachments(ListAttachmentsRequest.newBuilder().setLabelId("l1")
                .setSort(SortOrder.newBuilder().setField(SortField.SORT_FIELD_CREATED_DATE))
                .build()).forEachRemaining(labelled::add);
        assertThat(labelled).extracting(r -> r.getAttachment().getId()).containsExactly("a4");
        assertThat(fake.lastTo("/wiki/api/v2/labels/l1/attachments").params())
                .containsExactlyInAnyOrderEntriesOf(Map.of("limit", "100",
                        "sort", "created-date"));
        // The label route has no media type filter; attachments have no title sort.
        assertInvalid(() -> stub.listAttachments(ListAttachmentsRequest.newBuilder()
                .setLabelId("l1").setMediaType("image/png").build()).hasNext());
        assertInvalid(() -> stub.listAttachments(ListAttachmentsRequest.newBuilder()
                .setPageId("200").setSort(SortOrder.newBuilder()
                        .setField(SortField.SORT_FIELD_TITLE)).build()).hasNext());
    }

    @Test
    void getAttachmentForwardsVersionAndIncludesAndHonoursMaxContentBytes() {
        fake.stub("/wiki/api/v2/attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200"));
        fake.stub("/wiki/download/attachments/a1/diagram.png", "png-bytes");

        GetAttachmentResponse response = stub.getAttachment(GetAttachmentRequest.newBuilder()
                .setId("a1").setVersion(2).setIncludeContent(true).setMaxContentBytes(20_000)
                .setInclude(ContentIncludes.newBuilder().setLabels(true).setVersions(true)
                        .setLikes(true))
                .build());

        assertThat(response.getAttachment().getContent().toString(StandardCharsets.UTF_8))
                .isEqualTo("png-bytes");
        // include-likes is not offered on attachments: ignored.
        assertThat(fake.lastTo("/wiki/api/v2/attachments/a1").params())
                .containsExactlyInAnyOrderEntriesOf(Map.of("version", "2",
                        "include-labels", "true", "include-versions", "true"));

        // file_size 12345 is above a 100-byte request ceiling.
        assertThatThrownBy(() -> stub.getAttachment(GetAttachmentRequest.newBuilder()
                .setId("a1").setIncludeContent(true).setMaxContentBytes(100).build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(
                        e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION));
    }

    private List<DownloadAttachmentResponse> download(DownloadAttachmentRequest request) {
        List<DownloadAttachmentResponse> parts = new ArrayList<>();
        stub.downloadAttachment(request).forEachRemaining(parts::add);
        return parts;
    }

    @Test
    void downloadAttachmentStreamsMetadataThenChunks() {
        fake.stub("/wiki/api/v2/attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200"));
        fake.stub("/wiki/download/attachments/a1/diagram.png", "png-bytes");

        List<DownloadAttachmentResponse> parts = download(DownloadAttachmentRequest.newBuilder()
                .setId("a1").setVersion(1).setChunkBytes(4).build());

        assertThat(parts.get(0).getPartCase())
                .isEqualTo(DownloadAttachmentResponse.PartCase.ATTACHMENT);
        assertThat(parts.get(0).getAttachment().getId()).isEqualTo("a1");
        assertThat(parts.get(0).getAttachment().hasContent()).isFalse();
        assertThat(parts.subList(1, parts.size()))
                .extracting(p -> p.getData().toString(StandardCharsets.UTF_8))
                .containsExactly("png-", "byte", "s");
        assertThat(fake.lastTo("/wiki/api/v2/attachments/a1").params())
                .containsExactlyEntriesOf(Map.of("version", "1"));
    }

    @Test
    void downloadAttachmentBehindAnApiGatewayFetchesThroughTheGateway() throws Exception {
        String gateway = startBehindGateway();
        fake.stub(gateway + "/wiki/api/v2/attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200"));
        fake.stub(gateway + "/wiki/download/attachments/a1/diagram.png", "png-bytes");

        List<DownloadAttachmentResponse> parts = download(
                DownloadAttachmentRequest.newBuilder().setId("a1").build());

        assertThat(parts.get(0).getAttachment().getDownloadUrl())
                .isEqualTo("https://example.invalid/wiki/download/attachments/a1/diagram.png");
        assertThat(parts.subList(1, parts.size()))
                .extracting(p -> p.getData().toString(StandardCharsets.UTF_8))
                .containsExactly("png-bytes");
        assertThat(fake.requestsTo(gateway + "/wiki/download/attachments/a1/diagram.png")).hasSize(1);
    }

    @Test
    void getAttachmentWithContentBehindAnApiGatewayFetchesThroughTheGateway() throws Exception {
        String gateway = startBehindGateway();
        fake.stub(gateway + "/wiki/api/v2/attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200"));
        fake.stub(gateway + "/wiki/download/attachments/a1/diagram.png", "png-bytes");

        GetAttachmentResponse response = stub.getAttachment(GetAttachmentRequest.newBuilder()
                .setId("a1").setIncludeContent(true).build());

        assertThat(response.getAttachment().getContent().toString(StandardCharsets.UTF_8))
                .isEqualTo("png-bytes");
        assertThat(fake.requestsTo(gateway + "/wiki/download/attachments/a1/diagram.png")).hasSize(1);
    }

    /** Restarts the service with a site URL that is not served and an API base on the fake's gateway path. */
    private String startBehindGateway() throws Exception {
        server.shutdown();
        channel.shutdownNow();
        String gateway = "/ex/confluence/11111111-2222-3333-4444-555555555555";
        ConfluenceConnectorConfig scoped = ConfluenceConnectorConfig.builder()
                .baseUrl("https://example.invalid/wiki")
                .apiBaseUrl(fake.baseUrl().replace("/wiki", gateway + "/wiki"))
                .email("bot@pipestream.ai").apiToken("token-123").build();
        startServer(ConfluenceGrpcService.builder()
                .defaultConnection(scoped, new ConfluenceClient(scoped.apiBaseUrl(), scoped.email(),
                        scoped.apiToken(), Duration.ZERO))
                .build());
        return gateway;
    }

    @Test
    void downloadAttachmentUsesTheConfiguredChunkDefault() throws Exception {
        server.shutdown();
        channel.shutdownNow();
        startServer(ConfluenceGrpcService.builder()
                .defaultConnection(config, client)
                .downloadChunkBytes(5)
                .build());
        fake.stub("/wiki/api/v2/attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200"));
        fake.stub("/wiki/download/attachments/a1/diagram.png", "png-bytes");

        List<DownloadAttachmentResponse> parts = download(
                DownloadAttachmentRequest.newBuilder().setId("a1").build());

        assertThat(parts.subList(1, parts.size()))
                .extracting(p -> p.getData().toString(StandardCharsets.UTF_8))
                .containsExactly("png-b", "ytes");
        assertThat(ConfluenceGrpcService.DEFAULT_DOWNLOAD_CHUNK_BYTES).isEqualTo(1024 * 1024);
    }

    @Test
    void downloadAttachmentAboveMaxBytesFailsBeforeAnyChunk() {
        fake.stub("/wiki/api/v2/attachments/a1", ConfluenceFixtures.attachmentJson("a1", "200"));
        fake.stub("/wiki/download/attachments/a1/diagram.png", "png-bytes");

        List<DownloadAttachmentResponse> received = new ArrayList<>();
        assertThatThrownBy(() -> stub.downloadAttachment(DownloadAttachmentRequest.newBuilder()
                .setId("a1").setMaxBytes(12344).build()).forEachRemaining(received::add))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(
                        e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION));
        assertThat(received).noneMatch(DownloadAttachmentResponse::hasData);
        assertThat(fake.requestsTo("/wiki/download/attachments/a1/diagram.png")).isEmpty();

        // At the declared size the download goes through (0 would mean no cap).
        assertThat(download(DownloadAttachmentRequest.newBuilder().setId("a1")
                .setMaxBytes(12345).build())).hasSize(2);
    }

    private static final int MIB = 1024 * 1024;
    private static final String DOWNLOAD = "/wiki/download/attachments/a1/diagram.png";

    /** Bytes that differ along their length, so a chunk out of place shows. */
    private static byte[] binaryOf(int size) {
        byte[] bytes = new byte[size];
        new Random(size).nextBytes(bytes);
        return bytes;
    }

    /** The {@code a1} attachment with its {@code fileSize} member replaced; "" leaves it out. */
    private static String attachmentWithFileSize(String member) {
        String json = ConfluenceFixtures.attachmentJson("a1", "200");
        String changed = json.replace("\"fileSize\": 12345,", member);
        assertThat(changed).isNotEqualTo(json);
        return changed;
    }

    /**
     * Offers the rest of a held binary a little at a time until the fake is
     * done with it. The HTTP client can take 3 s to close a connection whose
     * stream was closed early, so the trickle stays far below a chunk in that time.
     */
    private static void drip(FakeConfluenceServer.Binary binary) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!binary.finished(Duration.ofMillis(5))) {
            assertThat(System.nanoTime()).as("the fake is still writing").isLessThan(deadline);
            binary.allow(256);
        }
    }

    private static void assertFailedPrecondition(Throwable thrown, String... description) {
        assertThat(thrown).isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
            assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
            assertThat(e.getStatus().getDescription()).contains(description);
        });
    }

    @Test
    void getAttachmentStopsReadingABodyThatOutgrowsTheInlineCap() throws Exception {
        fake.stub("/wiki/api/v2/attachments/a1", attachmentWithFileSize(""));
        FakeConfluenceServer.Binary binary =
                FakeConfluenceServer.Binary.held(binaryOf(2 * MIB), -1);
        int offered = MIB + 64 * 1024;
        binary.allow(offered);
        fake.stub(DOWNLOAD, binary);

        assertThatThrownBy(() -> stub.getAttachment(GetAttachmentRequest.newBuilder()
                .setId("a1").setIncludeContent(true).setMaxContentBytes(MIB).build()))
                .satisfies(e -> assertFailedPrecondition(e, MIB + " byte inline cap",
                        "use DownloadAttachment"));

        // The rpc answered while the fake still held back the rest of the body.
        assertThat(binary.written()).isLessThanOrEqualTo(offered);
        drip(binary);
        assertThat(binary.aborted()).isTrue();
        assertThat(binary.written()).isLessThan(2L * MIB);
    }

    @Test
    void getAttachmentRefusesADeclaredLengthAboveTheInlineCapBeforeReading() throws Exception {
        fake.stub("/wiki/api/v2/attachments/a1", attachmentWithFileSize(""));
        FakeConfluenceServer.Binary binary =
                FakeConfluenceServer.Binary.held(binaryOf(2 * MIB), 2 * MIB);
        fake.stub(DOWNLOAD, binary);

        assertThatThrownBy(() -> stub.getAttachment(GetAttachmentRequest.newBuilder()
                .setId("a1").setIncludeContent(true).setMaxContentBytes(MIB).build()))
                .satisfies(e -> assertFailedPrecondition(e, "downloads as " + 2 * MIB + " bytes",
                        MIB + " byte inline cap", "use DownloadAttachment"));

        // The rpc answered before the fake had written a body byte.
        assertThat(binary.written()).isZero();
        drip(binary);
        assertThat(binary.aborted()).isTrue();
    }

    @Test
    void getAttachmentWithNoCapRefusesADeclaredLengthOneReplyCannotHoldBeforeReading() {
        long threeGiB = 3L * 1024 * MIB;
        fake.stub("/wiki/api/v2/attachments/a1", attachmentWithFileSize(""));
        FakeConfluenceServer.Binary binary =
                FakeConfluenceServer.Binary.held(binaryOf(1024), threeGiB);
        fake.stub(DOWNLOAD, binary);

        assertThatThrownBy(() -> stub.getAttachment(GetAttachmentRequest.newBuilder()
                .setId("a1").setIncludeContent(true).build()))
                .satisfies(e -> assertFailedPrecondition(e, "downloads as " + threeGiB + " bytes",
                        "bytes one reply can hold", "use DownloadAttachment"));

        assertThat(binary.written()).isZero();
    }

    @Test
    void getAttachmentWithNoCapRefusesAFileSizeOneReplyCannotHoldWithoutDownloading() {
        long threeGiB = 3L * 1024 * MIB;
        fake.stub("/wiki/api/v2/attachments/a1",
                attachmentWithFileSize("\"fileSize\": " + threeGiB + ","));
        fake.stub(DOWNLOAD, "png-bytes");

        assertThatThrownBy(() -> stub.getAttachment(GetAttachmentRequest.newBuilder()
                .setId("a1").setIncludeContent(true).build()))
                .satisfies(e -> assertFailedPrecondition(e, "is " + threeGiB + " bytes",
                        "bytes one reply can hold", "use DownloadAttachment"));

        assertThat(fake.requestsTo(DOWNLOAD)).isEmpty();
    }

    @Test
    void downloadAttachmentStreamsAThreeMiBBinaryInOneMiBChunks() throws Exception {
        byte[] body = binaryOf(3 * MIB);
        try (FakeConfluenceServer media = FakeConfluenceServer.start()) {
            fake.stub("/wiki/api/v2/attachments/a1",
                    attachmentWithFileSize("\"fileSize\": " + body.length + ","));
            fake.stub(DOWNLOAD, new FakeConfluenceServer.Stub(302, "", Map.of("Location",
                    media.baseUrl().replace("/wiki", "") + "/file/f1/binary?token=sig")));
            media.stub("/file/f1/binary", FakeConfluenceServer.Binary.of(body));

            List<DownloadAttachmentResponse> parts = download(DownloadAttachmentRequest.newBuilder()
                    .setId("a1").setChunkBytes(MIB).build());

            assertThat(parts.get(0).getAttachment().getId()).isEqualTo("a1");
            // Three full chunks and then the end of the stream: no empty chunk follows.
            List<DownloadAttachmentResponse> chunks = parts.subList(1, parts.size());
            assertThat(chunks).allMatch(DownloadAttachmentResponse::hasData);
            assertThat(chunks).extracting(p -> p.getData().size()).containsExactly(MIB, MIB, MIB);
            ByteArrayOutputStream received = new ByteArrayOutputStream();
            List<Integer> offsets = new ArrayList<>();
            for (DownloadAttachmentResponse chunk : chunks) {
                offsets.add(received.size());
                chunk.getData().writeTo(received);
            }
            assertThat(offsets).containsExactly(0, MIB, 2 * MIB);
            assertThat(received.toByteArray()).isEqualTo(body);
            assertThat(fake.requestsTo(DOWNLOAD).getFirst().authorization()).startsWith("Basic ");
            assertThat(media.requestsTo("/file/f1/binary").getFirst().authorization()).isNull();
        }
    }

    @Test
    void downloadsLowerAChunkSizeAboveTheServerMaximum() throws Exception {
        server.shutdown();
        channel.shutdownNow();
        startServer(ConfluenceGrpcService.builder()
                .defaultConnection(config, client)
                .downloadMaxChunkBytes(MIB)
                .build());
        byte[] body = binaryOf(3 * MIB);
        fake.stub("/wiki/api/v2/attachments/a1", attachmentWithFileSize(""));
        fake.stub(DOWNLOAD, FakeConfluenceServer.Binary.of(body));
        fake.stub("/wiki/api/v2/attachments/a1/thumbnail/download",
                FakeConfluenceServer.Binary.of(body));

        List<DownloadAttachmentResponse> parts = download(DownloadAttachmentRequest.newBuilder()
                .setId("a1").setChunkBytes(Integer.MAX_VALUE).build());
        List<DownloadAttachmentThumbnailResponse> thumbnail = new ArrayList<>();
        stub.downloadAttachmentThumbnail(DownloadAttachmentThumbnailRequest.newBuilder()
                .setId("a1").setChunkBytes(Integer.MAX_VALUE).build())
                .forEachRemaining(thumbnail::add);

        assertThat(parts.subList(1, parts.size())).extracting(p -> p.getData().size())
                .containsExactly(MIB, MIB, MIB);
        assertThat(thumbnail.subList(1, thumbnail.size())).extracting(p -> p.getData().size())
                .containsExactly(MIB, MIB, MIB);
    }

    @Test
    void aChunkOfTheDefaultMaximumReachesAClientWithTheDefaultMessageLimit() throws Exception {
        int max = ConfluenceGrpcService.DEFAULT_DOWNLOAD_MAX_CHUNK_BYTES;
        byte[] body = binaryOf(5 * MIB);
        fake.stub("/wiki/api/v2/attachments/a1", attachmentWithFileSize(""));
        fake.stub(DOWNLOAD, FakeConfluenceServer.Binary.of(body));
        Server netty = ConfluenceServer.startNetty(GrpcTransport.from(Map.of()), 0, ConfluenceGrpcService.builder()
                .defaultConnection(config, client)
                .build());
        ManagedChannel overTcp = ManagedChannelBuilder
                .forAddress("127.0.0.1", netty.getPort()).usePlaintext().build();
        try {
            List<DownloadAttachmentResponse> parts = new ArrayList<>();
            ConfluenceServiceGrpc.newBlockingStub(overTcp)
                    .downloadAttachment(DownloadAttachmentRequest.newBuilder()
                            .setId("a1").setChunkBytes(Integer.MAX_VALUE).build())
                    .forEachRemaining(parts::add);

            assertThat(parts.subList(1, parts.size())).extracting(p -> p.getData().size())
                    .containsExactly(max, body.length - max);
            // One byte more would not fit in the 4 MiB a client accepts by default.
            assertThat(parts.get(1).getSerializedSize()).isEqualTo(4 * MIB);
        } finally {
            overTcp.shutdownNow();
            netty.shutdownNow();
        }
    }

    @Test
    void downloadAttachmentDeclaredLengthAboveMaxBytesFailsBeforeAnyChunk() throws Exception {
        fake.stub("/wiki/api/v2/attachments/a1", attachmentWithFileSize(""));
        FakeConfluenceServer.Binary binary =
                FakeConfluenceServer.Binary.held(binaryOf(2 * MIB), 2 * MIB);
        fake.stub(DOWNLOAD, binary);

        List<DownloadAttachmentResponse> received = new ArrayList<>();
        assertThatThrownBy(() -> stub.downloadAttachment(DownloadAttachmentRequest.newBuilder()
                .setId("a1").setMaxBytes(MIB).build()).forEachRemaining(received::add))
                .satisfies(e -> assertFailedPrecondition(e, "is " + 2 * MIB + " bytes",
                        "max_bytes " + MIB));

        assertThat(received).noneMatch(DownloadAttachmentResponse::hasData);
        assertThat(binary.written()).isZero();
        drip(binary);
        assertThat(binary.aborted()).isTrue();
    }

    @Test
    void downloadAttachmentOutgrowingMaxBytesStopsReadingTheBinary() throws Exception {
        fake.stub("/wiki/api/v2/attachments/a1", attachmentWithFileSize(""));
        FakeConfluenceServer.Binary binary =
                FakeConfluenceServer.Binary.held(binaryOf(4 * MIB), -1);
        int offered = 2 * MIB;
        binary.allow(offered);
        fake.stub(DOWNLOAD, binary);

        List<DownloadAttachmentResponse> received = new ArrayList<>();
        assertThatThrownBy(() -> stub.downloadAttachment(DownloadAttachmentRequest.newBuilder()
                .setId("a1").setChunkBytes(MIB).setMaxBytes(MIB + 1).build())
                .forEachRemaining(received::add))
                .satisfies(e -> assertFailedPrecondition(e, "max_bytes " + (MIB + 1)));

        assertThat(received).filteredOn(DownloadAttachmentResponse::hasData).hasSize(1);
        assertThat(binary.written()).isLessThanOrEqualTo(offered);
        drip(binary);
        assertThat(binary.aborted()).isTrue();
    }

    @Test
    void cancellingADownloadStopsReadingTheBinaryWithinOneChunk() throws Exception {
        AtomicReference<Context> serving = new AtomicReference<>();
        server.shutdown();
        channel.shutdownNow();
        startServer(ServerInterceptors.intercept(ConfluenceGrpcService.builder()
                .defaultConnection(config, client)
                .build(), new ServerInterceptor() {
                    @Override
                    public <Q, R> ServerCall.Listener<Q> interceptCall(
                            ServerCall<Q, R> call, Metadata headers,
                            ServerCallHandler<Q, R> next) {
                        serving.set(Context.current());
                        return next.startCall(call, headers);
                    }
                }));
        byte[] body = binaryOf(6 * MIB);
        fake.stub("/wiki/api/v2/attachments/a1", attachmentWithFileSize(""));
        FakeConfluenceServer.Binary binary = FakeConfluenceServer.Binary.held(body, body.length);
        binary.allow(2 * MIB);
        fake.stub(DOWNLOAD, binary);

        Context.CancellableContext caller = Context.current().withCancellation();
        Iterator<DownloadAttachmentResponse> parts = caller.call(
                () -> stub.downloadAttachment(DownloadAttachmentRequest.newBuilder()
                        .setId("a1").setChunkBytes(MIB).build()));
        assertThat(parts.next().hasAttachment()).isTrue();
        assertThat(parts.next().getData().size()).isEqualTo(MIB);
        assertThat(parts.next().getData().size()).isEqualTo(MIB);
        caller.cancel(null);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!serving.get().isCancelled()) {
            assertThat(System.nanoTime()).as("the server saw the cancel").isLessThan(deadline);
            Thread.sleep(1);
        }

        // The handler is reading the third chunk; it notices the cancel when it sends it.
        binary.allow(MIB);
        drip(binary);

        assertThat(binary.aborted()).isTrue();
        assertThat(binary.written()).isLessThan(4L * MIB);
    }

    @Test
    void downloadAttachmentThumbnailFollowsTheRedirectAndStreamsChunks() {
        fake.stub("/wiki/api/v2/attachments/a1/thumbnail/download", new FakeConfluenceServer.Stub(302, "",
                Map.of("Location", "/media/thumbs/a1.png")));
        fake.stub("/media/thumbs/a1.png", "thumb-bytes");

        List<DownloadAttachmentThumbnailResponse> parts = new ArrayList<>();
        stub.downloadAttachmentThumbnail(DownloadAttachmentThumbnailRequest.newBuilder()
                .setId("a1").setVersion(2).setWidth(64).setHeight(48).setChunkBytes(5).build())
                .forEachRemaining(parts::add);

        assertThat(parts.get(0).getPartCase())
                .isEqualTo(DownloadAttachmentThumbnailResponse.PartCase.THUMBNAIL);
        assertThat(parts.get(0).getThumbnail().getAttachmentId()).isEqualTo("a1");
        assertThat(parts.get(0).getThumbnail().getSizeBytes()).isEqualTo(11);
        assertThat(parts.get(0).getThumbnail().getMediaType()).isNotEmpty();
        assertThat(parts.subList(1, parts.size()))
                .extracting(p -> p.getData().toString(StandardCharsets.UTF_8))
                .containsExactly("thumb", "-byte", "s");
        assertThat(fake.lastTo("/wiki/api/v2/attachments/a1/thumbnail/download").params())
                .containsExactlyInAnyOrderEntriesOf(Map.of("version", "2", "width", "64",
                        "height", "48"));

        // Without a chunk size the configured default applies: one chunk here.
        parts.clear();
        stub.downloadAttachmentThumbnail(DownloadAttachmentThumbnailRequest.newBuilder().setId("a1")
                .build()).forEachRemaining(parts::add);
        assertThat(parts).hasSize(2);
        assertThat(parts.get(1).getData().toString(StandardCharsets.UTF_8)).isEqualTo("thumb-bytes");
        assertThat(fake.lastTo("/wiki/api/v2/attachments/a1/thumbnail/download").params()).isEmpty();
    }

    @Test
    void downloadAttachmentThumbnailAboveMaxBytesFailsBeforeAnyMessage() {
        fake.stub("/wiki/api/v2/attachments/a1/thumbnail/download", new FakeConfluenceServer.Stub(302, "",
                Map.of("Location", "/media/thumbs/a1.png")));
        fake.stub("/media/thumbs/a1.png", "thumb-bytes");

        List<DownloadAttachmentThumbnailResponse> received = new ArrayList<>();
        assertThatThrownBy(() -> stub.downloadAttachmentThumbnail(DownloadAttachmentThumbnailRequest
                .newBuilder().setId("a1").setMaxBytes(10).build()).forEachRemaining(received::add))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(
                        e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION));
        assertThat(received).isEmpty();

        // At the declared size it goes through; negative sizes are rejected.
        List<DownloadAttachmentThumbnailResponse> parts = new ArrayList<>();
        stub.downloadAttachmentThumbnail(DownloadAttachmentThumbnailRequest.newBuilder().setId("a1")
                .setMaxBytes(11).build()).forEachRemaining(parts::add);
        assertThat(parts).hasSize(2);
        assertInvalid(() -> stub.downloadAttachmentThumbnail(DownloadAttachmentThumbnailRequest
                .newBuilder().setId("a1").setWidth(-1).build()).hasNext());
    }

    @Test
    void downloadAttachmentThumbnailOfAnUnknownAttachmentIsNotFound() {
        assertThatThrownBy(() -> stub.downloadAttachmentThumbnail(DownloadAttachmentThumbnailRequest
                .newBuilder().setId("missing").build()).hasNext())
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(
                        e.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND));
    }
}
