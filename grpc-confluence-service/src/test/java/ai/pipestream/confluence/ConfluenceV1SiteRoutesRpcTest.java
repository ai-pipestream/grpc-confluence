package ai.pipestream.confluence;

import ai.pipestream.confluence.FakeConfluenceServer.RecordedRequest;
import ai.pipestream.confluence.v1.AdfDocument;
import ai.pipestream.confluence.v1.AdfNode;
import ai.pipestream.confluence.v1.AdfNodeType;
import ai.pipestream.confluence.v1.*;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.Iterator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The rpcs served by REST v1 audit, theme, look and feel, system info, body
 * conversion, macro and analytics routes.
 */
class ConfluenceV1SiteRoutesRpcTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String RECORD_JSON = "{\"author\":{\"type\":\"user\",\"displayName\":\"Ada\","
            + "\"accountId\":\"712020:abc\",\"accountType\":\"atlassian\"},"
            + "\"remoteAddress\":\"203.0.113.7\",\"creationDate\":1796119200123,"
            + "\"summary\":\"Space created\",\"description\":\"\",\"category\":\"Spaces\","
            + "\"sysAdmin\":true,\"superAdmin\":false,"
            + "\"affectedObject\":{\"name\":\"Docs\",\"objectType\":\"Space\"},"
            + "\"changedValues\":[{\"name\":\"Name\",\"oldValue\":\"\",\"newValue\":\"Docs\","
            + "\"hiddenOldValue\":\"\",\"hiddenNewValue\":\"\"}],"
            + "\"associatedObjects\":[{\"name\":\"Ada\",\"objectType\":\"User\"}]}";
    private static final String THEME_JSON = "{\"themeKey\":\"com.example:theme\",\"name\":\"Example\","
            + "\"description\":\"An example\",\"icon\":{\"path\":\"/t.png\",\"width\":110,"
            + "\"height\":73,\"isDefault\":false}}";
    private static final String LOOK_JSON = "{\"headings\":{\"color\":\"#111111\"},"
            + "\"links\":{\"color\":\"#222222\"},"
            + "\"menus\":{\"hoverOrFocus\":{\"backgroundColor\":\"#333333\"},\"color\":\"#444444\"},"
            + "\"header\":{\"backgroundColor\":\"#555555\","
            + "\"button\":{\"backgroundColor\":\"#666666\",\"color\":\"#777777\"},"
            + "\"primaryNavigation\":{\"color\":\"#888888\",\"highlightColor\":null,"
            + "\"hoverOrFocus\":{\"backgroundColor\":\"#999999\",\"color\":\"#aaaaaa\"}},"
            + "\"secondaryNavigation\":{\"color\":\"#bbbbbb\","
            + "\"hoverOrFocus\":{\"backgroundColor\":\"#cccccc\",\"color\":\"#dddddd\"}},"
            + "\"search\":{\"backgroundColor\":\"#eeeeee\",\"color\":\"#ffffff\"}},"
            + "\"content\":{\"screen\":{\"background\":\"#f4f5f7\",\"backgroundColor\":null,"
            + "\"backgroundImage\":null,\"backgroundSize\":null,"
            + "\"layer\":{\"width\":\"100%\",\"height\":\"250px\"},\"gutterTop\":\"none\"},"
            + "\"container\":{\"background\":\"#ffffff\",\"backgroundColor\":\"#ffffff\","
            + "\"backgroundImage\":null,\"backgroundSize\":null,\"padding\":\"0 10px\","
            + "\"borderRadius\":\"3px\"}},"
            + "\"bordersAndDividers\":{\"color\":\"#cccccc\"},\"spaceReference\":null}";

    private FakeConfluenceServer fake;
    private Server server;
    private ManagedChannel channel;
    private ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub;

    @BeforeEach
    void startStack() throws Exception {
        fake = FakeConfluenceServer.start();
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(fake.baseUrl()).email("bot@pipestream.ai").apiToken("token-123").build();
        ConfluenceClient client = new ConfluenceClient(config.baseUrl(), config.email(),
                config.apiToken(), Duration.ZERO);
        server = InProcessServerBuilder.forName("confluence-v1-site-routes-test")
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(ConfluenceGrpcService.builder()
                        .defaultConnection(config, client)
                        .build())
                .build().start();
        channel = InProcessChannelBuilder.forName("confluence-v1-site-routes-test").build();
        stub = ConfluenceServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void stopStack() {
        channel.shutdownNow();
        server.shutdownNow();
        fake.close();
    }

    // ======================================================================
    // AUDIT
    // ======================================================================

    @Test
    void auditRecordsAreListedForATimeSpanAndForTheTimeBeforeNow() {
        String page = "{\"results\":[" + RECORD_JSON + "],\"start\":0,\"limit\":1000,\"size\":1}";
        fake.stub("/wiki/rest/api/audit", page);
        fake.stub("/wiki/rest/api/audit/since", page);

        AuditRecord record = drain(stub.listAuditRecords(ListAuditRecordsRequest.newBuilder()
                .setStartDate(Timestamp.newBuilder().setSeconds(1796119200L))
                .setEndDate(Timestamp.newBuilder().setSeconds(1796119260L).setNanos(5_000_000))
                .setSearchString("space").build())).get(0).getRecord();
        assertThat(record.getAuthor().getAccountId()).isEqualTo("712020:abc");
        assertThat(record.getAuthor().getKind()).isEqualTo(UserKind.USER_KIND_USER);
        assertThat(record.getRemoteAddress()).isEqualTo("203.0.113.7");
        assertThat(record.getCreatedAt()).isEqualTo(Timestamp.newBuilder().setSeconds(1796119200L)
                .setNanos(123_000_000).build());
        assertThat(record.getSummary()).isEqualTo("Space created");
        assertThat(record.getCategory()).isEqualTo("Spaces");
        assertThat(record.getSysAdmin()).isTrue();
        assertThat(record.getAffectedObject()).isEqualTo(AuditAffectedObject.newBuilder()
                .setName("Docs").setObjectType("Space").build());
        assertThat(record.getChangedValuesList()).containsExactly(AuditChangedValue.newBuilder()
                .setName("Name").setNewValue("Docs").build());
        assertThat(record.getAssociatedObjectsList()).containsExactly(AuditAffectedObject.newBuilder()
                .setName("Ada").setObjectType("User").build());
        assertThat(fake.lastTo("/wiki/rest/api/audit").params()).containsOnly(
                Map.entry("startDate", "1796119200000"), Map.entry("endDate", "1796119260005"),
                Map.entry("searchString", "space"), Map.entry("start", "0"),
                Map.entry("limit", "1000"));

        assertThat(drain(stub.listRecentAuditRecords(ListRecentAuditRecordsRequest.newBuilder()
                .setNumber(2).setUnits(AuditTimeUnit.AUDIT_TIME_UNIT_HALF_DAYS).setPageSize(50)
                .build()))).hasSize(1);
        assertThat(fake.lastTo("/wiki/rest/api/audit/since").params()).containsOnly(
                Map.entry("number", "2"), Map.entry("units", "HALF_DAYS"),
                Map.entry("start", "0"), Map.entry("limit", "50"));
        drain(stub.listRecentAuditRecords(ListRecentAuditRecordsRequest.getDefaultInstance()));
        assertThat(fake.lastTo("/wiki/rest/api/audit/since").params()).containsOnly(
                Map.entry("start", "0"), Map.entry("limit", "1000"));

        fake.clearRequests();
        assertInvalid(() -> drain(stub.listRecentAuditRecords(ListRecentAuditRecordsRequest
                .newBuilder().setUnits(AuditTimeUnit.AUDIT_TIME_UNIT_FOREVER).build())));
        assertInvalid(() -> drain(stub.listRecentAuditRecords(ListRecentAuditRecordsRequest
                .newBuilder().setNumber(-1).build())));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void anAuditExportIsStreamedInChunksAfterItsMediaType() {
        byte[] csv = "Date,Author\n2026-12-01,Ada\n".getBytes(StandardCharsets.UTF_8);
        fake.stub("/wiki/rest/api/audit/export", FakeConfluenceServer.Binary.of(csv));

        List<ExportAuditRecordsResponse> parts = drain(stub.exportAuditRecords(
                ExportAuditRecordsRequest.newBuilder()
                        .setFormat(AuditExportFormat.AUDIT_EXPORT_FORMAT_CSV).setChunkBytes(10).build()));

        assertThat(parts.get(0).getPartCase())
                .isEqualTo(ExportAuditRecordsResponse.PartCase.MEDIA_TYPE);
        ByteString all = ByteString.EMPTY;
        for (ExportAuditRecordsResponse part : parts.subList(1, parts.size())) {
            assertThat(part.getData().size()).isLessThanOrEqualTo(10);
            all = all.concat(part.getData());
        }
        assertThat(all.toByteArray()).isEqualTo(csv);
        assertThat(fake.lastTo("/wiki/rest/api/audit/export").params())
                .containsOnly(Map.entry("format", "csv"));
    }

    @Test
    void theRetentionPeriodIsReadAndSet() throws Exception {
        fake.stub("/wiki/rest/api/audit/retention", "{\"number\":6,\"units\":\"MONTHS\"}");
        fake.stub("PUT", "/wiki/rest/api/audit/retention", 200, "{\"number\":1,\"units\":\"YEARS\"}");

        assertThat(stub.getAuditRetentionPeriod(GetAuditRetentionPeriodRequest.getDefaultInstance())
                .getPeriod()).isEqualTo(AuditRetentionPeriod.newBuilder().setNumber(6)
                .setUnits(AuditTimeUnit.AUDIT_TIME_UNIT_MONTHS).build());
        AuditRetentionPeriod year = AuditRetentionPeriod.newBuilder().setNumber(1)
                .setUnits(AuditTimeUnit.AUDIT_TIME_UNIT_YEARS).build();
        assertThat(stub.setAuditRetentionPeriod(SetAuditRetentionPeriodRequest.newBuilder()
                .setPeriod(year).build()).getPeriod()).isEqualTo(year);
        assertThat(JSON.readTree(fake.lastTo("PUT", "/wiki/rest/api/audit/retention").body()))
                .isEqualTo(JSON.readTree("{\"number\":1,\"units\":\"YEARS\"}"));

        fake.clearRequests();
        assertInvalid(() -> stub.setAuditRetentionPeriod(SetAuditRetentionPeriodRequest.newBuilder()
                .setPeriod(AuditRetentionPeriod.newBuilder().setNumber(1)).build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void anAuditRecordIsCreatedWithWhatTheRequestCarries() throws Exception {
        fake.stub("POST", "/wiki/rest/api/audit", 200, RECORD_JSON);

        AuditRecord made = stub.createAuditRecord(CreateAuditRecordRequest.newBuilder()
                .setAuthorDisplayName("Ada").setRemoteAddress("203.0.113.7")
                .setCreatedAt(Timestamp.newBuilder().setSeconds(1796119200L).setNanos(123_000_000))
                .setSummary("Space created").setCategory("Spaces").setSysAdmin(true)
                .setAffectedObject(AuditAffectedObject.newBuilder().setName("Docs")
                        .setObjectType("Space"))
                .addChangedValues(AuditChangedValue.newBuilder().setName("Name").setNewValue("Docs"))
                .addAssociatedObjects(AuditAffectedObject.newBuilder().setName("Ada")
                        .setObjectType("User")).build()).getRecord();
        assertThat(made.getSummary()).isEqualTo("Space created");
        assertThat(JSON.readTree(fake.lastTo("POST", "/wiki/rest/api/audit").body()))
                .isEqualTo(JSON.readTree("{\"author\":{\"type\":\"user\",\"displayName\":\"Ada\"},"
                        + "\"remoteAddress\":\"203.0.113.7\",\"creationDate\":1796119200123,"
                        + "\"summary\":\"Space created\",\"category\":\"Spaces\",\"sysAdmin\":true,"
                        + "\"affectedObject\":{\"name\":\"Docs\",\"objectType\":\"Space\"},"
                        + "\"changedValues\":[{\"name\":\"Name\",\"oldValue\":\"\","
                        + "\"newValue\":\"Docs\"}],"
                        + "\"associatedObjects\":[{\"name\":\"Ada\",\"objectType\":\"User\"}]}"));

        stub.createAuditRecord(CreateAuditRecordRequest.newBuilder()
                .setRemoteAddress("203.0.113.7").build());
        assertThat(JSON.readTree(fake.lastTo("POST", "/wiki/rest/api/audit").body()))
                .isEqualTo(JSON.readTree("{\"remoteAddress\":\"203.0.113.7\"}"));

        fake.clearRequests();
        assertInvalid(() -> stub.createAuditRecord(CreateAuditRecordRequest.newBuilder()
                .setSummary("no address").build()));
        assertThat(fake.requests()).isEmpty();
    }

    // ======================================================================
    // THEMES, LOOK AND FEEL, SYSTEM INFO
    // ======================================================================

    @Test
    void themesAreListedReadSetAndReset() throws Exception {
        fake.stub("/wiki/rest/api/settings/theme", "{\"results\":[" + THEME_JSON
                + "],\"start\":0,\"limit\":100,\"size\":1}");
        fake.stub("/wiki/rest/api/settings/theme/selected", THEME_JSON);
        fake.stub("/wiki/rest/api/settings/theme/com.example:theme", THEME_JSON);
        fake.stub("/wiki/rest/api/space/DOCS/theme", THEME_JSON);
        fake.stub("PUT", "/wiki/rest/api/space/DOCS/theme", 200, THEME_JSON);
        fake.stub("DELETE", "/wiki/rest/api/space/DOCS/theme", 204, "");
        Theme example = Theme.newBuilder().setThemeKey("com.example:theme").setName("Example")
                .setDescription("An example")
                .setIcon(Icon.newBuilder().setPath("/t.png").setWidth(110).setHeight(73)).build();

        assertThat(drain(stub.listThemes(ListThemesRequest.getDefaultInstance())))
                .extracting(ListThemesResponse::getTheme).containsExactly(example);
        assertThat(fake.lastTo("/wiki/rest/api/settings/theme").params())
                .containsOnly(Map.entry("start", "0"), Map.entry("limit", "100"));
        assertThat(stub.getGlobalTheme(GetGlobalThemeRequest.getDefaultInstance()).getTheme())
                .isEqualTo(example);
        assertThat(stub.getTheme(GetThemeRequest.newBuilder().setThemeKey("com.example:theme")
                .build()).getTheme()).isEqualTo(example);
        assertThat(stub.getSpaceTheme(GetSpaceThemeRequest.newBuilder().setSpaceKey("DOCS").build())
                .getTheme()).isEqualTo(example);
        assertThat(stub.setSpaceTheme(SetSpaceThemeRequest.newBuilder().setSpaceKey("DOCS")
                .setThemeKey("com.example:theme").build()).getTheme()).isEqualTo(example);
        assertThat(JSON.readTree(fake.lastTo("PUT", "/wiki/rest/api/space/DOCS/theme").body()))
                .isEqualTo(JSON.readTree("{\"themeKey\":\"com.example:theme\"}"));
        stub.resetSpaceTheme(ResetSpaceThemeRequest.newBuilder().setSpaceKey("DOCS").build());
        assertThat(fake.lastTo("DELETE", "/wiki/rest/api/space/DOCS/theme")).isNotNull();

        fake.clearRequests();
        assertInvalid(() -> stub.getTheme(GetThemeRequest.getDefaultInstance()));
        assertInvalid(() -> stub.setSpaceTheme(SetSpaceThemeRequest.newBuilder()
                .setSpaceKey("DOCS").build()));
        assertInvalid(() -> stub.resetSpaceTheme(ResetSpaceThemeRequest.getDefaultInstance()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void lookAndFeelSettingsAreReadAndWrittenBackUnchanged() throws Exception {
        fake.stub("/wiki/rest/api/settings/lookandfeel", "{\"selected\":\"global\",\"global\":"
                + LOOK_JSON + ",\"custom\":" + LOOK_JSON + "}");
        fake.stub("POST", "/wiki/rest/api/settings/lookandfeel/custom", 200, LOOK_JSON);
        fake.stub("DELETE", "/wiki/rest/api/settings/lookandfeel/custom", 204, "");
        fake.stub("PUT", "/wiki/rest/api/settings/lookandfeel", 200,
                "{\"spaceKey\":\"DOCS\",\"lookAndFeelType\":\"custom\"}");

        LookAndFeelSettings settings = stub.getLookAndFeelSettings(GetLookAndFeelSettingsRequest
                .newBuilder().setSpaceKey("DOCS").build()).getSettings();
        assertThat(fake.lastTo("/wiki/rest/api/settings/lookandfeel").params())
                .containsOnly(Map.entry("spaceKey", "DOCS"));
        assertThat(settings.getSelected()).isEqualTo(LookAndFeelType.LOOK_AND_FEEL_TYPE_GLOBAL);
        assertThat(settings.hasTheme()).isFalse();
        LookAndFeel look = settings.getGlobal();
        assertThat(look.getHeadings().getColor()).isEqualTo("#111111");
        assertThat(look.getMenus().getHoverOrFocusBackgroundColor()).isEqualTo("#333333");
        assertThat(look.getHeader().getPrimaryNavigation().getColor()).isEqualTo("#888888");
        assertThat(look.getHeader().getPrimaryNavigation().hasHighlightColor()).isFalse();
        assertThat(look.getHeader().getSearch().getColor()).isEqualTo("#ffffff");
        assertThat(look.hasHorizontalHeader()).isFalse();
        assertThat(look.getContent().getScreen().getLayer().getHeight()).isEqualTo("250px");
        assertThat(look.getContent().getScreen().hasBackgroundColor()).isFalse();
        assertThat(look.getContent().getContainer().getBorderRadius()).isEqualTo("3px");
        assertThat(look.getContent().hasHeader()).isFalse();
        assertThat(look.getBordersAndDividers().getColor()).isEqualTo("#cccccc");

        LookAndFeel written = stub.updateCustomLookAndFeel(UpdateCustomLookAndFeelRequest
                .newBuilder().setSpaceKey("DOCS").setLookAndFeel(look).build()).getLookAndFeel();
        assertThat(written).isEqualTo(look);
        RecordedRequest post = fake.lastTo("POST", "/wiki/rest/api/settings/lookandfeel/custom");
        assertThat(post.params()).containsOnly(Map.entry("spaceKey", "DOCS"));
        assertThat(JSON.readTree(post.body())).isEqualTo(JSON.readTree(LOOK_JSON
                .replace(",\"highlightColor\":null", "")
                .replace(",\"spaceReference\":null", "")));

        stub.updateCustomLookAndFeel(UpdateCustomLookAndFeelRequest.newBuilder().setSite(true)
                .setLookAndFeel(look).build());
        assertThat(fake.lastTo("POST", "/wiki/rest/api/settings/lookandfeel/custom").params())
                .isEmpty();
        stub.resetCustomLookAndFeel(ResetCustomLookAndFeelRequest.newBuilder().setSpaceKey("DOCS")
                .build());
        assertThat(fake.lastTo("DELETE", "/wiki/rest/api/settings/lookandfeel/custom").params())
                .containsOnly(Map.entry("spaceKey", "DOCS"));

        SelectLookAndFeelResponse selected = stub.selectLookAndFeel(SelectLookAndFeelRequest
                .newBuilder().setSpaceKey("DOCS").setType(LookAndFeelType.LOOK_AND_FEEL_TYPE_CUSTOM)
                .build());
        assertThat(selected.getType()).isEqualTo(LookAndFeelType.LOOK_AND_FEEL_TYPE_CUSTOM);
        assertThat(JSON.readTree(fake.lastTo("PUT", "/wiki/rest/api/settings/lookandfeel").body()))
                .isEqualTo(JSON.readTree("{\"spaceKey\":\"DOCS\",\"lookAndFeelType\":\"custom\"}"));

        fake.clearRequests();
        assertInvalid(() -> stub.updateCustomLookAndFeel(UpdateCustomLookAndFeelRequest.newBuilder()
                .setLookAndFeel(look).build()));
        assertInvalid(() -> stub.updateCustomLookAndFeel(UpdateCustomLookAndFeelRequest.newBuilder()
                .setSite(false).setLookAndFeel(look).build()));
        assertInvalid(() -> stub.updateCustomLookAndFeel(UpdateCustomLookAndFeelRequest.newBuilder()
                .setSpaceKey("DOCS").build()));
        assertInvalid(() -> stub.resetCustomLookAndFeel(ResetCustomLookAndFeelRequest
                .getDefaultInstance()));
        assertInvalid(() -> stub.selectLookAndFeel(SelectLookAndFeelRequest.newBuilder()
                .setSpaceKey("DOCS").build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void systemInfoIsRead() {
        fake.stub("/wiki/rest/api/settings/systemInfo", "{\"cloudId\":\"c-1\",\"commitHash\":\"abc\","
                + "\"baseUrl\":\"https://example.invalid/wiki\",\"edition\":\"STANDARD\","
                + "\"siteTitle\":\"Example\",\"defaultLocale\":\"en_GB\","
                + "\"defaultTimeZone\":\"Europe/London\",\"microsPerimeter\":\"commercial\"}");

        assertThat(stub.getSystemInfo(GetSystemInfoRequest.getDefaultInstance()).getInfo())
                .isEqualTo(SystemInfo.newBuilder().setCloudId("c-1").setCommitHash("abc")
                        .setBaseUrl("https://example.invalid/wiki").setEdition("STANDARD")
                        .setSiteTitle("Example").setDefaultLocale("en_GB")
                        .setDefaultTimeZone("Europe/London").setMicrosPerimeter("commercial").build());
    }

    // ======================================================================
    // BODY CONVERSION, MACROS, ANALYTICS
    // ======================================================================

    @Test
    void aBodyConvertedToAtlasDocFormatIsATypedDocument() {
        fake.stub("/wiki/rest/api/contentbody/convert/async/task-3", "{\"representation\":\"atlas_doc_format\","
                + "\"value\":\"{\\\"type\\\":\\\"doc\\\",\\\"version\\\":1,\\\"content\\\":[{\\\"type\\\":\\\"rule\\\"}]}\","
                + "\"renderTaskId\":\"task-3\",\"status\":\"COMPLETED\"}");

        ConvertedBody body = stub.getBodyConversion(GetBodyConversionRequest.newBuilder()
                .setAsyncId("task-3").build()).getConversion().getBody();

        assertThat(body.hasBody()).isFalse();
        assertThat(body.getAdf()).isEqualTo(AdfDocument.newBuilder().setVersion(1)
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_RULE)).build());
    }

    @Test
    void aBodyConversionIsStartedAndRead() throws Exception {
        fake.stub("POST", "/wiki/rest/api/contentbody/convert/async/view", 200,
                "{\"asyncId\":\"task-1\"}");
        fake.stub("/wiki/rest/api/contentbody/convert/async/task-1", "{\"value\":\"<p>Hi</p>\","
                + "\"representation\":\"view\",\"renderTaskId\":\"task-1\",\"status\":\"COMPLETED\","
                + "\"embeddedContent\":[{\"entityId\":77,\"entityType\":\"attachment\","
                + "\"entity\":{\"title\":\"a.png\"}}],"
                + "\"webresource\":{\"keys\":[\"k\"],\"contexts\":[\"c\"],"
                + "\"uris\":{\"all\":[\"https://example.invalid/a.js\"],\"js\":\"https://example.invalid/b.js\"},"
                + "\"tags\":{\"all\":\"<script/>\"},"
                + "\"superbatch\":{\"uris\":{\"css\":[\"https://example.invalid/s.css\"]},"
                + "\"tags\":{\"css\":\"<link/>\"},\"metatags\":\"<meta/>\"}},"
                + "\"mediaToken\":{\"collectionIds\":[\"col\"],\"contentId\":\"501\","
                + "\"expiryDateTime\":\"2026-12-01T10:00:00Z\",\"fileIds\":[\"f1\"],\"token\":\"t\"}}");
        fake.stub("/wiki/rest/api/contentbody/convert/async/task-2",
                "{\"renderTaskId\":\"task-2\",\"status\":\"WORKING\"}");

        String id = stub.startBodyConversion(StartBodyConversionRequest.newBuilder()
                .setInput(BodyConversionInput.newBuilder()
                        .setBody(ContentBody.newBuilder()
                                .setStorage(StorageBody.newBuilder().setValue("<p>Hi</p>")))
                        .setTo(BodyFormat.BODY_FORMAT_RENDERED_XHTML)
                        .addExpand(ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_EMBEDDED_CONTENT)
                        .addExpand(ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_SUPERBATCH_URIS_CSS)
                        .addExpand(ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_TAGS_ALL)
                        .setSpaceKeyContext("DOCS").setContentIdContext("501").setAllowCache(true)
                        .setEmbeddedContentRender(
                                EmbeddedContentRender.EMBEDDED_CONTENT_RENDER_VERSION_AT_SAVE))
                .build()).getAsyncId();
        assertThat(id).isEqualTo("task-1");
        RecordedRequest start = fake.lastTo("POST", "/wiki/rest/api/contentbody/convert/async/view");
        assertThat(start.params()).containsOnly(
                Map.entry("expand", "embeddedContent,webresource.superbatch.uris.css,"
                        + "webresource.tags.all"),
                Map.entry("spaceKeyContext", "DOCS"), Map.entry("contentIdContext", "501"),
                Map.entry("allowCache", "true"),
                Map.entry("embeddedContentRender", "version-at-save"));
        assertThat(JSON.readTree(start.body())).isEqualTo(JSON.readTree(
                "{\"representation\":\"storage\",\"value\":\"<p>Hi</p>\"}"));

        BodyConversion done = stub.getBodyConversion(GetBodyConversionRequest.newBuilder()
                .setAsyncId("task-1").build()).getConversion();
        assertThat(done.getAsyncId()).isEqualTo("task-1");
        assertThat(done.getStatus()).isEqualTo(BodyConversionStatus.BODY_CONVERSION_STATUS_COMPLETED);
        ConvertedBody body = done.getBody();
        assertThat(body.getBody()).isEqualTo(BodyType.newBuilder()
                .setFormat(BodyFormat.BODY_FORMAT_RENDERED_XHTML).setValue("<p>Hi</p>").build());
        assertThat(body.getEmbeddedContent(0).getEntityId()).isEqualTo(77L);
        assertThat(body.getEmbeddedContent(0).getEntity().getObjectValue().getEntries(0).getKey())
                .isEqualTo("title");
        assertThat(body.getWebResources().getKeysList()).containsExactly("k");
        assertThat(body.getWebResources().getUris().getAllList())
                .containsExactly("https://example.invalid/a.js");
        assertThat(body.getWebResources().getUris().getJsList())
                .containsExactly("https://example.invalid/b.js");
        assertThat(body.getWebResources().getTags().getAll()).isEqualTo("<script/>");
        assertThat(body.getWebResources().getSuperbatch().getUris().getCssList())
                .containsExactly("https://example.invalid/s.css");
        assertThat(body.getWebResources().getSuperbatch().getMetatags()).isEqualTo("<meta/>");
        assertThat(body.getMediaToken()).isEqualTo(MediaToken.newBuilder().addCollectionIds("col")
                .setContentId("501").setExpiresAt(Timestamp.newBuilder().setSeconds(1796119200L)).addFileIds("f1")
                .setToken("t").build());

        BodyConversion working = stub.getBodyConversion(GetBodyConversionRequest.newBuilder()
                .setAsyncId("task-2").build()).getConversion();
        assertThat(working.getStatus()).isEqualTo(BodyConversionStatus.BODY_CONVERSION_STATUS_WORKING);
        assertThat(working.hasBody()).isFalse();

        fake.clearRequests();
        assertInvalid(() -> stub.startBodyConversion(StartBodyConversionRequest.newBuilder()
                .setInput(BodyConversionInput.newBuilder()
                        .setTo(BodyFormat.BODY_FORMAT_RENDERED_XHTML)).build()));
        assertInvalid(() -> stub.startBodyConversion(StartBodyConversionRequest.newBuilder()
                .setInput(BodyConversionInput.newBuilder().setEditor("<p/>")).build()));
        assertInvalid(() -> stub.getBodyConversion(GetBodyConversionRequest.getDefaultInstance()));
        assertInvalid(() -> stub.startBodyConversion(StartBodyConversionRequest.newBuilder()
                .setInput(BodyConversionInput.newBuilder()
                        .setBody(ContentBody.newBuilder()
                                .setWiki(WikiBody.newBuilder().setValue("h1. Hi")))
                        .setTo(BodyFormat.BODY_FORMAT_STORAGE_XHTML)).build()));
        assertThat(fake.requests()).isEmpty();

        fake.stub("/wiki/rest/api/contentbody/convert/async/task-3", "{\"value\":\"<p>Hi</p>\","
                + "\"representation\":\"editor2\",\"renderTaskId\":\"task-3\","
                + "\"status\":\"COMPLETED\"}");
        assertThatThrownBy(() -> stub.getBodyConversion(GetBodyConversionRequest.newBuilder()
                .setAsyncId("task-3").build())).isInstanceOfSatisfying(
                        StatusRuntimeException.class, e -> assertThat(e.getStatus().getCode())
                                .isEqualTo(Status.Code.INTERNAL));
    }

    @Test
    void bodyConversionsAreStartedAndReadInBulk() throws Exception {
        String route = "/wiki/rest/api/contentbody/convert/async/bulk/tasks";
        fake.stub("POST", route, 200, "[{\"asyncId\":\"task-1\"},{\"asyncId\":\"task-2\"}]");
        fake.stub(route, "[{\"value\":\"<p>Hi</p>\",\"representation\":\"storage\","
                + "\"renderTaskId\":\"task-1\",\"status\":\"COMPLETED\"},"
                + "{\"renderTaskId\":\"task-2\",\"status\":\"FAILED\",\"error\":\"no such space\"}]");

        List<String> ids = stub.startBodyConversions(StartBodyConversionsRequest.newBuilder()
                .addInputs(BodyConversionInput.newBuilder().setEditor("<p>Hi</p>")
                        .setTo(BodyFormat.BODY_FORMAT_STORAGE_XHTML))
                .addInputs(BodyConversionInput.newBuilder()
                        .setBody(ContentBody.newBuilder()
                                .setStorage(StorageBody.newBuilder().setValue("<p>Yo</p>")))
                        .setTo(BodyFormat.BODY_FORMAT_EXPORT_XHTML).setSpaceKeyContext("DOCS")
                        .addExpand(ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_MEDIA_TOKEN))
                .build()).getAsyncIdsList();
        assertThat(ids).containsExactly("task-1", "task-2");
        assertThat(JSON.readTree(fake.lastTo("POST", route).body())).isEqualTo(JSON.readTree(
                "{\"conversionInputs\":[{\"to\":\"storage\","
                        + "\"body\":{\"representation\":\"editor\",\"value\":\"<p>Hi</p>\"}},"
                        + "{\"to\":\"export_view\",\"spaceKeyContext\":\"DOCS\","
                        + "\"expand\":\"mediaToken\","
                        + "\"body\":{\"representation\":\"storage\",\"value\":\"<p>Yo</p>\"}}]}"));

        List<BodyConversion> read = stub.batchGetBodyConversions(BatchGetBodyConversionsRequest
                .newBuilder().addAllAsyncIds(ids).build()).getConversionsList();
        assertThat(read).hasSize(2);
        assertThat(read.get(0).getBody().getBody().getValue()).isEqualTo("<p>Hi</p>");
        assertThat(read.get(1).getStatus()).isEqualTo(BodyConversionStatus.BODY_CONVERSION_STATUS_FAILED);
        assertThat(read.get(1).getError()).isEqualTo("no such space");
        assertThat(fake.lastTo(route).query()).isEqualTo("ids=task-1&ids=task-2");

        fake.clearRequests();
        assertInvalid(() -> stub.startBodyConversions(StartBodyConversionsRequest
                .getDefaultInstance()));
        StartBodyConversionsRequest.Builder eleven = StartBodyConversionsRequest.newBuilder();
        for (int i = 0; i < 11; i++) {
            eleven.addInputs(BodyConversionInput.newBuilder().setEditor("<p/>")
                    .setTo(BodyFormat.BODY_FORMAT_STORAGE_XHTML));
        }
        assertInvalid(() -> stub.startBodyConversions(eleven.build()));
        assertInvalid(() -> stub.batchGetBodyConversions(BatchGetBodyConversionsRequest
                .getDefaultInstance()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aMacroIsReadAndItsBodyConverted() {
        String macro = "/wiki/rest/api/content/501/history/0/macro/id/m-1";
        fake.stub(macro, "{\"name\":\"info\",\"body\":\"<p>Note</p>\","
                + "\"parameters\":{\"title\":{\"value\":\"Heads up\"}},\"_links\":{}}");
        fake.stub(macro + "/convert/view",
                "{\"value\":\"<div>Note</div>\",\"representation\":\"view\"}");
        fake.stub(macro + "/convert/async/export_view", "{\"asyncId\":\"task-9\"}");

        MacroInstance read = stub.getMacroBody(GetMacroBodyRequest.newBuilder().setContentId("501")
                .setMacroId("m-1").build()).getMacro();
        assertThat(read.getName()).isEqualTo("info");
        assertThat(read.getBody()).isEqualTo("<p>Note</p>");
        assertThat(read.getParameters().getEntries(0).getKey()).isEqualTo("title");
        assertThat(read.getParameters().getEntries(0).getValue().getObjectValue().getEntries(0)
                .getValue().getStringValue()).isEqualTo("Heads up");

        ConvertedBody converted = stub.convertMacroBody(ConvertMacroBodyRequest.newBuilder()
                .setContentId("501").setMacroId("m-1").setTo(BodyFormat.BODY_FORMAT_RENDERED_XHTML)
                .setSpaceKeyContext("DOCS")
                .setEmbeddedContentRender(EmbeddedContentRender.EMBEDDED_CONTENT_RENDER_CURRENT)
                .build()).getBody();
        assertThat(converted.getBody().getValue()).isEqualTo("<div>Note</div>");
        assertThat(fake.lastTo(macro + "/convert/view").params()).containsOnly(
                Map.entry("spaceKeyContext", "DOCS"), Map.entry("embeddedContentRender", "current"));

        assertThat(stub.startMacroBodyConversion(StartMacroBodyConversionRequest.newBuilder()
                .setContentId("501").setMacroId("m-1").setTo(BodyFormat.BODY_FORMAT_EXPORT_XHTML)
                .setAllowCache(true).build()).getAsyncId()).isEqualTo("task-9");
        assertThat(fake.lastTo(macro + "/convert/async/export_view").params())
                .containsOnly(Map.entry("allowCache", "true"));

        fake.clearRequests();
        assertInvalid(() -> stub.getMacroBody(GetMacroBodyRequest.newBuilder().setContentId("501")
                .build()));
        assertInvalid(() -> stub.getMacroBody(GetMacroBodyRequest.newBuilder().setContentId("501")
                .setMacroId("m-1").setVersion(-1).build()));
        assertInvalid(() -> stub.convertMacroBody(ConvertMacroBodyRequest.newBuilder()
                .setContentId("501").setMacroId("m-1").build()));
        assertInvalid(() -> stub.startMacroBodyConversion(StartMacroBodyConversionRequest.newBuilder()
                .setContentId("501").setMacroId("m-1").setTo(BodyFormat.BODY_FORMAT_STORAGE_XHTML)
                .build()));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void viewsAndViewersAreCounted() {
        fake.stub("/wiki/rest/api/analytics/content/501/views", "{\"id\":501,\"count\":42}");
        fake.stub("/wiki/rest/api/analytics/content/501/viewers", "{\"id\":501,\"count\":7}");
        fake.stub("/wiki/rest/api/analytics/content/502/views", "{\"id\":502}");

        GetContentViewsResponse views = stub.getContentViews(GetContentViewsRequest.newBuilder()
                .setContentId("501").build());
        assertThat(views.getContentId()).isEqualTo("501");
        assertThat(views.getCount()).isEqualTo(42L);
        assertThat(fake.lastTo("/wiki/rest/api/analytics/content/501/views").params()).isEmpty();
        assertThat(stub.getContentViewers(GetContentViewersRequest.newBuilder().setContentId("501")
                .setFromDate(Timestamp.newBuilder().setSeconds(1796119200L)).build()).getCount())
                .isEqualTo(7L);
        assertThat(fake.lastTo("/wiki/rest/api/analytics/content/501/viewers").params())
                .containsOnly(Map.entry("fromDate", "2026-12-01T10:00:00Z"));

        assertThatThrownBy(() -> stub.getContentViews(GetContentViewsRequest.newBuilder()
                .setContentId("502").build())).isInstanceOf(StatusRuntimeException.class);
        fake.clearRequests();
        assertInvalid(() -> stub.getContentViews(GetContentViewsRequest.getDefaultInstance()));
        assertThat(fake.requests()).isEmpty();
    }

    private static <T> List<T> drain(Iterator<T> stream) {
        List<T> all = new ArrayList<>();
        stream.forEachRemaining(all::add);
        return all;
    }

    private static void assertInvalid(Runnable call) {
        assertThatThrownBy(call::run).isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                assertThat(e.getStatus().getCode()).as(e.getMessage())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT));
    }
}
