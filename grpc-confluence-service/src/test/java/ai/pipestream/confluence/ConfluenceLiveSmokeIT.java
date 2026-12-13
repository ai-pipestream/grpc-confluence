package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.DiscoverOptions;
import ai.pipestream.confluence.v1.GetPageRequest;
import ai.pipestream.confluence.v1.ListAttachmentsRequest;
import ai.pipestream.confluence.v1.ListAttachmentsResponse;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceDescriptionFormat;
import ai.pipestream.confluence.v1.StreamSpacesRequest;
import ai.pipestream.confluence.v1.StreamSpacesResponse;
import ai.pipestream.integration.catalog.AesGcmSeal;
import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.catalog.LedgerPositions;
import ai.pipestream.integration.ledger.Ledger;
import ai.pipestream.integration.ledger.LedgerWriteGrpcService;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectionStatus;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DiscoverRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.ProbeRequest;
import ai.pipestream.integration.v1.ProbeResponse;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import com.google.protobuf.Any;
import tools.jackson.databind.JsonNode;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.Test;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Cheap read-only probes against the real Confluence workspace. Gated on
 * credentials ({@code CONFLUENCE_EMAIL} + {@code CONFLUENCE_API_TOKEN}, or
 * the {@code CONFLUENCE_USER} / {@code CONFLUENCE_TOKEN} aliases) and
 * excluded from the default {@code test} task; run with
 * {@code ./gradlew :grpc-confluence-service:liveSmokeTest}. Never prints
 * the token. Never runs a full {@code Sync} crawl.
 */
class ConfluenceLiveSmokeIT {

    /** Where the connections of the run send their REST calls; empty = the site. */
    private static final String API_BASE_URL =
            Objects.requireNonNullElse(System.getenv(ConfluenceConnectorConfig.ENV_API_BASE_URL), "");

    private static final String DEFAULT_BASE_URL = "https://pipestreamai.atlassian.net/wiki";
    private static final ConfluenceValidator VALIDATOR = ConfluenceValidator.create();

    private static String credential(String canonical, String alias) {
        String value = System.getenv(canonical);
        if (value == null || value.isBlank()) {
            value = System.getenv(alias);
        }
        return value == null || value.isBlank() ? null : value;
    }

    @Test
    void listSpacesThenHomepageAndAttachments() throws Exception {
        String email = credential(ConfluenceConnectorConfig.ENV_EMAIL,
                ConfluenceConnectorConfig.ENV_EMAIL_ALIAS);
        String token = credential(ConfluenceConnectorConfig.ENV_API_TOKEN,
                ConfluenceConnectorConfig.ENV_API_TOKEN_ALIAS);
        assumeTrue(email != null && token != null,
                "no live Confluence credentials in the environment; skipping");
        String baseUrl = System.getenv(ConfluenceConnectorConfig.ENV_BASE_URL);
        if (baseUrl == null || baseUrl.isBlank()) {
            baseUrl = DEFAULT_BASE_URL;
        }

        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(baseUrl)
                .apiBaseUrl(System.getenv(ConfluenceConnectorConfig.ENV_API_BASE_URL))
                .email(email)
                .apiToken(token)
                .pageSize(10)
                .build();
        ConfluenceGrpcService service = new ConfluenceGrpcService(config,
                new ConfluenceClient(config), ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES);
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name)
                .executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(service)
                .build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        try {
            ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub =
                    ConfluenceServiceGrpc.newBlockingStub(channel);
            List<StreamSpacesResponse> spaces = new ArrayList<>();
            stub.streamSpaces(StreamSpacesRequest.newBuilder().setLimit(1).build())
                    .forEachRemaining(spaces::add);

            assertThat(spaces).hasSize(1);
            Space space = spaces.get(0).getSpace();
            assertThat(space.getId()).isNotBlank();
            assertThat(space.getKey()).isNotBlank();
            assertThat(VALIDATOR.validate(space).violations()).isEmpty();
            System.out.println("[ConfluenceLiveSmokeIT] StreamSpaces limit=1 -> key="
                    + space.getKey() + " name=" + space.getName()
                    + " homepage=" + space.getHomepageId());

            if (space.getHomepageId().isBlank()) {
                return;
            }
            Page page = stub.getPage(GetPageRequest.newBuilder()
                    .setId(space.getHomepageId()).build()).getPage();
            assertThat(page.getId()).isEqualTo(space.getHomepageId());
            assertThat(page.getSpaceId()).isEqualTo(space.getId());
            assertThat(VALIDATOR.validate(page).violations()).isEmpty();

            List<ListAttachmentsResponse> attachments = new ArrayList<>();
            stub.listAttachments(ListAttachmentsRequest.newBuilder()
                    .setPageId(page.getId()).build()).forEachRemaining(attachments::add);
            assertThat(attachments).allSatisfy(row ->
                    assertThat(VALIDATOR.validate(row.getAttachment()).violations()).isEmpty());
            System.out.println("[ConfluenceLiveSmokeIT] homepage " + page.getId()
                    + " attachments=" + attachments.size());

            // Shape probe for include-collaborators / include-webresources:
            // the v2 OpenAPI document declares the flags but no response
            // schema. Prints field names and JSON node types only, never
            // values, so the contract can be typed from a real tenant.
            JsonNode raw = new ConfluenceClient(config).get("/api/v2/pages/" + page.getId(),
                    Map.of("include-collaborators", "true", "include-webresources", "true"));
            for (String field : List.of("collaborators", "webresources", "webResources")) {
                System.out.println("[ConfluenceLiveSmokeIT] shape " + field + " = "
                        + shape(raw.get(field), 0));
            }
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    /**
     * The connector platform's path to the real site: the catalog registers
     * what the connector describes, keeps a connection with the real
     * credentials, and Probe and Discover read the site with the context the
     * catalog resolves. A wrong token is probed once to see the site's answer.
     */
    @Test
    void theCatalogRegistersTheConnectorThenProbesAndDiscoversTheSite() throws Exception {
        String email = credential(ConfluenceConnectorConfig.ENV_EMAIL,
                ConfluenceConnectorConfig.ENV_EMAIL_ALIAS);
        String token = credential(ConfluenceConnectorConfig.ENV_API_TOKEN,
                ConfluenceConnectorConfig.ENV_API_TOKEN_ALIAS);
        assumeTrue(email != null && token != null,
                "no live Confluence credentials in the environment; skipping");
        String configured = System.getenv(ConfluenceConnectorConfig.ENV_BASE_URL);
        String baseUrl = configured == null || configured.isBlank() ? DEFAULT_BASE_URL : configured;

        String prefix = InProcessServerBuilder.generateName() + "-";
        Ledger ledger = new Ledger();
        List<Server> servers = new ArrayList<>();
        List<ManagedChannel> channels = new ArrayList<>();
        try (ConfluenceConnectorGrpcService service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS)) {
            servers.add(InProcessServerBuilder.forName(prefix + "confluence")
                    .executor(Executors.newVirtualThreadPerTaskExecutor())
                    .addService(service).build().start());
            servers.add(InProcessServerBuilder.forName(prefix + "ledger")
                    .executor(Executors.newVirtualThreadPerTaskExecutor())
                    .addService(new LedgerWriteGrpcService(ledger)).build().start());
            ManagedChannel ledgerChannel = InProcessChannelBuilder.forName(prefix + "ledger").build();
            ManagedChannel connectorChannel = InProcessChannelBuilder.forName(prefix + "confluence").build();
            channels.add(ledgerChannel);
            channels.add(connectorChannel);
            byte[] key = new byte[32];
            new SecureRandom().nextBytes(key);
            try (Catalog catalog = Catalog.builder()
                    .seal(AesGcmSeal.fromBase64(Base64.getEncoder().encodeToString(key)))
                    .ledger(LedgerPositions.over(ledgerChannel))
                    .endpoints(target -> InProcessChannelBuilder.forName(prefix + target).build())
                    .build()) {
                ConnectorRegistration registration = catalog.registerConnector(
                        RegisterConnectorRequest.newBuilder().setEndpoint("confluence").build()).getRegistration();
                assertThat(registration.getSchemaFingerprint()).isNotEmpty();
                System.out.println("[ConfluenceLiveSmokeIT] catalog registered connector "
                        + registration.getConnector().getConnectorId() + " with "
                        + registration.getConnector().getKindsCount() + " kinds, "
                        + registration.getConnector().getTypes().getFileCount() + " proto files");

                ConnectorSettings settings = ConnectorSettings.newBuilder()
                        .setBaseUrl(baseUrl).setApiBaseUrl(API_BASE_URL).setEmail(email).setPageSize(10).build();
                String id = catalog.createConnection(CreateConnectionRequest.newBuilder()
                        .setConnection(Connection.newBuilder()
                                .setConnectorId(registration.getConnector().getConnectorId())
                                .setDisplayName("live smoke")
                                .setSettings(Any.pack(settings))
                                .setSecrets(Any.pack(ConnectorSecrets.newBuilder().setApiToken(token).build())))
                        .build()).getConnection().getConnectionId();
                ConnectorServiceGrpc.ConnectorServiceBlockingStub connector =
                        ConnectorServiceGrpc.newBlockingStub(connectorChannel);

                ProbeResponse probe = connector.probe(ProbeRequest.newBuilder()
                        .setConnection(catalog.context(id)).setLimit(3).build());
                assertThat(probe.getErrorMessage()).isEmpty();
                assertThat(probe.getOk()).isTrue();
                assertThat(probe.getIdentity()).isNotBlank();
                assertThat(probe.getEvidenceList()).isNotEmpty().allSatisfy(ref -> {
                    assertThat(ref.getConnectorId()).isEqualTo("confluence");
                    assertThat(ref.getConnectionId()).isEqualTo(id);
                    assertThat(ref.getKind()).isEqualTo("space");
                    assertThat(ref.getNativeId()).isNotBlank();
                });
                assertThat(catalog.recordProbe(id, probe.getErrorMessage()).getStatus())
                        .isEqualTo(ConnectionStatus.CONNECTION_STATUS_READY);
                System.out.println("[ConfluenceLiveSmokeIT] Probe ok, identity present, evidence="
                        + probe.getEvidenceCount());

                List<Entity> entities = new ArrayList<>();
                connector.discover(DiscoverRequest.newBuilder().setConnection(catalog.context(id)).setLimit(3).build())
                        .forEachRemaining(response -> entities.add(response.getEntity()));
                assertThat(entities).extracting(Entity::getRef).containsExactlyElementsOf(probe.getEvidenceList());
                for (Entity entity : entities) {
                    Space space = entity.getPayload().unpack(Space.class);
                    assertThat(space.getId()).isEqualTo(entity.getRef().getNativeId());
                    assertThat(entity.getTitle()).isEqualTo(space.getName());
                    assertThat(entity.getSourceUri()).startsWith(baseUrl);
                    assertThat(entity.hasObservedAt()).isTrue();
                    assertThat(VALIDATOR.validate(space).violations()).isEmpty();
                }
                System.out.println("[ConfluenceLiveSmokeIT] Discover limit=3 -> " + entities.size() + " spaces");

                List<Entity> named = new ArrayList<>();
                String firstKey = entities.getFirst().getPayload().unpack(Space.class).getKey();
                connector.discover(DiscoverRequest.newBuilder().setConnection(catalog.context(id))
                        .setOptions(Any.pack(DiscoverOptions.newBuilder().addSpaceKeys(firstKey)
                                .setDescriptionFormat(SpaceDescriptionFormat.SPACE_DESCRIPTION_FORMAT_PLAIN)
                                .setIncludeIcon(true).build())).build())
                        .forEachRemaining(response -> named.add(response.getEntity()));
                assertThat(named).extracting(Entity::getRef).containsExactly(entities.getFirst().getRef());
                System.out.println("[ConfluenceLiveSmokeIT] Discover by key -> 1 space");

                String wrong = "not-the-token";
                ProbeResponse refused = connector.probe(ProbeRequest.newBuilder()
                        .setConnection(catalog.context(id).toBuilder()
                                .setSecrets(Any.pack(ConnectorSecrets.newBuilder().setApiToken(wrong).build())))
                        .build());
                assertThat(refused.getOk()).isFalse();
                assertThat(refused.getErrorMessage()).isNotEmpty().doesNotContain(wrong).doesNotContain(token);
                assertThat(refused.getEvidenceList()).isEmpty();
                assertThat(catalog.recordProbe(id, refused.getErrorMessage()).getStatus())
                        .isEqualTo(ConnectionStatus.CONNECTION_STATUS_ERROR);
                System.out.println("[ConfluenceLiveSmokeIT] Probe with a wrong token -> ok=false: "
                        + refused.getErrorMessage().lines().findFirst().orElse(""));
            }
        } finally {
            channels.forEach(ManagedChannel::shutdownNow);
            servers.forEach(Server::shutdownNow);
        }
    }

    /** Field names and node types of a JSON tree, with no values. */
    private static String shape(JsonNode node, int depth) {
        if (node == null || node.isMissingNode()) {
            return "<absent>";
        }
        if (depth > 4) {
            return "...";
        }
        if (node.isObject()) {
            StringBuilder out = new StringBuilder("{");
            node.properties().forEach(e -> out.append(e.getKey()).append(':')
                    .append(shape(e.getValue(), depth + 1)).append(", "));
            return out.append('}').toString();
        }
        if (node.isArray()) {
            return "[" + node.size() + "x " + (node.isEmpty() ? "?" : shape(node.get(0), depth + 1)) + "]";
        }
        return node.getNodeType().name().toLowerCase(java.util.Locale.ROOT);
    }
}
