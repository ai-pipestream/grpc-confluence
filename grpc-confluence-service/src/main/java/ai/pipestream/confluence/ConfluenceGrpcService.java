package ai.pipestream.confluence;

import ai.pipestream.sync.v1.AclCompleteness;
import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import ai.pipestream.sync.v1.Connection;
import ai.pipestream.sync.v1.ConnectionKind;
import ai.pipestream.sync.v1.ConnectionOutput;
import ai.pipestream.sync.v1.ConnectionServiceGrpc;
import ai.pipestream.sync.v1.GetConnectionRequest;
import ai.pipestream.sync.v1.GetSettingsRequest;
import ai.pipestream.sync.v1.RecordProbeRequest;
import tools.jackson.databind.JsonNode;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Message;
import com.google.protobuf.ProtocolMessageEnum;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.ConfluenceRoutes.values;

/**
 * The {@code ConfluenceService} gRPC facade: one thin method per rpc,
 * delegating to the crawler core; the write rpcs live in
 * {@link ConfluenceWriter}. Every handler is plain blocking code; the
 * server runs handlers on virtual threads (see {@link ConfluenceServer}),
 * so REST round-trips park instead of pinning a carrier.
 *
 * <p>Each rpc maps to the Confluence Cloud REST v2 route named on it in
 * {@code confluence_service.proto}. Request filters, sorts, statuses and
 * body formats reach the API with their exact v2 query names and enum wire
 * values; a value the chosen route does not accept is answered with
 * {@code INVALID_ARGUMENT} instead of being dropped. {@code include-*}
 * expansions the route does not offer are ignored, as
 * {@code ContentIncludes} documents.</p>
 *
 * <p>Outgoing domain messages are checked by {@link ConfluenceValidator}
 * before they leave the process: the same identity, numeric-floor, and
 * cross-field rules the original proto options encoded.</p>
 */
public final class ConfluenceGrpcService
        implements ConfluenceServiceGrpc.AsyncService, io.grpc.BindableService, AutoCloseable {

    /**
     * The service definition, with every server-streaming rpc behind
     * {@link FlowControlInterceptor} (isReady-aware sends that stop on
     * cancellation).
     *
     * @return the bound service
     */
    @Override
    public io.grpc.ServerServiceDefinition bindService() {
        return io.grpc.ServerInterceptors.intercept(ConfluenceServiceGrpc.bindService(this),
                new FlowControlInterceptor());
    }


    /** Default inline byte cap: 0, meaning no cap. Set a positive value to enforce one. */
    public static final long DEFAULT_ATTACHMENT_MAX_BYTES = 0L;

    /**
     * The server implementation's default size of one {@code DownloadAttachment}
     * data message when the request leaves {@code chunk_bytes} at 0: 1 MiB.
     * This is gRPC framing chosen by this server, not a contract constant;
     * override it with the constructor that takes {@code downloadChunkBytes}.
     */
    public static final int DEFAULT_DOWNLOAD_CHUNK_BYTES = 1024 * 1024;

    /** The largest message a gRPC client accepts unless its channel is configured otherwise. */
    private static final int GRPC_DEFAULT_MAX_MESSAGE_BYTES = 4 * 1024 * 1024;

    /**
     * The default ceiling on the bytes of one download data message, which a
     * larger {@code chunk_bytes} is lowered to: the most bytes whose message
     * fits in the 4 MiB a gRPC client accepts by default. Override it with
     * the constructor that takes {@code downloadMaxChunkBytes}.
     */
    public static final int DEFAULT_DOWNLOAD_MAX_CHUNK_BYTES = GRPC_DEFAULT_MAX_MESSAGE_BYTES
            - CodedOutputStream.computeTagSize(DownloadAttachmentResponse.DATA_FIELD_NUMBER)
            - CodedOutputStream.computeUInt32SizeNoTag(GRPC_DEFAULT_MAX_MESSAGE_BYTES);

    /** The largest serialised message protobuf can hold, which bounds one unary reply. */
    private static final long MAX_MESSAGE_BYTES = Integer.MAX_VALUE;

    /** {@code POST /users-bulk} accepts at most this many account ids per call. */
    static final int USERS_BULK_MAX_IDS = 250;
    /** {@code POST /content/convert-ids-to-types} accepts at most this many ids per call. */
    static final int CONVERT_IDS_MAX_IDS = 100;
    /** {@code POST /contentbody/convert/async/bulk/tasks} accepts at most this many bodies per call. */
    static final int BULK_CONVERSION_MAX_INPUTS = 10;
    /** {@code GET /contentbody/convert/async/bulk/tasks} answers at most this many tasks per call. */
    static final int BULK_CONVERSION_MAX_RESULTS = 50;
    /** {@code POST /user/access/check-access-by-email} accepts at most this many emails per call. */
    static final int CHECK_ACCESS_MAX_EMAILS = 100;
    /** The largest {@code limit} any v2 list route accepts. */
    static final int MAX_LIMIT = 250;
    /** The most operations one {@code Mutate} call runs at a time. */
    static final int MUTATE_CONCURRENCY = 8;

    private static final ConfluenceValidator VALIDATOR = ConfluenceValidator.create();
    private static final tools.jackson.databind.ObjectMapper JSON =
            new tools.jackson.databind.ObjectMapper();

    private static final Set<String> PAGE_INCLUDES = Set.of("include-labels",
            "include-properties", "include-operations", "include-likes", "include-versions",
            "include-favorited-by-current-user-status", "include-webresources",
            "include-collaborators", "include-direct-children");
    private static final Set<String> BLOG_POST_INCLUDES = Set.of("include-labels",
            "include-properties", "include-operations", "include-likes", "include-versions",
            "include-favorited-by-current-user-status", "include-webresources",
            "include-collaborators");
    /** {@code GET /attachments/{id}} and {@code GET /custom-content/{id}}. */
    private static final Set<String> ATTACHMENT_INCLUDES = Set.of("include-labels",
            "include-properties", "include-operations", "include-versions",
            "include-collaborators");
    private static final Set<String> COMMENT_INCLUDES = Set.of("include-properties",
            "include-operations", "include-likes", "include-versions");
    /** Whiteboards, databases, folders and Smart Links. */
    private static final Set<String> TREE_INCLUDES = Set.of("include-collaborators",
            "include-direct-children", "include-operations", "include-properties");

    private final ConfluenceConnectorConfig config;
    private final ConfluenceClient client;
    private final ConfluenceMapper mapper;
    private final long attachmentMaxBytes;
    private final int downloadChunkBytes;
    private final int downloadMaxChunkBytes;
    private final ChangeSink downstream;
    private final ConnectionServiceGrpc.ConnectionServiceBlockingStub connections;
    private final SyncTableChangeSink ledgerSink;
    /** The request budget of each catalog connection's client, and the crawl worker limit. */
    private final ConfluenceLimits limits;
    /** The client of each catalog connection, by connection id. */
    private final Map<String, CatalogClient> catalogClients =
            new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.atomic.AtomicInteger catalogClientsBuilt =
            new java.util.concurrent.atomic.AtomicInteger();
    private final java.util.concurrent.atomic.AtomicInteger httpClientsBuilt =
            new java.util.concurrent.atomic.AtomicInteger();
    /** The catalog's row of each catalog connection, kept for {@link ConfluenceLimits#catalogCache()}. */
    private final Map<String, CatalogRow> catalogRows =
            new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.atomic.AtomicInteger catalogReads =
            new java.util.concurrent.atomic.AtomicInteger();
    /** Time source of the catalog cache. */
    private volatile java.time.Clock clock = java.time.Clock.systemUTC();
    /** The HTTP client of every catalog connection and inline probe; built on first use. */
    private java.net.http.HttpClient catalogHttp;
    private boolean closed;

    /**
     * Creates a service with no downstream {@link ChangeSink}.
     *
     * @param config connector config
     * @param client the authorized REST client
     * @param attachmentMaxBytes inline attachment byte cap; 0 or less means no cap
     */
    public ConfluenceGrpcService(ConfluenceConnectorConfig config, ConfluenceClient client,
            long attachmentMaxBytes) {
        this(config, client, attachmentMaxBytes, null);
    }

    /**
     * Creates a service. When {@code downstream} is non-null, {@code Sync} also
     * fans out to that sink.
     *
     * @param config connector config
     * @param client the authorized REST client
     * @param attachmentMaxBytes inline attachment byte cap; 0 or less means no cap
     * @param downstream optional extra sink for {@code Sync} emissions; {@code null} for none
     */
    public ConfluenceGrpcService(ConfluenceConnectorConfig config, ConfluenceClient client,
            long attachmentMaxBytes, ChangeSink downstream) {
        this(config, client, attachmentMaxBytes, downstream, null, null);
    }

    /**
     * Creates a service that can resolve catalog connections over
     * {@code ConnectionService}. The default {@code config}/{@code client}
     * are used when {@code connection_id} is empty.
     *
     * @param config process-default connector config; {@code null} when only
     *        catalog connections are used
     * @param client process-default REST client; {@code null} when {@code config} is
     * @param attachmentMaxBytes inline attachment byte cap; 0 or less means no cap
     * @param downstream optional extra sink for {@code Sync}
     * @param connections generated {@code ConnectionService} stub; {@code null}
     *        when the catalog is not configured
     * @param ledgerSink optional ledger sink so {@code Sync} can stamp
     *        {@code connection_id}; {@code null} if the ledger is not wired
     */
    public ConfluenceGrpcService(ConfluenceConnectorConfig config, ConfluenceClient client,
            long attachmentMaxBytes, ChangeSink downstream,
            ConnectionServiceGrpc.ConnectionServiceBlockingStub connections,
            SyncTableChangeSink ledgerSink) {
        this(config, client, attachmentMaxBytes, downstream, connections, ledgerSink,
                DEFAULT_DOWNLOAD_CHUNK_BYTES);
    }

    /**
     * Creates a service with an explicit {@code DownloadAttachment} chunk
     * default (the size of one data message when the request sets
     * {@code chunk_bytes = 0}).
     *
     * @param config process-default connector config; {@code null} when only
     *        catalog connections are used
     * @param client process-default REST client; {@code null} when {@code config} is
     * @param attachmentMaxBytes inline attachment byte cap; 0 means no cap, never negative
     * @param downstream optional extra sink for {@code Sync}
     * @param connections generated {@code ConnectionService} stub; {@code null}
     *        when the catalog is not configured
     * @param ledgerSink optional ledger sink so {@code Sync} can stamp
     *        {@code connection_id}; {@code null} if the ledger is not wired
     * @param downloadChunkBytes server default bytes per download message; must be positive
     */
    public ConfluenceGrpcService(ConfluenceConnectorConfig config, ConfluenceClient client,
            long attachmentMaxBytes, ChangeSink downstream,
            ConnectionServiceGrpc.ConnectionServiceBlockingStub connections,
            SyncTableChangeSink ledgerSink, int downloadChunkBytes) {
        this(config, client, attachmentMaxBytes, downstream, connections, ledgerSink,
                downloadChunkBytes, DEFAULT_DOWNLOAD_MAX_CHUNK_BYTES,
                ConfluenceLimits.fromEnvironment(System.getenv()));
    }

    /**
     * Creates a service with an explicit {@code DownloadAttachment} chunk
     * default and chunk ceiling.
     *
     * @param config process-default connector config; {@code null} when only
     *        catalog connections are used
     * @param client process-default REST client; {@code null} when {@code config} is
     * @param attachmentMaxBytes inline attachment byte cap; 0 means no cap, never negative
     * @param downstream optional extra sink for {@code Sync}
     * @param connections generated {@code ConnectionService} stub; {@code null}
     *        when the catalog is not configured
     * @param ledgerSink optional ledger sink so {@code Sync} can stamp
     *        {@code connection_id}; {@code null} if the ledger is not wired
     * @param downloadChunkBytes server default bytes per download message; must be positive
     * @param downloadMaxChunkBytes the most bytes per download message, which a larger
     *        {@code chunk_bytes} or default is lowered to; must be positive
     */
    public ConfluenceGrpcService(ConfluenceConnectorConfig config, ConfluenceClient client,
            long attachmentMaxBytes, ChangeSink downstream,
            ConnectionServiceGrpc.ConnectionServiceBlockingStub connections,
            SyncTableChangeSink ledgerSink, int downloadChunkBytes, int downloadMaxChunkBytes) {
        this(config, client, attachmentMaxBytes, downstream, connections, ledgerSink,
                downloadChunkBytes, downloadMaxChunkBytes,
                ConfluenceLimits.fromEnvironment(System.getenv()));
    }

    /**
     * Creates a service with an explicit request budget for the clients of
     * catalog connections and an explicit crawl worker limit.
     *
     * @param config process-default connector config; {@code null} when only
     *        catalog connections are used
     * @param client process-default REST client; {@code null} when {@code config} is
     * @param attachmentMaxBytes inline attachment byte cap; 0 means no cap, never negative
     * @param downstream optional extra sink for {@code Sync}
     * @param connections generated {@code ConnectionService} stub; {@code null}
     *        when the catalog is not configured
     * @param ledgerSink optional ledger sink so {@code Sync} can stamp
     *        {@code connection_id}; {@code null} if the ledger is not wired
     * @param downloadChunkBytes server default bytes per download message; must be positive
     * @param limits the request budget each catalog connection's client keeps
     *        to, and the crawl worker limit of every {@code Sync}
     */
    public ConfluenceGrpcService(ConfluenceConnectorConfig config, ConfluenceClient client,
            long attachmentMaxBytes, ChangeSink downstream,
            ConnectionServiceGrpc.ConnectionServiceBlockingStub connections,
            SyncTableChangeSink ledgerSink, int downloadChunkBytes, ConfluenceLimits limits) {
        this(config, client, attachmentMaxBytes, downstream, connections, ledgerSink,
                downloadChunkBytes, DEFAULT_DOWNLOAD_MAX_CHUNK_BYTES, limits);
    }

    /**
     * Creates a service with an explicit {@code DownloadAttachment} chunk
     * default and chunk ceiling, an explicit request budget for the clients
     * of catalog connections and an explicit crawl worker limit.
     *
     * @param config process-default connector config; {@code null} when only
     *        catalog connections are used
     * @param client process-default REST client; {@code null} when {@code config} is
     * @param attachmentMaxBytes inline attachment byte cap; 0 means no cap, never negative
     * @param downstream optional extra sink for {@code Sync}
     * @param connections generated {@code ConnectionService} stub; {@code null}
     *        when the catalog is not configured
     * @param ledgerSink optional ledger sink so {@code Sync} can stamp
     *        {@code connection_id}; {@code null} if the ledger is not wired
     * @param downloadChunkBytes server default bytes per download message; must be positive
     * @param downloadMaxChunkBytes the most bytes per download message, which a larger
     *        {@code chunk_bytes} or default is lowered to; must be positive
     * @param limits the request budget each catalog connection's client keeps
     *        to, and the crawl worker limit of every {@code Sync}
     */
    public ConfluenceGrpcService(ConfluenceConnectorConfig config, ConfluenceClient client,
            long attachmentMaxBytes, ChangeSink downstream,
            ConnectionServiceGrpc.ConnectionServiceBlockingStub connections,
            SyncTableChangeSink ledgerSink, int downloadChunkBytes, int downloadMaxChunkBytes,
            ConfluenceLimits limits) {
        if (config == null && connections == null) {
            throw new IllegalArgumentException("config or ConnectionService stub is required");
        }
        this.config = config;
        this.client = client;
        this.mapper = config == null ? null : new ConfluenceMapper(config.baseUrl());
        if (attachmentMaxBytes < 0) {
            throw new IllegalArgumentException("attachmentMaxBytes must not be negative");
        }
        if (downloadChunkBytes <= 0) {
            throw new IllegalArgumentException("downloadChunkBytes must be positive");
        }
        if (downloadMaxChunkBytes <= 0) {
            throw new IllegalArgumentException("downloadMaxChunkBytes must be positive");
        }
        this.attachmentMaxBytes = attachmentMaxBytes;
        this.downloadChunkBytes = downloadChunkBytes;
        this.downloadMaxChunkBytes = downloadMaxChunkBytes;
        this.downstream = downstream;
        this.connections = connections;
        this.ledgerSink = ledgerSink;
        this.limits = java.util.Objects.requireNonNull(limits, "limits");
    }

    /** Shuts down the HTTP client of the catalog connections, if one was built. */
    @Override
    public synchronized void close() {
        closed = true;
        if (catalogHttp != null) {
            catalogHttp.shutdownNow();
        }
    }

    // ======================================================================
    // SPACES
    // ======================================================================

    /**
     * Serves the deprecated unary rpc for existing callers.
     *
     * @deprecated the contract deprecates {@code ListSpaces}; use {@link #streamSpaces}.
     */
    @Deprecated
    @Override
    public void listSpaces(ListSpacesRequest request,
            StreamObserver<ListSpacesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = spacesQuery(session.config.pageSize(), request.getKeysList(), request.getIdsList(),
                    request.getType(), request.getStatus(), request.getLabelsList(),
                    request.getFavoritedBy(), request.getNotFavoritedBy(), request.getSort(),
                    request.getDescriptionFormat(), request.getIncludeIcon());
            int cap = request.getLimit();
            List<Space> spaces = new ArrayList<>();
            walk(session, "/api/v2/spaces", query.map(), node -> {
                if (cap <= 0 || spaces.size() < cap) {
                    spaces.add(requireValid(session.mapper.toSpace(node)));
                }
            }, cap > 0 ? () -> spaces.size() >= cap : () -> false);
            observer.onNext(ListSpacesResponse.newBuilder().addAllSpaces(spaces).build());
            observer.onCompleted();
        });
    }

    @Override
    public void streamSpaces(StreamSpacesRequest request,
            StreamObserver<StreamSpacesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = spacesQuery(session.config.pageSize(), request.getKeysList(), request.getIdsList(),
                    request.getType(), request.getStatus(), request.getLabelsList(),
                    request.getFavoritedBy(), request.getNotFavoritedBy(), request.getSort(),
                    request.getDescriptionFormat(), request.getIncludeIcon());
            int cap = request.getLimit();
            int[] sent = {0};
            walk(session, "/api/v2/spaces", query.map(), node -> {
                if (cap <= 0 || sent[0] < cap) {
                    observer.onNext(StreamSpacesResponse.newBuilder()
                            .setSpace(requireValid(session.mapper.toSpace(node))).build());
                    sent[0]++;
                }
            }, cap > 0 ? () -> sent[0] >= cap : () -> false);
            observer.onCompleted();
        });
    }

    /** {@code GET /spaces} query shared by ListSpaces, StreamSpaces and the connector's Discover. */
    static Query spacesQuery(int pageSize, List<String> keys, List<String> ids,
            SpaceType type, SpaceStatus status, List<String> labels, String favoritedBy,
            String notFavoritedBy, SortOrder sort, SpaceDescriptionFormat descriptionFormat,
            boolean includeIcon) {
        Query query = new Query()
                .put("limit", String.valueOf(pageSize))
                .list("keys", keys)
                .list("ids", ids)
                .list("labels", labels)
                .put("favorited-by", favoritedBy)
                .put("not-favorited-by", notFavoritedBy)
                .put("sort", ConfluenceRoutes.sort(sort, ConfluenceRoutes.SPACE_SORT, "GET /spaces"))
                .put("description-format", descriptionFormat(descriptionFormat))
                .flag("include-icon", includeIcon);
        if (type != SpaceType.SPACE_TYPE_UNSPECIFIED) {
            query.put("type", apiValue(type, "SPACE_TYPE_"));
        }
        if (status != SpaceStatus.SPACE_STATUS_UNSPECIFIED) {
            query.put("status", apiValue(status, "SPACE_STATUS_"));
        }
        return query;
    }

    private static String descriptionFormat(SpaceDescriptionFormat format) {
        return switch (format) {
            case SPACE_DESCRIPTION_FORMAT_PLAIN -> "plain";
            case SPACE_DESCRIPTION_FORMAT_VIEW -> "view";
            case SPACE_DESCRIPTION_FORMAT_UNSPECIFIED -> null;
            case UNRECOGNIZED -> throw invalid("unknown description format");
        };
    }

    @Override
    public void getSpace(GetSpaceRequest request, StreamObserver<GetSpaceResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String id = request.getId();
            if (id.isBlank()) {
                String key = requireId(request.getKey(), "id or key");
                JsonNode found = session.client.getList("/api/v2/spaces",
                        new Query().put("keys", key).put("limit", "1").map())
                        .path("results").path(0);
                if (!found.isObject() || found.path("id").asString("").isEmpty()) {
                    throw Status.NOT_FOUND.withDescription("no space with key " + key)
                            .asRuntimeException();
                }
                id = found.path("id").asString();
            }
            SpaceIncludes include = request.getInclude();
            Query query = new Query()
                    .put("description-format", descriptionFormat(request.getDescriptionFormat()))
                    .flag("include-icon", include.getIcon())
                    .flag("include-operations", include.getOperations())
                    .flag("include-properties", include.getProperties())
                    .flag("include-permissions", include.getPermissions())
                    .flag("include-role-assignments", include.getRoleAssignments())
                    .flag("include-labels", include.getLabels());
            JsonNode node = session.client.get("/api/v2/spaces/" + id, query.map());
            reply(observer, GetSpaceResponse.newBuilder()
                    .setSpace(requireValid(session.mapper.toSpace(node))).build());
        });
    }

    // ======================================================================
    // PAGES AND BLOG POSTS
    // ======================================================================

    /** Statuses {@code GET /pages/{id}} accepts. */
    private static final Set<String> PAGE_SINGLE_STATUSES =
            values("current", "archived", "trashed", "deleted", "historical", "draft");
    /** Statuses {@code GET /pages} and {@code GET /spaces/{id}/pages} accept. */
    private static final Set<String> PAGE_LIST_STATUSES =
            values("current", "archived", "deleted", "trashed");
    /** Statuses {@code GET /blogposts/{id}} accepts. */
    private static final Set<String> BLOG_POST_SINGLE_STATUSES =
            values("current", "trashed", "deleted", "historical", "draft");
    /** Statuses {@code GET /blogposts} accepts. */
    private static final Set<String> BLOG_POST_LIST_STATUSES =
            values("current", "deleted", "trashed");

    @Override
    public void getPage(GetPageRequest request, StreamObserver<GetPageResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String route = "GET /pages/{id}";
            Query query = singleBodyQuery(request.getBodyFormat(), ConfluenceRoutes.SINGLE_BODY, route)
                    .flag("get-draft", request.getGetDraft())
                    .put("status", ConfluenceRoutes.contentStatuses(request.getStatusesList(),
                            PAGE_SINGLE_STATUSES, route));
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            includes(query, request.getInclude(), PAGE_INCLUDES);
            JsonNode node = requireBodySlots(session.client.get(
                    "/api/v2/pages/" + requireId(request.getId(), "id"), query.map()), route);
            reply(observer, GetPageResponse.newBuilder()
                    .setPage(requireValid(session.mapper.toPage(node))).build());
        });
    }

    @Override
    public void getBlogPost(GetBlogPostRequest request,
            StreamObserver<GetBlogPostResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String route = "GET /blogposts/{id}";
            Query query = singleBodyQuery(request.getBodyFormat(), ConfluenceRoutes.SINGLE_BODY, route)
                    .flag("get-draft", request.getGetDraft())
                    .put("status", ConfluenceRoutes.blogPostStatuses(request.getStatusesList(),
                            BLOG_POST_SINGLE_STATUSES, route));
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            includes(query, request.getInclude(), BLOG_POST_INCLUDES);
            JsonNode node = requireBodySlots(session.client.get(
                    "/api/v2/blogposts/" + requireId(request.getId(), "id"), query.map()), route);
            reply(observer, GetBlogPostResponse.newBuilder()
                    .setBlogPost(requireValid(session.mapper.toBlogPost(node))).build());
        });
    }

    @Override
    public void listPages(ListPagesRequest request, StreamObserver<ListPagesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<String> spaceIds = spaceIds(request.getSpaceId(), request.getSpaceIdsList());
            Query query = limit(session);
            String path;
            String route;
            if (!request.getLabelId().isBlank()) {
                route = "GET /labels/{id}/pages";
                path = "/api/v2/labels/" + request.getLabelId() + "/pages";
                reject(!request.getIdsList().isEmpty(), "ids", route);
                reject(!request.getStatusesList().isEmpty(), "statuses", route);
                reject(!request.getTitle().isEmpty(), "title", route);
                reject(request.getSubtype() != PageSubtype.PAGE_SUBTYPE_UNSPECIFIED, "subtype", route);
                reject(request.getRootOnly(), "root_only", route);
                query.list("space-id", spaceIds);
            } else if (request.getRootOnly()) {
                route = "GET /spaces/{id}/pages";
                path = "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id (root_only)")
                        + "/pages";
                reject(!request.getIdsList().isEmpty(), "ids", route);
                reject(!request.getSpaceIdsList().isEmpty(), "space_ids", route);
                reject(request.getSubtype() != PageSubtype.PAGE_SUBTYPE_UNSPECIFIED, "subtype", route);
                query.put("depth", "root")
                        .put("status", ConfluenceRoutes.contentStatuses(request.getStatusesList(),
                                PAGE_LIST_STATUSES, route))
                        .put("title", request.getTitle());
            } else {
                route = "GET /pages";
                path = "/api/v2/pages";
                query.list("id", request.getIdsList())
                        .list("space-id", spaceIds)
                        .put("status", ConfluenceRoutes.contentStatuses(request.getStatusesList(),
                                PAGE_LIST_STATUSES, route))
                        .put("title", request.getTitle());
                if (request.getSubtype() != PageSubtype.PAGE_SUBTYPE_UNSPECIFIED) {
                    query.put("subtype", apiValue(request.getSubtype(), "PAGE_SUBTYPE_"));
                }
            }
            query.put("sort", ConfluenceRoutes.sort(request.getSort(), ConfluenceRoutes.PAGE_SORT, route));
            listBodyFormat(query, request.getBodyFormat(), ConfluenceRoutes.PRIMARY_BODY, route);
            walk(session, path, query.map(), node -> observer.onNext(ListPagesResponse.newBuilder()
                    .setPage(requireValid(session.mapper.toPage(node))).build()));
            observer.onCompleted();
        });
    }

    @Override
    public void listBlogPosts(ListBlogPostsRequest request,
            StreamObserver<ListBlogPostsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<String> spaceIds = spaceIds(request.getSpaceId(), request.getSpaceIdsList());
            Query query = limit(session).list("space-id", spaceIds);
            String path;
            String route;
            if (!request.getLabelId().isBlank()) {
                route = "GET /labels/{id}/blogposts";
                path = "/api/v2/labels/" + request.getLabelId() + "/blogposts";
                reject(!request.getIdsList().isEmpty(), "ids", route);
                reject(!request.getStatusesList().isEmpty(), "statuses", route);
                reject(!request.getTitle().isEmpty(), "title", route);
            } else {
                route = "GET /blogposts";
                path = "/api/v2/blogposts";
                query.list("id", request.getIdsList())
                        .put("status", ConfluenceRoutes.blogPostStatuses(request.getStatusesList(),
                                BLOG_POST_LIST_STATUSES, route))
                        .put("title", request.getTitle());
            }
            query.put("sort", ConfluenceRoutes.sort(request.getSort(),
                    ConfluenceRoutes.BLOG_POST_SORT, route));
            listBodyFormat(query, request.getBodyFormat(), ConfluenceRoutes.PRIMARY_BODY, route);
            walk(session, path, query.map(), node -> observer.onNext(
                    ListBlogPostsResponse.newBuilder()
                            .setBlogPost(requireValid(session.mapper.toBlogPost(node))).build()));
            observer.onCompleted();
        });
    }

    /** {@code space_id} or {@code space_ids}; both set is ambiguous. */
    private static List<String> spaceIds(String spaceId, List<String> spaceIds) {
        if (spaceId.isBlank()) {
            return spaceIds;
        }
        if (!spaceIds.isEmpty()) {
            throw invalid("set space_id or space_ids, not both");
        }
        return List.of(spaceId);
    }

    // ======================================================================
    // ATTACHMENTS
    // ======================================================================

    /** Statuses the attachment list routes accept. */
    private static final Set<String> ATTACHMENT_STATUSES = values("current", "archived", "trashed");

    @Override
    public void getAttachment(GetAttachmentRequest request,
            StreamObserver<GetAttachmentResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            if (request.getMaxContentBytes() < 0) {
                throw invalid("max_content_bytes must not be negative");
            }
            Query query = new Query();
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            includes(query, request.getInclude(), ATTACHMENT_INCLUDES);
            JsonNode node = session.client.get(
                    "/api/v2/attachments/" + requireId(request.getId(), "id"), query.map());
            Attachment attachment = requireValid(session.mapper.toAttachment(node));
            if (request.getIncludeContent()) {
                // The tighter of the caller's ceiling and the operator's cap; 0 = no cap.
                long cap = tighterCap(request.getMaxContentBytes(), attachmentMaxBytes);
                attachment = requireValid(withContent(session, attachment, cap));
            }
            reply(observer, GetAttachmentResponse.newBuilder().setAttachment(attachment).build());
        });
    }

    @Override
    public void listAttachments(ListAttachmentsRequest request,
            StreamObserver<ListAttachmentsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session);
            String path;
            String route;
            if (!request.getPageId().isBlank()) {
                path = "/api/v2/pages/" + request.getPageId() + "/attachments";
                route = "GET /pages/{id}/attachments";
            } else if (!request.getBlogPostId().isBlank()) {
                path = "/api/v2/blogposts/" + request.getBlogPostId() + "/attachments";
                route = "GET /blogposts/{id}/attachments";
            } else if (!request.getCustomContentId().isBlank()) {
                path = "/api/v2/custom-content/" + request.getCustomContentId() + "/attachments";
                route = "GET /custom-content/{id}/attachments";
            } else if (!request.getLabelId().isBlank()) {
                path = "/api/v2/labels/" + request.getLabelId() + "/attachments";
                route = "GET /labels/{id}/attachments";
            } else {
                path = "/api/v2/attachments";
                route = "GET /attachments";
            }
            if (!route.equals("GET /labels/{id}/attachments")) {
                query.put("status", ConfluenceRoutes.contentStatuses(request.getStatusesList(),
                                ATTACHMENT_STATUSES, route))
                        .put("mediaType", request.getMediaType())
                        .put("filename", request.getFilename());
            } else {
                reject(!request.getStatusesList().isEmpty(), "statuses", route);
                reject(!request.getMediaType().isEmpty(), "media_type", route);
                reject(!request.getFilename().isEmpty(), "filename", route);
            }
            query.put("sort", ConfluenceRoutes.sort(request.getSort(), ConfluenceRoutes.DATED_SORT, route));
            stream(session, path, query, observer, node -> ListAttachmentsResponse.newBuilder()
                    .setAttachment(requireValid(session.mapper.toAttachment(node))).build());
        });
    }

    @Override
    public void downloadAttachment(DownloadAttachmentRequest request,
            StreamObserver<DownloadAttachmentResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            if (request.getMaxBytes() < 0) {
                throw invalid("max_bytes must not be negative");
            }
            if (request.getChunkBytes() < 0) {
                throw invalid("chunk_bytes must not be negative");
            }
            Query query = new Query();
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            JsonNode node = session.client.get(
                    "/api/v2/attachments/" + requireId(request.getId(), "id"), query.map());
            Attachment attachment = requireValid(session.mapper.toAttachment(node));
            long max = request.getMaxBytes();
            if (max > 0 && attachment.getFileSize() > max) {
                throw Status.FAILED_PRECONDITION
                        .withDescription("attachment " + attachment.getId() + " is "
                                + attachment.getFileSize() + " bytes, above the requested max_bytes "
                                + max)
                        .asRuntimeException();
            }
            if (attachment.getDownloadUrl().isBlank()) {
                throw Status.FAILED_PRECONDITION
                        .withDescription("attachment " + attachment.getId() + " has no download link")
                        .asRuntimeException();
            }
            int chunk = chunkBytes(request.getChunkBytes());
            FlowControl<DownloadAttachmentResponse> flow = FlowControl.of(observer);
            if (!flow.send(DownloadAttachmentResponse.newBuilder().setAttachment(attachment).build())) {
                return; // the client cancelled; nothing left to answer
            }
            ConfluenceClient.StreamedBinary binary = session.client.openAttachmentStream(
                    attachment.getDownloadUrl());
            try (java.io.InputStream in = binary.body()) {
                if (max > 0 && binary.contentLength() > max) {
                    throw Status.FAILED_PRECONDITION
                            .withDescription("the download of attachment " + attachment.getId()
                                    + " is " + binary.contentLength()
                                    + " bytes, above the requested max_bytes " + max)
                            .asRuntimeException();
                }
                // The running total is checked too: both declared sizes may be absent or wrong.
                if (!streamChunks(in, chunk, max, "attachment " + attachment.getId(), flow,
                        bytes -> DownloadAttachmentResponse.newBuilder().setData(bytes).build())) {
                    return; // the client cancelled; nothing left to answer
                }
            }
            observer.onCompleted();
        });
    }

    @Override
    public void downloadAttachmentThumbnail(DownloadAttachmentThumbnailRequest request,
            StreamObserver<DownloadAttachmentThumbnailResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String id = requireId(request.getId(), "id");
            long max = request.getMaxBytes();
            if (max < 0) {
                throw invalid("max_bytes must not be negative");
            }
            if (request.getChunkBytes() < 0) {
                throw invalid("chunk_bytes must not be negative");
            }
            if (request.getWidth() < 0 || request.getHeight() < 0) {
                throw invalid("width and height must not be negative");
            }
            Query query = new Query();
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            if (request.getWidth() > 0) {
                query.put("width", String.valueOf(request.getWidth()));
            }
            if (request.getHeight() > 0) {
                query.put("height", String.valueOf(request.getHeight()));
            }
            int chunk = chunkBytes(request.getChunkBytes());
            ConfluenceClient.StreamedBinary binary = session.client.openBinaryStream(
                    "/api/v2/attachments/" + id + "/thumbnail/download", query.map());
            try (java.io.InputStream in = binary.body()) {
                if (max > 0 && binary.contentLength() > max) {
                    throw Status.FAILED_PRECONDITION
                            .withDescription("thumbnail of attachment " + id + " is "
                                    + binary.contentLength() + " bytes, above the requested max_bytes "
                                    + max)
                            .asRuntimeException();
                }
                FlowControl<DownloadAttachmentThumbnailResponse> flow = FlowControl.of(observer);
                if (!flow.send(DownloadAttachmentThumbnailResponse.newBuilder()
                        .setThumbnail(AttachmentThumbnail.newBuilder()
                                .setAttachmentId(id)
                                .setMediaType(binary.contentType())
                                .setSizeBytes(Math.max(0L, binary.contentLength())))
                        .build())) {
                    return;
                }
                if (!streamChunks(in, chunk, max, "thumbnail of attachment " + id, flow,
                        bytes -> DownloadAttachmentThumbnailResponse.newBuilder().setData(bytes).build())) {
                    return; // the client cancelled; nothing left to answer
                }
            }
            observer.onCompleted();
        });
    }

    /** The bytes per download message: the caller's or the default, at most the ceiling. */
    private int chunkBytes(int requested) {
        return Math.min(requested > 0 ? requested : downloadChunkBytes, downloadMaxChunkBytes);
    }

    /**
     * Re-chunks {@code in} onto a flow-controlled stream, enforcing the
     * caller's ceiling ({@code max}, 0 = no cap) on the running total.
     *
     * @return false when the client cancelled
     */
    private static <T> boolean streamChunks(java.io.InputStream in, int chunk, long max,
            String what, FlowControl<T> flow, Function<ByteString, T> wrap)
            throws IOException, InterruptedException {
        byte[] buffer = new byte[chunk];
        long total = 0;
        while (true) {
            int read = in.readNBytes(buffer, 0, chunk);
            if (read <= 0) {
                return true;
            }
            total += read;
            if (max > 0 && total > max) {
                throw Status.FAILED_PRECONDITION
                        .withDescription(what + " exceeded the requested max_bytes " + max)
                        .asRuntimeException();
            }
            if (!flow.send(wrap.apply(ByteString.copyFrom(buffer, 0, read)))) {
                return false;
            }
            if (read < chunk) {
                return true;
            }
        }
    }

    /**
     * A binary download's sender. Readiness is enforced for every stream by
     * {@link FlowControlInterceptor} (the send parks the handler's virtual
     * thread until the transport is ready, so a slow client never makes the
     * server buffer a whole binary); this wrapper turns a cancelled call
     * into a {@code false} answer so the download loop stops quietly.
     */
    private static final class FlowControl<T> {
        private final StreamObserver<T> observer;
        private final io.grpc.Context context = io.grpc.Context.current();

        private FlowControl(StreamObserver<T> observer) {
            this.observer = observer;
        }

        static <T> FlowControl<T> of(StreamObserver<T> observer) {
            return new FlowControl<>(observer);
        }

        /** Sends once the transport is ready; false when the call was cancelled. */
        boolean send(T message) {
            if (context.isCancelled()) {
                return false;
            }
            try {
                observer.onNext(message);
            } catch (io.grpc.StatusRuntimeException e) {
                if (e.getStatus().getCode() == Status.Code.CANCELLED) {
                    return false;
                }
                throw e;
            }
            return true;
        }
    }

    // ======================================================================
    // COMMENTS
    // ======================================================================

    /** Statuses {@code GET /pages/{id}/{footer,inline}-comments} accept. */
    private static final Set<String> PAGE_COMMENT_STATUSES =
            values("current", "archived", "trashed", "deleted", "historical", "draft");
    /** Statuses {@code GET /blogposts/{id}/{footer,inline}-comments} accept. */
    private static final Set<String> BLOG_POST_COMMENT_STATUSES =
            values("current", "deleted", "trashed", "historical", "draft");

    /** One comment route to walk and the kind its comments carry. */
    private record CommentRoute(String path, String route, CommentKind kind) {
    }

    /**
     * Scope resolution follows the request docs: {@code parent_comment_id},
     * else {@code container}, else the workspace. Kind UNSPECIFIED means
     * both kinds where a route serves both (footer first), except that
     * resolution filters only exist on inline comments and so select the
     * inline route alone; for replies it means footer, then inline when the
     * footer route does not know the comment.
     */
    @Override
    public void listComments(ListCommentsRequest request,
            StreamObserver<ListCommentsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            CommentKind kind = request.getKind();
            boolean resolution = !request.getResolutionStatusesList().isEmpty();
            if (resolution && kind == CommentKind.COMMENT_KIND_FOOTER) {
                throw invalid("resolution_statuses only apply to inline comments");
            }
            List<CommentRoute> routes = new ArrayList<>();
            boolean fallBackToInline = false;
            Set<String> statuses = null;
            boolean attachmentScope = request.getParentCommentId().isBlank() && request.hasContainer()
                    && request.getContainer().getType() == ContentType.CONTENT_TYPE_ATTACHMENT;
            reject(request.hasVersion() && !attachmentScope, "version",
                    "every comment route but GET /attachments/{id}/footer-comments");
            if (!request.getParentCommentId().isBlank()) {
                String id = request.getParentCommentId();
                if (kind != CommentKind.COMMENT_KIND_INLINE && !resolution) {
                    routes.add(new CommentRoute("/api/v2/footer-comments/" + id + "/children",
                            "GET /footer-comments/{id}/children", CommentKind.COMMENT_KIND_FOOTER));
                }
                if (kind != CommentKind.COMMENT_KIND_FOOTER) {
                    routes.add(new CommentRoute("/api/v2/inline-comments/" + id + "/children",
                            "GET /inline-comments/{id}/children", CommentKind.COMMENT_KIND_INLINE));
                }
                fallBackToInline = routes.size() == 2;
                reject(!request.getStatusesList().isEmpty(), "statuses", "GET /{kind}-comments/{id}/children");
                reject(resolution, "resolution_statuses", "GET /{kind}-comments/{id}/children");
            } else if (request.hasContainer()) {
                ContentRef container = request.getContainer();
                String base = ConfluenceRoutes.contentPath(container, java.util.EnumSet.of(
                        ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
                        ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT),
                        "ListComments container");
                String segment = ConfluenceRoutes.segment(container.getType());
                boolean inlineCapable = container.getType() == ContentType.CONTENT_TYPE_PAGE
                        || container.getType() == ContentType.CONTENT_TYPE_BLOG_POST;
                if (!inlineCapable && (kind == CommentKind.COMMENT_KIND_INLINE || resolution)) {
                    throw invalid("inline comments exist on pages and blog posts only");
                }
                if (kind != CommentKind.COMMENT_KIND_INLINE && !resolution) {
                    routes.add(new CommentRoute(base + "/footer-comments",
                            "GET /" + segment + "/{id}/footer-comments", CommentKind.COMMENT_KIND_FOOTER));
                }
                if (inlineCapable && kind != CommentKind.COMMENT_KIND_FOOTER) {
                    routes.add(new CommentRoute(base + "/inline-comments",
                            "GET /" + segment + "/{id}/inline-comments", CommentKind.COMMENT_KIND_INLINE));
                }
                if (inlineCapable) {
                    statuses = container.getType() == ContentType.CONTENT_TYPE_PAGE
                            ? PAGE_COMMENT_STATUSES : BLOG_POST_COMMENT_STATUSES;
                } else {
                    reject(!request.getStatusesList().isEmpty(), "statuses",
                            "GET /" + segment + "/{id}/footer-comments");
                }
            } else {
                reject(!request.getStatusesList().isEmpty(), "statuses",
                        "GET /footer-comments, GET /inline-comments");
                reject(resolution, "resolution_statuses", "GET /inline-comments");
                if (kind != CommentKind.COMMENT_KIND_INLINE) {
                    routes.add(new CommentRoute("/api/v2/footer-comments", "GET /footer-comments",
                            CommentKind.COMMENT_KIND_FOOTER));
                }
                if (kind != CommentKind.COMMENT_KIND_FOOTER) {
                    routes.add(new CommentRoute("/api/v2/inline-comments", "GET /inline-comments",
                            CommentKind.COMMENT_KIND_INLINE));
                }
            }
            for (CommentRoute route : routes) {
                Query query = limit(session)
                        .put("sort", ConfluenceRoutes.sort(request.getSort(),
                                ConfluenceRoutes.DATED_SORT, route.route()));
                listBodyFormat(query, request.getBodyFormat(), ConfluenceRoutes.PRIMARY_BODY,
                        route.route());
                if (statuses != null) {
                    query.put("status", ConfluenceRoutes.contentStatuses(request.getStatusesList(),
                            statuses, route.route()));
                }
                if (attachmentScope && request.hasVersion()) {
                    query.put("version", String.valueOf(request.getVersion()));
                }
                if (route.kind() == CommentKind.COMMENT_KIND_INLINE && resolution) {
                    List<String> wire = new ArrayList<>();
                    for (InlineCommentResolutionStatus status : request.getResolutionStatusesList()) {
                        wire.add(ConfluenceRoutes.status(status.getValueDescriptor().getName(),
                                "INLINE_COMMENT_RESOLUTION_STATUS_",
                                values("resolved", "open", "dangling", "reopened"), route.route()));
                    }
                    query.list("resolution-status", wire);
                }
                Consumer<JsonNode> emit = node -> observer.onNext(ListCommentsResponse.newBuilder()
                        .setComment(requireValid(session.mapper.toComment(node, route.kind())))
                        .build());
                if (fallBackToInline && route.kind() == CommentKind.COMMENT_KIND_FOOTER) {
                    if (walkIfFound(session, route.path(), query.map(), emit)) {
                        break; // the parent is a footer comment: its replies are footer comments
                    }
                    continue;
                }
                walk(session, route.path(), query.map(), emit);
            }
            observer.onCompleted();
        });
    }

    @Override
    public void getComment(GetCommentRequest request, StreamObserver<GetCommentResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String id = requireId(request.getId(), "id");
            Query query = singleBodyQuery(request.getBodyFormat(), ConfluenceRoutes.SINGLE_BODY,
                    "GET /{kind}-comments/{id}");
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            includes(query, request.getInclude(), COMMENT_INCLUDES);
            CommentKind kind = request.getKind();
            JsonNode node;
            if (kind == CommentKind.COMMENT_KIND_INLINE) {
                node = session.client.get("/api/v2/inline-comments/" + id, query.map());
            } else if (kind == CommentKind.COMMENT_KIND_FOOTER) {
                node = session.client.get("/api/v2/footer-comments/" + id, query.map());
            } else {
                try {
                    node = session.client.get("/api/v2/footer-comments/" + id, query.map());
                    kind = CommentKind.COMMENT_KIND_FOOTER;
                } catch (ConfluenceClient.ConfluenceApiException e) {
                    if (e.status() != 404) {
                        throw e;
                    }
                    node = session.client.get("/api/v2/inline-comments/" + id, query.map());
                    kind = CommentKind.COMMENT_KIND_INLINE;
                }
            }
            requireBodySlots(node, "GET /{kind}-comments/{id}");
            reply(observer, GetCommentResponse.newBuilder()
                    .setComment(requireValid(session.mapper.toComment(node, kind))).build());
        });
    }

    // ======================================================================
    // CUSTOM CONTENT
    // ======================================================================

    @Override
    public void listCustomContent(ListCustomContentRequest request,
            StreamObserver<ListCustomContentResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session).put("type", requireId(request.getType(), "type"));
            String path;
            String route;
            if (!request.getSpaceId().isBlank()) {
                route = "GET /spaces/{id}/custom-content";
                if (request.hasContainer()) {
                    throw invalid("space_id and container are mutually exclusive");
                }
                path = "/api/v2/spaces/" + request.getSpaceId() + "/custom-content";
                reject(!request.getIdsList().isEmpty(), "ids", route);
                reject(!request.getSpaceIdsList().isEmpty(), "space_ids", route);
                reject(request.getSort().getField() != SortField.SORT_FIELD_UNSPECIFIED, "sort", route);
                listBodyFormat(query, request.getBodyFormat(), ConfluenceRoutes.CUSTOM_BODY, route);
                stream(session, path, query, observer, node -> ListCustomContentResponse.newBuilder()
                        .setCustomContent(requireValid(session.mapper.toCustomContent(node))).build());
                return;
            }
            if (request.hasContainer()) {
                ContentRef container = request.getContainer();
                path = ConfluenceRoutes.contentPath(container, java.util.EnumSet.of(
                        ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST),
                        "ListCustomContent container (a space scope is space_id)") + "/custom-content";
                route = "GET /" + ConfluenceRoutes.segment(container.getType()) + "/{id}/custom-content";
                reject(!request.getIdsList().isEmpty(), "ids", route);
                reject(!request.getSpaceIdsList().isEmpty(), "space_ids", route);
            } else {
                path = "/api/v2/custom-content";
                route = "GET /custom-content";
                query.list("id", request.getIdsList()).list("space-id", request.getSpaceIdsList());
            }
            query.put("sort", ConfluenceRoutes.sort(request.getSort(),
                    ConfluenceRoutes.CUSTOM_CONTENT_SORT, route));
            listBodyFormat(query, request.getBodyFormat(), ConfluenceRoutes.CUSTOM_BODY, route);
            stream(session, path, query, observer, node -> ListCustomContentResponse.newBuilder()
                    .setCustomContent(requireValid(session.mapper.toCustomContent(node))).build());
        });
    }

    @Override
    public void getCustomContent(GetCustomContentRequest request,
            StreamObserver<GetCustomContentResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = singleBodyQuery(request.getBodyFormat(),
                    ConfluenceRoutes.CUSTOM_SINGLE_BODY, "GET /custom-content/{id}");
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            includes(query, request.getInclude(), ATTACHMENT_INCLUDES);
            JsonNode node = requireBodySlots(session.client.get(
                    "/api/v2/custom-content/" + requireId(request.getId(), "id"), query.map()),
                    "GET /custom-content/{id}");
            reply(observer, GetCustomContentResponse.newBuilder()
                    .setCustomContent(requireValid(session.mapper.toCustomContent(node))).build());
        });
    }

    // ======================================================================
    // WHITEBOARDS, DATABASES, FOLDERS, SMART LINKS, CONTENT TREE
    // ======================================================================

    @Override
    public void getWhiteboard(GetWhiteboardRequest request,
            StreamObserver<GetWhiteboardResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = getTreeNode(session, "whiteboards", request.getId(), request.getInclude());
            reply(observer, GetWhiteboardResponse.newBuilder()
                    .setWhiteboard(requireValid(session.mapper.toWhiteboard(node))).build());
        });
    }

    @Override
    public void getDatabase(GetDatabaseRequest request, StreamObserver<GetDatabaseResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = getTreeNode(session, "databases", request.getId(), request.getInclude());
            reply(observer, GetDatabaseResponse.newBuilder()
                    .setDatabase(requireValid(session.mapper.toDatabase(node))).build());
        });
    }

    @Override
    public void getFolder(GetFolderRequest request, StreamObserver<GetFolderResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = getTreeNode(session, "folders", request.getId(), request.getInclude());
            reply(observer, GetFolderResponse.newBuilder()
                    .setFolder(requireValid(session.mapper.toFolder(node))).build());
        });
    }

    @Override
    public void getSmartLink(GetSmartLinkRequest request,
            StreamObserver<GetSmartLinkResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = getTreeNode(session, "embeds", request.getId(), request.getInclude());
            reply(observer, GetSmartLinkResponse.newBuilder()
                    .setSmartLink(requireValid(session.mapper.toSmartLink(node))).build());
        });
    }

    /** {@code GET /{whiteboards|databases|folders|embeds}/{id}} with the tree include-* flags. */
    private static JsonNode getTreeNode(Session session, String segment, String id,
            ContentIncludes include) throws IOException, InterruptedException {
        Query query = new Query();
        includes(query, include, TREE_INCLUDES);
        return session.client.get("/api/v2/" + segment + "/" + requireId(id, "id"), query.map());
    }

    @Override
    public void listChildren(ListChildrenRequest request,
            StreamObserver<ListChildrenResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            ContentRef parent = request.getParent();
            String path;
            String route;
            Set<SortField> sortable;
            if (parent.getType() == ContentType.CONTENT_TYPE_CUSTOM_CONTENT) {
                path = "/api/v2/custom-content/" + requireId(parent.getId(), "parent id") + "/children";
                route = "GET /custom-content/{id}/children";
                sortable = ConfluenceRoutes.CHILD_CUSTOM_CONTENT_SORT;
            } else {
                path = ConfluenceRoutes.contentPath(parent, ConfluenceRoutes.TREE_NODES,
                        "ListChildren") + "/direct-children";
                route = "GET /" + ConfluenceRoutes.segment(parent.getType()) + "/{id}/direct-children";
                sortable = ConfluenceRoutes.TREE_SORT;
            }
            Query query = limit(session).put("sort",
                    ConfluenceRoutes.sort(request.getSort(), sortable, route));
            stream(session, path, query, observer, node -> ListChildrenResponse.newBuilder()
                    .setEntry(requireValid(session.mapper.toTreeEntry(node))).build());
        });
    }

    @Override
    public void listDescendants(ListDescendantsRequest request,
            StreamObserver<ListDescendantsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceRoutes.contentPath(request.getRoot(), ConfluenceRoutes.TREE_NODES,
                    "ListDescendants") + "/descendants";
            if (request.getDepth() < 0) {
                throw invalid("depth must not be negative");
            }
            Query query = limit(session);
            if (request.getDepth() > 0) {
                query.put("depth", String.valueOf(request.getDepth()));
            }
            stream(session, path, query, observer, node -> ListDescendantsResponse.newBuilder()
                    .setEntry(requireValid(session.mapper.toTreeEntry(node))).build());
        });
    }

    /**
     * The API answers ancestors top-down, at most {@code limit} at a time,
     * and continues "by calling this endpoint with the ID of the first
     * ancestor": when a call comes back full, the walk repeats from the
     * highest ancestor (on its own kind's route) and prepends the result.
     */
    @Override
    public void listAncestors(ListAncestorsRequest request,
            StreamObserver<ListAncestorsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<JsonNode> chain = new ArrayList<>();
            java.util.Set<String> seen = new java.util.HashSet<>();
            String path = ConfluenceRoutes.contentPath(request.getContent(), ConfluenceRoutes.TREE_NODES,
                    "ListAncestors");
            while (path != null) {
                JsonNode body = session.client.getList(path + "/ancestors",
                        Map.of("limit", String.valueOf(MAX_LIMIT)));
                List<JsonNode> batch = new ArrayList<>();
                body.path("results").forEach(batch::add);
                chain.addAll(0, batch);
                path = null;
                if (batch.size() >= MAX_LIMIT) {
                    JsonNode top = batch.getFirst();
                    String segment = ancestorSegment(top.path("type").asString(""));
                    String id = top.path("id").asString("");
                    if (segment != null && !id.isEmpty() && seen.add(segment + "/" + id)) {
                        path = "/api/v2/" + segment + "/" + id;
                    }
                }
            }
            for (JsonNode node : chain) {
                observer.onNext(ListAncestorsResponse.newBuilder()
                        .setAncestor(session.mapper.toAncestor(node)).build());
            }
            observer.onCompleted();
        });
    }

    /** The route segment of an ancestor's {@code type}; null when unknown. */
    private static String ancestorSegment(String type) {
        return switch (type) {
            case "page" -> "pages";
            case "whiteboard" -> "whiteboards";
            case "database" -> "databases";
            case "embed" -> "embeds";
            case "folder" -> "folders";
            default -> null;
        };
    }

    // ======================================================================
    // DATABASE DATA
    // ======================================================================

    @Override
    public void listDatabaseFields(ListDatabaseFieldsRequest request,
            StreamObserver<ListDatabaseFieldsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/databases/" + requireId(request.getDatabaseId(), "database_id")
                    + "/fields", limit(session), observer, node -> ListDatabaseFieldsResponse.newBuilder()
                    .setField(session.mapper.toDatabaseField(node)).build());
        });
    }

    @Override
    public void listDatabaseEntries(ListDatabaseEntriesRequest request,
            StreamObserver<ListDatabaseEntriesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session);
            for (DatabaseEntryFilter filter : request.getFiltersList()) {
                putEntryFilter(query, filter);
            }
            if (request.hasSort()) {
                String field = requireId(request.getSort().getFieldId(), "sort.field_id");
                query.put("sort", (request.getSort().getDescending() ? "-" : "") + field);
            }
            stream(session, "/api/v2/databases/" + requireId(request.getDatabaseId(), "database_id")
                    + "/entries", query, observer, node -> ListDatabaseEntriesResponse.newBuilder()
                    .setEntry(session.mapper.toDatabaseEntry(node)).build());
        });
    }

    /**
     * One filter in the spec's bracket grammar: {@code filter[f]=eq:v},
     * {@code filter[f]=in:a,b}, {@code filter[f]=$empty} and
     * {@code filter[f][gt|gte|lt|lte]=v}. Explicit {@code eq:} is always
     * used so a literal that looks like an operator stays a literal.
     */
    static void putEntryFilter(Query query, DatabaseEntryFilter filter) {
        String field = requireId(filter.getFieldId(), "filter.field_id");
        String scoped = "filter[" + field + "]";
        List<String> values = filter.getValuesList();
        String name;
        String value;
        switch (filter.getOperator()) {
            case DATABASE_ENTRY_FILTER_OPERATOR_UNSPECIFIED, DATABASE_ENTRY_FILTER_OPERATOR_EQUALS -> {
                name = scoped;
                value = "eq:" + single(filter);
            }
            case DATABASE_ENTRY_FILTER_OPERATOR_IN -> {
                if (values.isEmpty()) {
                    throw invalid("filter on " + field + ": IN needs at least one value");
                }
                for (String member : values) {
                    if (member.indexOf(',') >= 0) {
                        throw invalid("filter on " + field + ": an IN member cannot contain a comma"
                                + " (the API has no escape); use EQUALS for that literal");
                    }
                }
                name = scoped;
                value = "in:" + String.join(",", values);
            }
            case DATABASE_ENTRY_FILTER_OPERATOR_EMPTY -> {
                if (!values.isEmpty()) {
                    throw invalid("filter on " + field + ": EMPTY takes no values");
                }
                name = scoped;
                value = "$empty";
            }
            case DATABASE_ENTRY_FILTER_OPERATOR_GREATER_THAN -> {
                name = scoped + "[gt]";
                value = single(filter);
            }
            case DATABASE_ENTRY_FILTER_OPERATOR_GREATER_THAN_OR_EQUAL -> {
                name = scoped + "[gte]";
                value = single(filter);
            }
            case DATABASE_ENTRY_FILTER_OPERATOR_LESS_THAN -> {
                name = scoped + "[lt]";
                value = single(filter);
            }
            case DATABASE_ENTRY_FILTER_OPERATOR_LESS_THAN_OR_EQUAL -> {
                name = scoped + "[lte]";
                value = single(filter);
            }
            default -> throw invalid("unknown filter operator on " + field);
        }
        if (query.has(name)) {
            throw invalid("two filters on " + name + "; the API takes one per field and operator");
        }
        query.put(name, value);
    }

    private static String single(DatabaseEntryFilter filter) {
        if (filter.getValuesCount() != 1) {
            throw invalid("filter on " + filter.getFieldId() + ": " + filter.getOperator()
                    + " takes exactly one value");
        }
        return filter.getValues(0);
    }

    @Override
    public void getDatabaseEntry(GetDatabaseEntryRequest request,
            StreamObserver<GetDatabaseEntryResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get("/api/v2/databases/"
                    + requireId(request.getDatabaseId(), "database_id") + "/entries/"
                    + requireId(request.getEntryId(), "entry_id"));
            reply(observer, GetDatabaseEntryResponse.newBuilder()
                    .setEntry(session.mapper.toDatabaseEntry(node)).build());
        });
    }

    @Override
    public void listDatabaseViews(ListDatabaseViewsRequest request,
            StreamObserver<ListDatabaseViewsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/databases/" + requireId(request.getDatabaseId(), "database_id")
                    + "/views", limit(session), observer, node -> ListDatabaseViewsResponse.newBuilder()
                    .setView(session.mapper.toDatabaseView(node)).build());
        });
    }

    // ======================================================================
    // LABELS AND VERSIONS
    // ======================================================================

    @Override
    public void listLabels(ListLabelsRequest request, StreamObserver<ListLabelsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session);
            String path;
            String route;
            Set<String> prefixes;
            switch (request.getScopeCase()) {
                case SPACE_ID -> {
                    path = "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id") + "/labels";
                    route = "GET /spaces/{id}/labels";
                    prefixes = values("my", "team");
                }
                case CONTENT_SPACE_ID -> {
                    path = "/api/v2/spaces/" + requireId(request.getContentSpaceId(), "content_space_id")
                            + "/content/labels";
                    route = "GET /spaces/{id}/content/labels";
                    prefixes = values("my", "team");
                }
                case CONTENT -> {
                    path = ConfluenceRoutes.contentPath(request.getContent(), java.util.EnumSet.of(
                            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
                            ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT),
                            "ListLabels") + "/labels";
                    route = "GET /" + ConfluenceRoutes.segment(request.getContent().getType())
                            + "/{id}/labels";
                    prefixes = values("my", "team", "global", "system");
                }
                default -> {
                    path = "/api/v2/labels";
                    route = "GET /labels";
                    prefixes = values("my", "team", "global", "system");
                }
            }
            List<String> wirePrefixes = new ArrayList<>();
            for (LabelPrefix prefix : request.getPrefixesList()) {
                wirePrefixes.add(ConfluenceRoutes.status(prefix.getValueDescriptor().getName(),
                        "LABEL_PREFIX_", prefixes, route));
            }
            query.put("sort", ConfluenceRoutes.sort(request.getSort(), ConfluenceRoutes.LABEL_SORT, route));
            Consumer<JsonNode> emit = node -> observer.onNext(ListLabelsResponse.newBuilder()
                    .setLabel(requireValid(session.mapper.toLabel(node))).build());
            if (path.equals("/api/v2/labels")) {
                query.list("label-id", request.getLabelIdsList()).list("prefix", wirePrefixes);
                walk(session, path, query.map(), emit);
            } else {
                reject(!request.getLabelIdsList().isEmpty(), "label_ids", route);
                // The scoped routes take a single prefix: one walk per distinct
                // prefix, in request order. A label has one prefix, so the runs
                // are disjoint and their concatenation is the union.
                List<String> distinct = distinctNonBlank(wirePrefixes);
                if (distinct.isEmpty()) {
                    walk(session, path, query.map(), emit);
                }
                for (String prefix : distinct) {
                    Map<String, String> params = new TreeMap<>(query.map());
                    params.put("prefix", prefix);
                    walk(session, path, params, emit);
                }
            }
            observer.onCompleted();
        });
    }

    @Override
    public void listVersions(ListVersionsRequest request,
            StreamObserver<ListVersionsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            ContentRef content = request.getContent();
            String path = ConfluenceRoutes.contentPath(content, java.util.EnumSet.of(
                    ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
                    ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_FOOTER_COMMENT,
                    ContentType.CONTENT_TYPE_INLINE_COMMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT),
                    "ListVersions") + "/versions";
            String route = "GET /" + ConfluenceRoutes.segment(content.getType()) + "/{id}/versions";
            Query query = limit(session).put("sort",
                    ConfluenceRoutes.sort(request.getSort(), ConfluenceRoutes.VERSION_SORT, route));
            if (content.getType() == ContentType.CONTENT_TYPE_ATTACHMENT) {
                reject(request.getBodyFormat() != BodyFormat.BODY_FORMAT_UNSPECIFIED, "body_format", route);
            } else {
                listBodyFormat(query, request.getBodyFormat(),
                        content.getType() == ContentType.CONTENT_TYPE_CUSTOM_CONTENT
                                ? ConfluenceRoutes.CUSTOM_BODY : ConfluenceRoutes.PRIMARY_BODY, route);
            }
            stream(session, path, query, observer, node -> ListVersionsResponse.newBuilder()
                    .setVersion(requireValid(session.mapper.toVersionEntry(node))).build());
        });
    }

    // ======================================================================
    // TASKS AND USERS
    // ======================================================================

    @Override
    public void listTasks(ListTasksRequest request, StreamObserver<ListTasksResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session)
                    .list("task-id", request.getTaskIdsList())
                    .list("space-id", request.getSpaceIdsList())
                    .list("page-id", request.getPageIdsList())
                    .list("blogpost-id", request.getBlogPostIdsList())
                    .list("created-by", request.getCreatedByList())
                    .list("assigned-to", request.getAssignedToList())
                    .list("completed-by", request.getCompletedByList());
            listBodyFormat(query, request.getBodyFormat(), ConfluenceRoutes.PRIMARY_BODY, "GET /tasks");
            if (request.getExcludeBlankTasks()) {
                query.put("include-blank-tasks", "false");
            }
            if (request.getStatus() != TaskStatus.TASK_STATUS_UNSPECIFIED) {
                query.put("status", apiValue(request.getStatus(), "TASK_STATUS_"));
            }
            epochMillis(query, "created-at-from", request.hasCreatedAtFrom(), request.getCreatedAtFrom());
            epochMillis(query, "created-at-to", request.hasCreatedAtTo(), request.getCreatedAtTo());
            epochMillis(query, "due-at-from", request.hasDueAtFrom(), request.getDueAtFrom());
            epochMillis(query, "due-at-to", request.hasDueAtTo(), request.getDueAtTo());
            epochMillis(query, "completed-at-from", request.hasCompletedAtFrom(),
                    request.getCompletedAtFrom());
            epochMillis(query, "completed-at-to", request.hasCompletedAtTo(), request.getCompletedAtTo());
            stream(session, "/api/v2/tasks", query, observer, node -> ListTasksResponse.newBuilder()
                    .setTask(requireValid(session.mapper.toTask(node))).build());
        });
    }

    /** The task date filters are epoch milliseconds on the wire. */
    private static void epochMillis(Query query, String name, boolean set,
            com.google.protobuf.Timestamp at) {
        if (set) {
            query.put(name, String.valueOf(Math.addExact(Math.multiplyExact(at.getSeconds(), 1000L),
                    at.getNanos() / 1_000_000L)));
        }
    }

    @Override
    public void getTask(GetTaskRequest request, StreamObserver<GetTaskResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = singleBodyQuery(request.getBodyFormat(), ConfluenceRoutes.PRIMARY_BODY,
                    "GET /tasks/{id}");
            JsonNode node = session.client.get("/api/v2/tasks/" + requireId(request.getId(), "id"),
                    query.map());
            reply(observer, GetTaskResponse.newBuilder()
                    .setTask(requireValid(session.mapper.toTask(node))).build());
        });
    }

    @Override
    public void batchGetUsers(BatchGetUsersRequest request,
            StreamObserver<BatchGetUsersResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<String> ids = distinctNonBlank(request.getAccountIdsList());
            BatchGetUsersResponse.Builder response = BatchGetUsersResponse.newBuilder();
            for (int from = 0; from < ids.size(); from += USERS_BULK_MAX_IDS) {
                tools.jackson.databind.node.ObjectNode body = JSON.createObjectNode();
                tools.jackson.databind.node.ArrayNode accountIds = body.putArray("accountIds");
                ids.subList(from, Math.min(ids.size(), from + USERS_BULK_MAX_IDS))
                        .forEach(accountIds::add);
                JsonNode result = session.client.post("/api/v2/users-bulk", body);
                // POST /users-bulk declares no cursor or limit, so its shared
                // MultiEntityLinks.next has no defined continuation for a POST.
                // Fail loudly rather than answer with a silently partial set.
                if (session.client.nextPageUrl(result).isPresent()) {
                    throw Status.INTERNAL.withDescription("POST /users-bulk answered with a "
                            + "_links.next continuation, which the v2 spec does not define for this "
                            + "route; refusing to return a partial user set").asRuntimeException();
                }
                result.path("results").forEach(node ->
                        response.addUsers(requireValid(session.mapper.toUser(node))));
            }
            reply(observer, response.build());
        });
    }

    /** Request order kept, duplicates and blanks dropped. */
    private static List<String> distinctNonBlank(List<String> values) {
        java.util.LinkedHashSet<String> distinct = new java.util.LinkedHashSet<>();
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                distinct.add(value);
            }
        }
        return new ArrayList<>(distinct);
    }

    // ======================================================================
    // CLASSIFICATION AND DATA POLICIES
    // ======================================================================

    @Override
    public void listClassificationLevels(ListClassificationLevelsRequest request,
            StreamObserver<ListClassificationLevelsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode body = session.client.get("/api/v2/classification-levels");
            // The route answers a bare array; tolerate a {results:[...]} wrapper too.
            JsonNode levels = body.isArray() ? body : body.path("results");
            ListClassificationLevelsResponse.Builder response = ListClassificationLevelsResponse.newBuilder();
            levels.forEach(node -> response.addLevels(requireValid(
                    session.mapper.toClassificationLevel(node))));
            reply(observer, response.build());
        });
    }

    @Override
    public void getClassificationLevel(GetClassificationLevelRequest request,
            StreamObserver<GetClassificationLevelResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = new Query();
            String path;
            switch (request.getTargetCase()) {
                case CONTENT -> {
                    ContentRef content = request.getContent();
                    path = ConfluenceRoutes.contentPath(content, java.util.EnumSet.of(
                            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
                            ContentType.CONTENT_TYPE_DATABASE, ContentType.CONTENT_TYPE_WHITEBOARD),
                            "GetClassificationLevel") + "/classification-level";
                    String route = "GET /" + ConfluenceRoutes.segment(content.getType())
                            + "/{id}/classification-level";
                    boolean statusRoute = content.getType() == ContentType.CONTENT_TYPE_PAGE
                            || content.getType() == ContentType.CONTENT_TYPE_BLOG_POST;
                    if (request.getStatus() != ContentStatus.CONTENT_STATUS_UNSPECIFIED) {
                        reject(!statusRoute, "status", route);
                        query.put("status", ConfluenceRoutes.status(
                                request.getStatus().getValueDescriptor().getName(), "CONTENT_STATUS_",
                                values("current", "draft", "archived"), route));
                    }
                }
                case SPACE_ID -> {
                    path = "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                            + "/classification-level/default";
                    reject(request.getStatus() != ContentStatus.CONTENT_STATUS_UNSPECIFIED, "status",
                            "GET /spaces/{id}/classification-level/default");
                }
                default -> throw invalid("content or space_id is required");
            }
            JsonNode node = session.client.get(path, query.map());
            if (node.path("id").asString("").isEmpty()) {
                throw Status.NOT_FOUND.withDescription("no classification level applied")
                        .asRuntimeException();
            }
            reply(observer, GetClassificationLevelResponse.newBuilder()
                    .setLevel(requireValid(session.mapper.toClassificationLevel(node))).build());
        });
    }

    @Override
    public void listDataPolicySpaces(ListDataPolicySpacesRequest request,
            StreamObserver<ListDataPolicySpacesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session)
                    .list("ids", request.getIdsList())
                    .list("keys", request.getKeysList())
                    .put("sort", ConfluenceRoutes.sort(request.getSort(), ConfluenceRoutes.SPACE_SORT,
                            "GET /data-policies/spaces"));
            stream(session, "/api/v2/data-policies/spaces", query, observer, node ->
                    ListDataPolicySpacesResponse.newBuilder()
                            .setDataPolicy(requireValid(session.mapper.toDataPolicy(node))).build());
        });
    }

    @Override
    public void getDataPolicyMetadata(GetDataPolicyMetadataRequest request,
            StreamObserver<GetDataPolicyMetadataResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get("/api/v2/data-policies/metadata");
            reply(observer, GetDataPolicyMetadataResponse.newBuilder()
                    .setDataPolicyMetadata(session.mapper.toDataPolicyMetadata(node)).build());
        });
    }

    // ======================================================================
    // PROPERTIES
    // ======================================================================

    @Override
    public void listContentProperties(ListContentPropertiesRequest request,
            StreamObserver<ListContentPropertiesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            ContentRef content = request.getContent();
            String path;
            if (content.getType() == ContentType.CONTENT_TYPE_FOOTER_COMMENT
                    || content.getType() == ContentType.CONTENT_TYPE_INLINE_COMMENT) {
                // Both comment kinds share one properties route.
                path = "/api/v2/comments/" + requireId(content.getId(), "content id");
            } else {
                path = ConfluenceRoutes.contentPath(content, java.util.EnumSet.of(
                        ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
                        ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT,
                        ContentType.CONTENT_TYPE_WHITEBOARD, ContentType.CONTENT_TYPE_DATABASE,
                        ContentType.CONTENT_TYPE_FOLDER, ContentType.CONTENT_TYPE_SMART_LINK),
                        "ListContentProperties");
            }
            Query query = limit(session).put("key", request.getKey()).put("sort",
                    ConfluenceRoutes.sort(request.getSort(), ConfluenceRoutes.PROPERTY_SORT,
                            "GET /{content-type}/{id}/properties"));
            stream(session, path + "/properties", query, observer, node ->
                    ListContentPropertiesResponse.newBuilder()
                            .setProperty(requireValid(session.mapper.toContentProperty(node))).build());
        });
    }

    @Override
    public void listSpaceProperties(ListSpacePropertiesRequest request,
            StreamObserver<ListSpacePropertiesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session).put("key", request.getKey());
            stream(session, "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                    + "/properties", query, observer, node -> ListSpacePropertiesResponse.newBuilder()
                    .setProperty(requireValid(session.mapper.toSpaceProperty(node))).build());
        });
    }

    // ======================================================================
    // PERMISSIONS (READ SIDE)
    // ======================================================================

    @Override
    public void checkContentPermission(CheckContentPermissionRequest request,
            StreamObserver<CheckContentPermissionResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String type = switch (request.getSubject().getPrincipalType()) {
                case CONTENT_PERMISSION_PRINCIPAL_TYPE_USER -> "user";
                case CONTENT_PERMISSION_PRINCIPAL_TYPE_GROUP -> "group";
                default -> throw invalid("subject.principal_type must be USER or GROUP");
            };
            if (request.getOperation() == ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UNSPECIFIED
                    || request.getOperation() == ContentPermissionOperation.UNRECOGNIZED) {
                throw invalid("operation must be READ or UPDATE");
            }
            tools.jackson.databind.node.ObjectNode body = JSON.createObjectNode();
            body.putObject("subject").put("type", type)
                    .put("identifier", requireId(request.getSubject().getPrincipalId(), "subject.principal_id"));
            body.put("operation", apiValue(request.getOperation(), "CONTENT_PERMISSION_OPERATION_"));
            JsonNode node = session.client.post("/rest/api/content/"
                    + requireId(request.getContentId(), "content_id") + "/permission/check", body);
            CheckContentPermissionResponse.Builder response = CheckContentPermissionResponse.newBuilder()
                    .setHasPermission(node.path("hasPermission").asBoolean(false));
            for (JsonNode error : node.path("errors")) {
                JsonNode message = error.path("message");
                PermissionCheckReason.Builder reason = PermissionCheckReason.newBuilder()
                        .setKey(message.path("key").asString(""))
                        .setTranslation(message.path("translation").asString(""));
                // Verbatim: a string argument is its text, any other value
                // (null, number, boolean, object, array) is its JSON text.
                for (JsonNode arg : message.path("args")) {
                    reason.addArgs(arg.isString() ? arg.asString() : ConfluenceClient.writeJson(arg));
                }
                response.addReasons(reason);
            }
            reply(observer, response.build());
        });
    }

    @Override
    public void getRestrictionState(GetRestrictionStateRequest request,
            StreamObserver<GetRestrictionStateResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get(ConfluenceRoutes.contentPath(request.getContent(),
                    ConfluenceRoutes.PERMISSION_TARGETS, "GetRestrictionState") + "/restriction-state");
            reply(observer, GetRestrictionStateResponse.newBuilder()
                    .setRestrictionState(session.mapper.toRestrictionState(node)).build());
        });
    }

    @Override
    public void listContentPermissions(ListContentPermissionsRequest request,
            StreamObserver<ListContentPermissionsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceRoutes.contentPath(request.getContent(),
                    ConfluenceRoutes.PERMISSION_TARGETS, "ListContentPermissions") + "/permissions";
            Query query = limit(session);
            if (request.getOperation() != ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UNSPECIFIED) {
                query.put("operation", apiValue(request.getOperation(), "CONTENT_PERMISSION_OPERATION_"));
            }
            if (request.getPrincipalType()
                    != ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_UNSPECIFIED) {
                query.put("principal-type", apiValue(request.getPrincipalType(),
                        "CONTENT_PERMISSION_PRINCIPAL_TYPE_"));
            } else if (!request.getPrincipalId().isEmpty()) {
                throw invalid("principal_id requires principal_type");
            }
            query.put("principal-id", request.getPrincipalId());
            stream(session, path, query, observer, node -> ListContentPermissionsResponse.newBuilder()
                    .setPermission(session.mapper.toContentPermission(node)).build());
        });
    }

    @Override
    public void listSpacePermissionAssignments(ListSpacePermissionAssignmentsRequest request,
            StreamObserver<ListSpacePermissionAssignmentsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                    + "/permissions", limit(session), observer, node ->
                    ListSpacePermissionAssignmentsResponse.newBuilder()
                            .setAssignment(session.mapper.toSpacePermissionAssignment(node)).build());
        });
    }

    @Override
    public void listSpaceRoles(ListSpaceRolesRequest request,
            StreamObserver<ListSpaceRolesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session).put("space-id", request.getSpaceId());
            roleFilters(query, request.getRoleType(), request.hasPrincipal(), request.getPrincipal());
            stream(session, "/api/v2/space-roles", query, observer, node ->
                    ListSpaceRolesResponse.newBuilder()
                            .setRole(session.mapper.toSpaceRole(node)).build());
        });
    }

    @Override
    public void listSpaceRoleAssignments(ListSpaceRoleAssignmentsRequest request,
            StreamObserver<ListSpaceRoleAssignmentsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session).put("role-id", request.getRoleId());
            roleFilters(query, request.getRoleType(), request.hasPrincipal(), request.getPrincipal());
            stream(session, "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                    + "/role-assignments", query, observer, node ->
                    ListSpaceRoleAssignmentsResponse.newBuilder()
                            .setAssignment(session.mapper.toSpaceRoleAssignment(node)).build());
        });
    }

    // ======================================================================
    // GROUPS AND CONTENT ACCESS
    // ======================================================================

    @Override
    public void getGroup(GetGroupRequest request, StreamObserver<GetGroupResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get("/rest/api/group/by-id",
                    Map.of("id", requireId(request.getGroupId(), "group_id")));
            reply(observer, GetGroupResponse.newBuilder().setGroup(ConfluenceMapper.toGroup(node)).build());
        });
    }

    @Override
    public void listGroups(ListGroupsRequest request, StreamObserver<ListGroupsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String accessType = switch (request.getAccessType()) {
                case GROUP_ACCESS_TYPE_UNSPECIFIED -> null;
                case GROUP_ACCESS_TYPE_USER -> "user";
                case GROUP_ACCESS_TYPE_ADMIN -> "admin";
                case GROUP_ACCESS_TYPE_SITE_ADMIN -> "site-admin";
                case UNRECOGNIZED -> throw invalid("access_type is not a known value");
            };
            walkOffsets(session, "/rest/api/group",
                    new ConfluenceRoutes.Query().put("accessType", accessType).map(),
                    node -> observer.onNext(ListGroupsResponse.newBuilder()
                            .setGroup(ConfluenceMapper.toGroup(node)).build()));
            observer.onCompleted();
        });
    }

    @Override
    public void listGroupMembers(ListGroupMembersRequest request,
            StreamObserver<ListGroupMembersResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            walkOffsets(session, "/rest/api/group/" + requireId(request.getGroupId(), "group_id")
                    + "/membersByGroupId", Map.of(), node -> observer.onNext(
                    ListGroupMembersResponse.newBuilder().setUser(session.mapper.toUser(node)).build()));
            observer.onCompleted();
        });
    }

    @Override
    public void listUserGroups(ListUserGroupsRequest request,
            StreamObserver<ListUserGroupsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            walkOffsets(session, "/rest/api/user/memberof",
                    Map.of("accountId", requireId(request.getAccountId(), "account_id")), node ->
                    observer.onNext(ListUserGroupsResponse.newBuilder().setGroup(ConfluenceMapper.toGroup(node)).build()));
            observer.onCompleted();
        });
    }

    @Override
    public void getContentAccess(GetContentAccessRequest request,
            StreamObserver<GetContentAccessResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            ContentRef content = request.getContent();
            String path = ConfluenceRoutes.contentPath(content, ConfluenceRoutes.PERMISSION_TARGETS,
                    "GetContentAccess");
            String spaceId = session.client.get(path).path("spaceId").asString("");
            if (spaceId.isEmpty()) {
                throw Status.INTERNAL.withDescription("GetContentAccess: " + path
                        + " answered without a spaceId").asRuntimeException();
            }
            GetContentAccessResponse.Builder response = GetContentAccessResponse.newBuilder()
                    .setSpaceId(spaceId);
            walk(session, "/api/v2/spaces/" + spaceId + "/permissions",
                    Map.of("limit", String.valueOf(MAX_LIMIT)), node ->
                    response.addSpacePermissions(session.mapper.toSpacePermissionAssignment(node)));
            walkIfFound(session, "/api/v2/spaces/" + spaceId + "/role-assignments",
                    Map.of("limit", String.valueOf(MAX_LIMIT)), node ->
                    response.addSpaceRoleAssignments(session.mapper.toSpaceRoleAssignment(node)));
            List<ContentRef> owners = new ArrayList<>();
            owners.add(content);
            if (ConfluenceRoutes.TREE_NODES.contains(content.getType())) {
                List<ContentRef> ancestors = new ArrayList<>();
                listAncestors(ListAncestorsRequest.newBuilder().setContent(content)
                        .setConnectionId(request.getConnectionId()).build(), collector(item -> {
                            ContentType type = ancestorContentType(item.getAncestor().getType());
                            if (type != null) {
                                ancestors.add(ContentRef.newBuilder().setType(type)
                                        .setId(item.getAncestor().getId()).build());
                            }
                        }));
                owners.addAll(ancestors.reversed());
            }
            for (ContentRef owner : owners) {
                String ownerPath = ConfluenceRoutes.contentPath(owner, ConfluenceRoutes.PERMISSION_TARGETS,
                        "GetContentAccess");
                RestrictionState state = session.mapper.toRestrictionState(
                        session.client.get(ownerPath + "/restriction-state"));
                ContentAccessOwner.Builder entry = ContentAccessOwner.newBuilder().setContent(owner)
                        .setRestrictionState(state);
                if (state.getState() != ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN) {
                    walk(session, ownerPath + "/permissions", Map.of("limit", String.valueOf(MAX_LIMIT)),
                            node -> entry.addPermissions(session.mapper.toContentPermission(node)));
                }
                response.addOwners(entry);
            }
            reply(observer, response.setCompleteness(AclCompleteness.ACL_COMPLETENESS_COMPLETE)
                    .build());
        });
    }

    /** The content kind of an ancestor that can carry restrictions; null for others. */
    private static ContentType ancestorContentType(AncestorType type) {
        return switch (type) {
            case ANCESTOR_TYPE_PAGE -> ContentType.CONTENT_TYPE_PAGE;
            case ANCESTOR_TYPE_WHITEBOARD -> ContentType.CONTENT_TYPE_WHITEBOARD;
            case ANCESTOR_TYPE_DATABASE -> ContentType.CONTENT_TYPE_DATABASE;
            case ANCESTOR_TYPE_FOLDER -> ContentType.CONTENT_TYPE_FOLDER;
            default -> null;
        };
    }

    /**
     * Walks a v1 offset-paged list route ({@code start}/{@code limit}) until a page shorter
     * than the limit Confluence applied.
     */
    private void walkOffsets(Session session, String path, Map<String, String> query,
            Consumer<JsonNode> onNode) throws IOException, InterruptedException {
        int pageSize = session.config.pageSize();
        for (int start = 0; ; ) {
            requireNotCancelled();
            Map<String, String> params = new java.util.TreeMap<>(query);
            params.put("start", String.valueOf(start));
            params.put("limit", String.valueOf(pageSize));
            JsonNode page = session.client.getList(path, params);
            JsonNode results = page.path("results");
            results.forEach(onNode);
            if (lastOffsetPage(page, pageSize)) {
                return;
            }
            start += results.size();
        }
    }

    /**
     * Whether a v1 offset page is the last: it is empty, or holds fewer results than the limit
     * Confluence says it applied, which can be lower than the {@code limit} asked for.
     */
    static boolean lastOffsetPage(JsonNode page, int limit) {
        JsonNode stated = page.path("limit");
        int applied = stated.isIntegralNumber() && stated.intValue() > 0
                ? Math.min(limit, stated.intValue()) : limit;
        int size = page.path("results").size();
        return size == 0 || size < applied;
    }

    /** A stream observer that hands each item to {@code onItem} and rethrows an error. */
    private static <T> StreamObserver<T> collector(Consumer<T> onItem) {
        return new StreamObserver<>() {
            @Override
            public void onNext(T value) {
                onItem.accept(value);
            }

            @Override
            public void onError(Throwable t) {
                if (t instanceof RuntimeException runtime) {
                    throw runtime;
                }
                throw new IllegalStateException(t);
            }

            @Override
            public void onCompleted() {
            }
        };
    }

    /** {@code role-type} and the paired {@code principal-type}/{@code principal-id} (upper-case wire). */
    private static void roleFilters(Query query, RoleType roleType, boolean hasPrincipal,
            Principal principal) {
        if (roleType != RoleType.ROLE_TYPE_UNSPECIFIED) {
            query.put("role-type", apiValue(roleType, "ROLE_TYPE_").toUpperCase(Locale.ROOT));
        }
        if (hasPrincipal) {
            if (principal.getPrincipalType() == PrincipalType.PRINCIPAL_TYPE_UNSPECIFIED
                    || principal.getPrincipalId().isEmpty()) {
                throw invalid("principal needs both principal_type and principal_id");
            }
            query.put("principal-type", apiValue(principal.getPrincipalType(), "PRINCIPAL_TYPE_")
                    .toUpperCase(Locale.ROOT));
            query.put("principal-id", principal.getPrincipalId());
        }
    }

    @Override
    public void getSpaceRoleMode(GetSpaceRoleModeRequest request,
            StreamObserver<GetSpaceRoleModeResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get("/api/v2/space-role-mode");
            reply(observer, GetSpaceRoleModeResponse.newBuilder()
                    .setMode(ConfluenceMapper.toSpaceRoleMode(node)).build());
        });
    }

    @Override
    public void getLongRunningTask(GetLongRunningTaskRequest request,
            StreamObserver<GetLongRunningTaskResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get("/rest/api/longtask/"
                    + requireId(request.getTaskId(), "task_id"));
            reply(observer, GetLongRunningTaskResponse.newBuilder()
                    .setTask(ConfluenceMapper.toLongRunningTask(node)).build());
        });
    }

    // ======================================================================
    // CONTENT STATES, SPACE SETTINGS, GROUP PICKER, TASKS (REST API v1)
    // ======================================================================

    @Override
    public void getContentState(GetContentStateRequest request,
            StreamObserver<GetContentStateResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String status = switch (request.getTarget()) {
                case CONTENT_STATE_TARGET_UNSPECIFIED -> null;
                case CONTENT_STATE_TARGET_CURRENT -> "current";
                case CONTENT_STATE_TARGET_DRAFT -> "draft";
                case CONTENT_STATE_TARGET_ARCHIVED -> "archived";
                case UNRECOGNIZED -> throw invalid("target is not a known value");
            };
            JsonNode node = session.client.get(ConfluenceWriter.statePath(request.getContentId()),
                    new Query().put("status", status).map());
            reply(observer, GetContentStateResponse.newBuilder()
                    .setAssignment(ConfluenceMapper.toContentStateAssignment(node)).build());
        });
    }

    @Override
    public void getAvailableContentStates(GetAvailableContentStatesRequest request,
            StreamObserver<GetAvailableContentStatesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get(
                    ConfluenceWriter.statePath(request.getContentId()) + "/available");
            GetAvailableContentStatesResponse.Builder response =
                    GetAvailableContentStatesResponse.newBuilder();
            node.path("spaceContentStates").forEach(state ->
                    response.addSpaceContentStates(ConfluenceMapper.toContentState(state)));
            node.path("customContentStates").forEach(state ->
                    response.addCustomContentStates(ConfluenceMapper.toContentState(state)));
            reply(observer, response.build());
        });
    }

    @Override
    public void listCustomContentStates(ListCustomContentStatesRequest request,
            StreamObserver<ListCustomContentStatesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            for (JsonNode state : requireArray(session.client.get("/rest/api/content-states"),
                    "/rest/api/content-states")) {
                observer.onNext(ListCustomContentStatesResponse.newBuilder()
                        .setState(ConfluenceMapper.toContentState(state)).build());
            }
            observer.onCompleted();
        });
    }

    @Override
    public void listSpaceContentStates(ListSpaceContentStatesRequest request,
            StreamObserver<ListSpaceContentStatesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceWriter.spacePath(request.getSpaceKey()) + "/state";
            for (JsonNode state : requireArray(session.client.get(path), path)) {
                observer.onNext(ListSpaceContentStatesResponse.newBuilder()
                        .setState(ConfluenceMapper.toContentState(state)).build());
            }
            observer.onCompleted();
        });
    }

    @Override
    public void getContentStateSettings(GetContentStateSettingsRequest request,
            StreamObserver<GetContentStateSettingsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get(
                    ConfluenceWriter.spacePath(request.getSpaceKey()) + "/state/settings");
            reply(observer, GetContentStateSettingsResponse.newBuilder()
                    .setSettings(ConfluenceMapper.toContentStateSettings(node)).build());
        });
    }

    @Override
    public void listContentWithState(ListContentWithStateRequest request,
            StreamObserver<ListContentWithStateResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            if (request.getStateId() < 0) {
                throw invalid("state_id must not be negative, got " + request.getStateId());
            }
            Query query = new Query().put("state-id", String.valueOf(request.getStateId()))
                    .put("expand", CqlSearch.contentExpand(request.getExpandList(),
                            request.getPageSize()));
            CqlSearch search = new CqlSearch(session.client, session.mapper);
            walkV1(session, ConfluenceWriter.spacePath(request.getSpaceKey()) + "/state/content",
                    query.map(), request.getPageSize(), request.getMaxResults(), 25,
                    node -> observer.onNext(ListContentWithStateResponse.newBuilder()
                            .setContent(search.toContent(node)).build()), null);
            observer.onCompleted();
        });
    }

    @Override
    public void getSpaceSettings(GetSpaceSettingsRequest request,
            StreamObserver<GetSpaceSettingsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String key = request.getSpaceKey();
            JsonNode node = session.client.get(ConfluenceWriter.spacePath(key) + "/settings");
            reply(observer, GetSpaceSettingsResponse.newBuilder()
                    .setSettings(ConfluenceMapper.toSpaceSettings(node, key)).build());
        });
    }

    @Override
    public void searchGroups(SearchGroupsRequest request,
            StreamObserver<SearchGroupsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = new Query().put("query", requireId(request.getQuery(), "query"))
                    .flag("shouldReturnTotalSize", request.getReturnTotalSize());
            walkV1(session, "/rest/api/group/picker", query.map(), request.getPageSize(),
                    request.getMaxResults(), 200,
                    node -> observer.onNext(SearchGroupsResponse.newBuilder()
                            .setGroup(ConfluenceMapper.toGroup(node)).build()),
                    first -> {
                        if (request.getReturnTotalSize() && first.path("totalSize").isNumber()) {
                            observer.onNext(SearchGroupsResponse.newBuilder()
                                    .setTotalSize(first.path("totalSize").asLong()).build());
                        }
                    });
            observer.onCompleted();
        });
    }

    @Override
    public void listLongRunningTasks(ListLongRunningTasksRequest request,
            StreamObserver<ListLongRunningTasksResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = new Query().put("key", request.getKey().isEmpty() ? null : request.getKey());
            walkV1(session, "/rest/api/longtask", query.map(), request.getPageSize(),
                    request.getMaxResults(), 100,
                    node -> observer.onNext(ListLongRunningTasksResponse.newBuilder()
                            .setTask(ConfluenceMapper.toLongRunningTask(node)).build()), null);
            observer.onCompleted();
        });
    }

    @Override
    public void getAnonymousUser(GetAnonymousUserRequest request,
            StreamObserver<GetAnonymousUserResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get("/rest/api/user/anonymous", new Query()
                    .put("expand", request.getIncludeOperations() ? "operations" : null).map());
            reply(observer, GetAnonymousUserResponse.newBuilder()
                    .setUser(ConfluenceMapper.toAnonymousUser(node)).build());
        });
    }

    // ======================================================================
    // WATCHES, TEMPLATES, RELATIONS, USER PROPERTIES (REST API v1)
    // ======================================================================

    @Override
    public void getWatchStatus(GetWatchStatusRequest request,
            StreamObserver<GetWatchStatusResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceWriter.watchPath(request.getTarget());
            JsonNode node = session.client.get(path,
                    ConfluenceWriter.watcher(request.getAccountId()));
            if (!node.path("watching").isBoolean()) {
                throw ConfluenceClient.MalformedResponseException.missing(path, "watching", node);
            }
            reply(observer, GetWatchStatusResponse.newBuilder()
                    .setWatching(node.path("watching").booleanValue()).build());
        });
    }

    @Override
    public void listContentWatches(ListContentWatchesRequest request,
            StreamObserver<ListContentWatchesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            walkV1(session, "/rest/api/content/"
                    + ConfluenceWriter.pathId(request.getContentId(), "content_id")
                    + "/notification/child-created", Map.of(), request.getPageSize(),
                    request.getMaxResults(), 200,
                    node -> observer.onNext(ListContentWatchesResponse.newBuilder()
                            .setWatch(session.mapper.toContentWatch(node)).build()), null);
            observer.onCompleted();
        });
    }

    @Override
    public void listSpaceWatches(ListSpaceWatchesRequest request,
            StreamObserver<ListSpaceWatchesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = switch (request.getSpaceCase()) {
                case SPACE_KEY -> ConfluenceWriter.spacePath(request.getSpaceKey()) + "/watch";
                case CONTENT_ID -> "/rest/api/content/"
                        + ConfluenceWriter.pathId(request.getContentId(), "content_id")
                        + "/notification/created";
                case SPACE_NOT_SET -> throw invalid("space_key or content_id is required");
            };
            walkV1(session, path, Map.of(), request.getPageSize(), request.getMaxResults(), 200,
                    node -> observer.onNext(ListSpaceWatchesResponse.newBuilder()
                            .setWatch(session.mapper.toSpaceWatch(node)).build()), null);
            observer.onCompleted();
        });
    }

    @Override
    public void listContentTemplates(ListContentTemplatesRequest request,
            StreamObserver<ListContentTemplatesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            walkV1(session, "/rest/api/template/page",
                    templateQuery(request.getSpaceKey(), request.getIncludeBody()),
                    request.getPageSize(), request.getMaxResults(), 25,
                    node -> observer.onNext(ListContentTemplatesResponse.newBuilder()
                            .setTemplate(toTemplate(session, node)).build()), null);
            observer.onCompleted();
        });
    }

    @Override
    public void listBlueprintTemplates(ListBlueprintTemplatesRequest request,
            StreamObserver<ListBlueprintTemplatesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            walkV1(session, "/rest/api/template/blueprint",
                    templateQuery(request.getSpaceKey(), request.getIncludeBody()),
                    request.getPageSize(), request.getMaxResults(), 25,
                    node -> observer.onNext(ListBlueprintTemplatesResponse.newBuilder()
                            .setTemplate(toTemplate(session, node)).build()), null);
            observer.onCompleted();
        });
    }

    @Override
    public void getContentTemplate(GetContentTemplateRequest request,
            StreamObserver<GetContentTemplateResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get("/rest/api/template/"
                    + ConfluenceWriter.pathId(request.getTemplateId(), "template_id"),
                    templateQuery("", request.getIncludeBody()));
            reply(observer, GetContentTemplateResponse.newBuilder()
                    .setTemplate(toTemplate(session, node)).build());
        });
    }

    private static Map<String, String> templateQuery(String spaceKey, boolean includeBody) {
        return new Query().put("spaceKey", spaceKey).put("expand", includeBody ? "body" : null)
                .map();
    }

    /** A v1 template; a body in a representation {@code Body} cannot hold fails the call. */
    static ContentTemplate toTemplate(Session session, JsonNode node) {
        for (String representation : List.of("editor2", "wiki")) {
            if (node.path("body").path(representation).isObject()) {
                throw Status.INTERNAL.withDescription("Confluence answered template "
                        + node.path("templateId").asString("") + " with a body under "
                        + representation + ", a representation Body has no slot for; not "
                        + "answering without it").asRuntimeException();
            }
        }
        return session.mapper.toContentTemplate(node);
    }

    @Override
    public void listRelationTargets(ListRelationTargetsRequest request,
            StreamObserver<ListRelationTargetsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            RelationEntity source = request.getSource();
            String targetType = ConfluenceWriter.relationType(request.getTargetType(), "target_type");
            String path = "/rest/api/relation/"
                    + ConfluenceWriter.pathId(request.getRelationName(), "relation_name")
                    + "/from/" + ConfluenceWriter.relationType(source.getType(), "source.type")
                    + "/" + ConfluenceWriter.pathId(source.getKey(), "source.key")
                    + "/to/" + targetType;
            Query query = new Query()
                    .put("sourceStatus", ConfluenceWriter.relationStatus(source.getStatus(),
                            "source.status"))
                    .put("sourceVersion", source.hasVersion() ? String.valueOf(source.getVersion()) : null)
                    .put("targetStatus", ConfluenceWriter.relationStatus(request.getTargetStatus(),
                            "target_status"))
                    .put("targetVersion", request.hasTargetVersion()
                            ? String.valueOf(request.getTargetVersion()) : null)
                    .put("expand", relationExpand(request.getExpandList()));
            walkV1(session, path, query.map(), request.getPageSize(), request.getMaxResults(), 25,
                    node -> observer.onNext(ListRelationTargetsResponse.newBuilder()
                            .setRelation(toRelation(session, node, source.getType(),
                                    request.getTargetType())).build()), null);
            observer.onCompleted();
        });
    }

    @Override
    public void listRelationSources(ListRelationSourcesRequest request,
            StreamObserver<ListRelationSourcesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            RelationEntity target = request.getTarget();
            String sourceType = ConfluenceWriter.relationType(request.getSourceType(), "source_type");
            String path = "/rest/api/relation/"
                    + ConfluenceWriter.pathId(request.getRelationName(), "relation_name")
                    + "/to/" + ConfluenceWriter.relationType(target.getType(), "target.type")
                    + "/" + ConfluenceWriter.pathId(target.getKey(), "target.key")
                    + "/from/" + sourceType;
            Query query = new Query()
                    .put("targetStatus", ConfluenceWriter.relationStatus(target.getStatus(),
                            "target.status"))
                    .put("targetVersion", target.hasVersion() ? String.valueOf(target.getVersion()) : null)
                    .put("sourceStatus", ConfluenceWriter.relationStatus(request.getSourceStatus(),
                            "source_status"))
                    .put("sourceVersion", request.hasSourceVersion()
                            ? String.valueOf(request.getSourceVersion()) : null)
                    .put("expand", relationExpand(request.getExpandList()));
            walkV1(session, path, query.map(), request.getPageSize(), request.getMaxResults(), 25,
                    node -> observer.onNext(ListRelationSourcesResponse.newBuilder()
                            .setRelation(toRelation(session, node, request.getSourceType(),
                                    target.getType())).build()), null);
            observer.onCompleted();
        });
    }

    @Override
    public void getRelation(GetRelationRequest request,
            StreamObserver<GetRelationResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            RelationEntity source = request.getSource();
            RelationEntity target = request.getTarget();
            JsonNode node = session.client.get(
                    ConfluenceWriter.relationPath(request.getRelationName(), source, target),
                    ConfluenceWriter.relationQuery(source, target)
                            .put("expand", relationExpand(request.getExpandList())).map());
            reply(observer, GetRelationResponse.newBuilder()
                    .setRelation(toRelation(session, node, source.getType(), target.getType()))
                    .build());
        });
    }

    /** The {@code expand} value of a relation read; {@code null} for none. */
    private static String relationExpand(List<RelationExpansion> expand) {
        List<String> names = new ArrayList<>();
        for (RelationExpansion expansion : expand) {
            names.add(switch (expansion) {
                case RELATION_EXPANSION_RELATION_DATA -> "relationData";
                case RELATION_EXPANSION_SOURCE -> "source";
                case RELATION_EXPANSION_TARGET -> "target";
                case RELATION_EXPANSION_UNSPECIFIED, UNRECOGNIZED ->
                        throw invalid("expand holds a value that is not a known expansion");
            });
        }
        return names.isEmpty() ? null : String.join(",", names);
    }

    /** A v1 {@code Relation}; each end is read as the entity type its route names. */
    static Relation toRelation(Session session, JsonNode node, RelationEntityType source,
            RelationEntityType target) {
        Relation.Builder relation = Relation.newBuilder().setName(node.path("name").asString(""));
        if (node.path("relationData").isObject()) {
            relation.setData(session.mapper.toRelationData(node.path("relationData")));
        }
        if (node.path("source").isObject()) {
            relation.setSource(relationParty(session, node.path("source"), source));
        }
        if (node.path("target").isObject()) {
            relation.setTarget(relationParty(session, node.path("target"), target));
        }
        return relation.build();
    }

    private static RelationParty relationParty(Session session, JsonNode node,
            RelationEntityType type) {
        RelationParty.Builder party = RelationParty.newBuilder();
        switch (type) {
            case RELATION_ENTITY_TYPE_USER -> party.setUser(session.mapper.toV1User(node));
            case RELATION_ENTITY_TYPE_CONTENT -> party.setContent(
                    new CqlSearch(session.client, session.mapper).toContent(node));
            case RELATION_ENTITY_TYPE_SPACE -> party.setSpace(session.mapper.toSpaceV1(node));
            case RELATION_ENTITY_TYPE_UNSPECIFIED, UNRECOGNIZED ->
                    throw invalid("the type of a relation's end is required");
        }
        return party.build();
    }

    @Override
    public void listUserPropertyKeys(ListUserPropertyKeysRequest request,
            StreamObserver<ListUserPropertyKeysResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            walkV1(session, ConfluenceWriter.userPropertiesPath(request.getUserId()), Map.of(),
                    request.getPageSize(), request.getMaxResults(), 5,
                    node -> observer.onNext(ListUserPropertyKeysResponse.newBuilder()
                            .setKey(node.path("key").asString("")).build()), null);
            observer.onCompleted();
        });
    }

    @Override
    public void getUserProperty(GetUserPropertyRequest request,
            StreamObserver<GetUserPropertyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get(ConfluenceWriter.userPropertyPath(
                    request.getUserId(), request.getKey()));
            reply(observer, GetUserPropertyResponse.newBuilder()
                    .setProperty(ConfluenceMapper.toUserProperty(node)).build());
        });
    }

    // ======================================================================
    // AUDIT, SETTINGS, BODY CONVERSION AND ANALYTICS (REST API v1)
    // ======================================================================

    @Override
    public void listAuditRecords(ListAuditRecordsRequest request,
            StreamObserver<ListAuditRecordsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = new Query()
                    .put("startDate", request.hasStartDate() ? epochMillis(request.getStartDate(), "start_date") : null)
                    .put("endDate", request.hasEndDate() ? epochMillis(request.getEndDate(), "end_date") : null)
                    .put("searchString", request.getSearchString());
            walkV1(session, "/rest/api/audit", query.map(), request.getPageSize(),
                    request.getMaxResults(), 1000,
                    node -> observer.onNext(ListAuditRecordsResponse.newBuilder()
                            .setRecord(ConfluenceSiteMapper.toAuditRecord(session.mapper, node))
                            .build()), null);
            observer.onCompleted();
        });
    }

    @Override
    public void listRecentAuditRecords(ListRecentAuditRecordsRequest request,
            StreamObserver<ListRecentAuditRecordsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            if (request.getNumber() < 0) {
                throw invalid("number must not be negative, got " + request.getNumber());
            }
            String units = switch (request.getUnits()) {
                case AUDIT_TIME_UNIT_UNSPECIFIED -> null;
                case AUDIT_TIME_UNIT_MILLENNIA, AUDIT_TIME_UNIT_ERAS, AUDIT_TIME_UNIT_FOREVER,
                        UNRECOGNIZED -> throw invalid("units must be NANOS to CENTURIES");
                default -> request.getUnits().name().substring("AUDIT_TIME_UNIT_".length());
            };
            Query query = new Query()
                    .put("number", request.getNumber() > 0 ? String.valueOf(request.getNumber()) : null)
                    .put("units", units).put("searchString", request.getSearchString());
            walkV1(session, "/rest/api/audit/since", query.map(), request.getPageSize(),
                    request.getMaxResults(), 1000,
                    node -> observer.onNext(ListRecentAuditRecordsResponse.newBuilder()
                            .setRecord(ConfluenceSiteMapper.toAuditRecord(session.mapper, node))
                            .build()), null);
            observer.onCompleted();
        });
    }

    @Override
    public void exportAuditRecords(ExportAuditRecordsRequest request,
            StreamObserver<ExportAuditRecordsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            if (request.getChunkBytes() < 0) {
                throw invalid("chunk_bytes must not be negative");
            }
            String format = switch (request.getFormat()) {
                case AUDIT_EXPORT_FORMAT_UNSPECIFIED -> null;
                case AUDIT_EXPORT_FORMAT_CSV -> "csv";
                case AUDIT_EXPORT_FORMAT_ZIP -> "zip";
                case UNRECOGNIZED -> throw invalid("format is not a known value");
            };
            Query query = new Query()
                    .put("startDate", request.hasStartDate() ? epochMillis(request.getStartDate(), "start_date") : null)
                    .put("endDate", request.hasEndDate() ? epochMillis(request.getEndDate(), "end_date") : null)
                    .put("searchString", request.getSearchString()).put("format", format);
            ConfluenceClient.StreamedBinary binary = session.client.openBinaryStream(
                    "/rest/api/audit/export", query.map());
            try (java.io.InputStream in = binary.body()) {
                FlowControl<ExportAuditRecordsResponse> flow = FlowControl.of(observer);
                if (!flow.send(ExportAuditRecordsResponse.newBuilder()
                        .setMediaType(binary.contentType()).build())) {
                    return;
                }
                if (!streamChunks(in, chunkBytes(request.getChunkBytes()), 0, "the audit export",
                        flow, bytes -> ExportAuditRecordsResponse.newBuilder().setData(bytes).build())) {
                    return; // the client cancelled; nothing left to answer
                }
            }
            observer.onCompleted();
        });
    }

    /** A time as the audit routes take it: milliseconds since the epoch. */
    private static String epochMillis(com.google.protobuf.Timestamp time, String field) {
        return String.valueOf(ConfluenceWriter.epochMillis(time, field));
    }

    @Override
    public void getAuditRetentionPeriod(GetAuditRetentionPeriodRequest request,
            StreamObserver<GetAuditRetentionPeriodResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetAuditRetentionPeriodResponse.newBuilder()
                    .setPeriod(ConfluenceSiteMapper.toRetentionPeriod(
                            session.client.get("/rest/api/audit/retention"))).build());
        });
    }

    @Override
    public void listThemes(ListThemesRequest request, StreamObserver<ListThemesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            walkV1(session, "/rest/api/settings/theme", Map.of(), request.getPageSize(),
                    request.getMaxResults(), 100,
                    node -> observer.onNext(ListThemesResponse.newBuilder()
                            .setTheme(ConfluenceSiteMapper.toTheme(node)).build()), null);
            observer.onCompleted();
        });
    }

    @Override
    public void getGlobalTheme(GetGlobalThemeRequest request,
            StreamObserver<GetGlobalThemeResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetGlobalThemeResponse.newBuilder()
                    .setTheme(ConfluenceSiteMapper.toTheme(
                            session.client.get("/rest/api/settings/theme/selected"))).build());
        });
    }

    @Override
    public void getTheme(GetThemeRequest request, StreamObserver<GetThemeResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetThemeResponse.newBuilder()
                    .setTheme(ConfluenceSiteMapper.toTheme(session.client.get(
                            "/rest/api/settings/theme/"
                                    + ConfluenceWriter.pathId(request.getThemeKey(), "theme_key"))))
                    .build());
        });
    }

    @Override
    public void getSpaceTheme(GetSpaceThemeRequest request,
            StreamObserver<GetSpaceThemeResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetSpaceThemeResponse.newBuilder()
                    .setTheme(ConfluenceSiteMapper.toTheme(session.client.get(
                            ConfluenceWriter.spacePath(request.getSpaceKey()) + "/theme"))).build());
        });
    }

    @Override
    public void getLookAndFeelSettings(GetLookAndFeelSettingsRequest request,
            StreamObserver<GetLookAndFeelSettingsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get("/rest/api/settings/lookandfeel",
                    new Query().put("spaceKey", request.getSpaceKey()).map());
            reply(observer, GetLookAndFeelSettingsResponse.newBuilder()
                    .setSettings(ConfluenceSiteMapper.toLookAndFeelSettings(node)).build());
        });
    }

    @Override
    public void getSystemInfo(GetSystemInfoRequest request,
            StreamObserver<GetSystemInfoResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetSystemInfoResponse.newBuilder()
                    .setInfo(ConfluenceSiteMapper.toSystemInfo(
                            session.client.get("/rest/api/settings/systemInfo"))).build());
        });
    }

    @Override
    public void startBodyConversion(StartBodyConversionRequest request,
            StreamObserver<StartBodyConversionResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            BodyConversionInput input = request.getInput();
            String path = "/rest/api/contentbody/convert/async/"
                    + ConfluenceRoutes.representation(input.getTo());
            Query query = new Query().put("expand", conversionExpand(input.getExpandList()))
                    .put("spaceKeyContext", input.getSpaceKeyContext())
                    .put("contentIdContext", input.getContentIdContext())
                    .flag("allowCache", input.getAllowCache())
                    .put("embeddedContentRender", embeddedRender(input.getEmbeddedContentRender()));
            JsonNode node = session.client.post(path, query.map(),
                    ConfluenceWriter.conversionSource(input, "input"));
            reply(observer, StartBodyConversionResponse.newBuilder()
                    .setAsyncId(asyncId(path, node)).build());
        });
    }

    @Override
    public void getBodyConversion(GetBodyConversionRequest request,
            StreamObserver<GetBodyConversionResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get("/rest/api/contentbody/convert/async/"
                    + ConfluenceWriter.pathId(request.getAsyncId(), "async_id"));
            reply(observer, GetBodyConversionResponse.newBuilder()
                    .setConversion(ConfluenceSiteMapper.toBodyConversion(node)).build());
        });
    }

    @Override
    public void startBodyConversions(StartBodyConversionsRequest request,
            StreamObserver<StartBodyConversionsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            if (request.getInputsCount() == 0 || request.getInputsCount() > BULK_CONVERSION_MAX_INPUTS) {
                throw invalid("inputs must hold 1 to " + BULK_CONVERSION_MAX_INPUTS + " bodies, got "
                        + request.getInputsCount());
            }
            tools.jackson.databind.node.ObjectNode body = JSON.createObjectNode();
            tools.jackson.databind.node.ArrayNode inputs = body.putArray("conversionInputs");
            for (BodyConversionInput input : request.getInputsList()) {
                tools.jackson.databind.node.ObjectNode json = inputs.addObject();
                json.put("to", ConfluenceRoutes.representation(input.getTo()));
                if (input.getAllowCache()) {
                    json.put("allowCache", true);
                }
                if (!input.getSpaceKeyContext().isEmpty()) {
                    json.put("spaceKeyContext", input.getSpaceKeyContext());
                }
                if (!input.getContentIdContext().isEmpty()) {
                    json.put("contentIdContext", input.getContentIdContext());
                }
                String render = embeddedRender(input.getEmbeddedContentRender());
                if (render != null) {
                    json.put("embeddedContentRender", render);
                }
                String expand = conversionExpand(input.getExpandList());
                if (expand != null) {
                    json.put("expand", expand);
                }
                json.set("body", ConfluenceWriter.conversionSource(input, "inputs"));
            }
            String path = "/rest/api/contentbody/convert/async/bulk/tasks";
            StartBodyConversionsResponse.Builder response = StartBodyConversionsResponse.newBuilder();
            for (JsonNode task : requireArray(session.client.post(path, Map.of(), body), path)) {
                response.addAsyncIds(asyncId(path, task));
            }
            reply(observer, response.build());
        });
    }

    @Override
    public void batchGetBodyConversions(BatchGetBodyConversionsRequest request,
            StreamObserver<BatchGetBodyConversionsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<String> ids = distinctNonBlank(request.getAsyncIdsList());
            if (ids.isEmpty() || ids.size() > BULK_CONVERSION_MAX_RESULTS) {
                throw invalid("async_ids must hold 1 to " + BULK_CONVERSION_MAX_RESULTS
                        + " IDs, got " + ids.size());
            }
            String path = "/rest/api/contentbody/convert/async/bulk/tasks";
            BatchGetBodyConversionsResponse.Builder response =
                    BatchGetBodyConversionsResponse.newBuilder();
            for (JsonNode task : requireArray(session.client.getRepeated(path, "ids", ids),
                    path)) {
                response.addConversions(ConfluenceSiteMapper.toBodyConversion(task));
            }
            reply(observer, response.build());
        });
    }

    @Override
    public void getMacroBody(GetMacroBodyRequest request,
            StreamObserver<GetMacroBodyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get(macroPath(request.getContentId(),
                    request.getVersion(), request.getMacroId()));
            reply(observer, GetMacroBodyResponse.newBuilder()
                    .setMacro(ConfluenceSiteMapper.toMacroInstance(node)).build());
        });
    }

    @Override
    public void convertMacroBody(ConvertMacroBodyRequest request,
            StreamObserver<ConvertMacroBodyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = macroPath(request.getContentId(), request.getVersion(),
                    request.getMacroId()) + "/convert/" + ConfluenceRoutes.representation(request.getTo());
            Query query = new Query().put("expand", conversionExpand(request.getExpandList()))
                    .put("spaceKeyContext", request.getSpaceKeyContext())
                    .put("embeddedContentRender", embeddedRender(request.getEmbeddedContentRender()));
            reply(observer, ConvertMacroBodyResponse.newBuilder()
                    .setBody(ConfluenceSiteMapper.toConvertedBody(session.client.get(path, query.map())))
                    .build());
        });
    }

    @Override
    public void startMacroBodyConversion(StartMacroBodyConversionRequest request,
            StreamObserver<StartMacroBodyConversionResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String to = switch (request.getTo()) {
                case BODY_FORMAT_EXPORT_XHTML, BODY_FORMAT_RENDERED_XHTML, BODY_FORMAT_STYLED_XHTML ->
                        ConfluenceRoutes.representation(request.getTo());
                default -> throw invalid("to must be EXPORT_XHTML, RENDERED_XHTML or STYLED_XHTML");
            };
            String path = macroPath(request.getContentId(), request.getVersion(),
                    request.getMacroId()) + "/convert/async/" + to;
            Query query = new Query().put("expand", conversionExpand(request.getExpandList()))
                    .flag("allowCache", request.getAllowCache())
                    .put("spaceKeyContext", request.getSpaceKeyContext())
                    .put("embeddedContentRender", embeddedRender(request.getEmbeddedContentRender()));
            reply(observer, StartMacroBodyConversionResponse.newBuilder()
                    .setAsyncId(asyncId(path, session.client.get(path, query.map()))).build());
        });
    }

    /** The v1 route of one macro of a version of a piece of content. */
    private static String macroPath(String contentId, int version, String macroId) {
        if (version < 0) {
            throw invalid("version must not be negative, got " + version);
        }
        return "/rest/api/content/" + ConfluenceWriter.pathId(contentId, "content_id") + "/history/"
                + version + "/macro/id/" + ConfluenceWriter.pathId(macroId, "macro_id");
    }

    /** The task ID a conversion start answers. */
    private static String asyncId(String route, JsonNode node) throws IOException {
        String id = node.path("asyncId").asString("");
        if (id.isEmpty()) {
            throw ConfluenceClient.MalformedResponseException.missing(route, "asyncId", node);
        }
        return id;
    }

    /** The {@code expand} value of a conversion; {@code null} for none. */
    private static String conversionExpand(List<ConvertedBodyExpansion> expand) {
        List<String> names = new ArrayList<>();
        expand.forEach(expansion -> names.add(expansionName(expansion)));
        return names.isEmpty() ? null : String.join(",", names);
    }

    private static String expansionName(ConvertedBodyExpansion expansion) {
        return switch (expansion) {
            case CONVERTED_BODY_EXPANSION_EMBEDDED_CONTENT -> "embeddedContent";
            case CONVERTED_BODY_EXPANSION_MEDIA_TOKEN -> "mediaToken";
            case CONVERTED_BODY_EXPANSION_UNSPECIFIED, UNRECOGNIZED ->
                    throw invalid("expand holds a value that is not a known expansion");
            default -> "webresource." + expansion.name()
                    .substring("CONVERTED_BODY_EXPANSION_".length()).toLowerCase(Locale.ROOT)
                    .replace('_', '.');
        };
    }

    private static String embeddedRender(EmbeddedContentRender render) {
        return switch (render) {
            case EMBEDDED_CONTENT_RENDER_UNSPECIFIED -> null;
            case EMBEDDED_CONTENT_RENDER_CURRENT -> "current";
            case EMBEDDED_CONTENT_RENDER_VERSION_AT_SAVE -> "version-at-save";
            case UNRECOGNIZED -> throw invalid("embedded_content_render is not a known value");
        };
    }

    @Override
    public void getContentViews(GetContentViewsRequest request,
            StreamObserver<GetContentViewsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = analytics(session, request.getContentId(), "views",
                    request.hasFromDate() ? request.getFromDate() : null);
            reply(observer, GetContentViewsResponse.newBuilder()
                    .setContentId(ConfluenceMapper.scalar(node.path("id")))
                    .setCount(node.path("count").asLong(0L)).build());
        });
    }

    @Override
    public void getContentViewers(GetContentViewersRequest request,
            StreamObserver<GetContentViewersResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = analytics(session, request.getContentId(), "viewers",
                    request.hasFromDate() ? request.getFromDate() : null);
            reply(observer, GetContentViewersResponse.newBuilder()
                    .setContentId(ConfluenceMapper.scalar(node.path("id")))
                    .setCount(node.path("count").asLong(0L)).build());
        });
    }

    /** One count of the analytics routes; a count that is no number fails the read. */
    private static JsonNode analytics(Session session, String contentId, String what,
            com.google.protobuf.Timestamp from) throws IOException, InterruptedException {
        String path = "/rest/api/analytics/content/"
                + ConfluenceWriter.pathId(contentId, "content_id") + "/" + what;
        JsonNode node = session.client.get(path, new Query().put("fromDate", from == null ? null
                : ConfluenceWriter.instant(from, "from_date").toString()).map());
        if (!node.path("count").isNumber()) {
            throw ConfluenceClient.MalformedResponseException.missing(path, "count", node);
        }
        return node;
    }

    /** The JSON array a v1 route answers; a {@link ConfluenceClient.MalformedResponseException} otherwise. */
    private static JsonNode requireArray(JsonNode body, String route) throws IOException {
        if (body == null || !body.isArray()) {
            throw ConfluenceClient.MalformedResponseException.missing(route, "a JSON array", body);
        }
        return body;
    }

    /**
     * Walks a v1 offset-paged list ({@code start}/{@code limit}), handing
     * each result to {@code onNode}, until a page holds fewer results than
     * the limit Confluence says it applied, or {@code maxResults} were sent.
     *
     * @param pageSize the request's page size; 0 = {@code defaultLimit}
     * @param maxResults the most results to send; 0 = all
     * @param defaultLimit the route's documented default limit
     * @param onFirstPage given the first page's answer before its results; may be {@code null}
     */
    private void walkV1(Session session, String path, Map<String, String> query, int pageSize,
            int maxResults, int defaultLimit, Consumer<JsonNode> onNode,
            Consumer<JsonNode> onFirstPage) throws IOException, InterruptedException {
        if (pageSize < 0) {
            throw invalid("page_size must not be negative, got " + pageSize);
        }
        if (maxResults < 0) {
            throw invalid("max_results must not be negative, got " + maxResults);
        }
        int limit = pageSize == 0 ? defaultLimit : pageSize;
        int sent = 0;
        for (int start = 0; ; ) {
            requireNotCancelled();
            Map<String, String> params = new java.util.TreeMap<>(query);
            params.put("start", String.valueOf(start));
            params.put("limit", String.valueOf(limit));
            JsonNode page = session.client.getList(path, params);
            JsonNode results = page.path("results");
            if (start == 0 && onFirstPage != null) {
                onFirstPage.accept(page);
            }
            for (JsonNode node : results) {
                if (maxResults > 0 && sent >= maxResults) {
                    return;
                }
                onNode.accept(node);
                sent++;
            }
            if (lastOffsetPage(page, limit)) {
                return;
            }
            start += results.size();
        }
    }

    // ======================================================================
    // CONTENT
    // ======================================================================

    @Override
    public void resolveContentTypes(ResolveContentTypesRequest request,
            StreamObserver<ResolveContentTypesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<String> ids = distinctNonBlank(request.getIdsList());
            ResolveContentTypesResponse.Builder response = ResolveContentTypesResponse.newBuilder();
            for (int from = 0; from < ids.size(); from += CONVERT_IDS_MAX_IDS) {
                tools.jackson.databind.node.ObjectNode body = JSON.createObjectNode();
                tools.jackson.databind.node.ArrayNode contentIds = body.putArray("contentIds");
                ids.subList(from, Math.min(ids.size(), from + CONVERT_IDS_MAX_IDS))
                        .forEach(contentIds::add);
                JsonNode results = session.client.post("/api/v2/content/convert-ids-to-types", body)
                        .path("results");
                for (Map.Entry<String, JsonNode> entry : results.properties()) {
                    String wire = entry.getValue().asString("");
                    if (wire.isEmpty()) {
                        continue;
                    }
                    ResolvedContentType.Builder resolved = ResolvedContentType.newBuilder()
                            .setId(entry.getKey());
                    ContentType type = contentType(wire);
                    if (type == ContentType.CONTENT_TYPE_UNSPECIFIED) {
                        resolved.setCustomType(wire);
                    } else {
                        resolved.setType(type);
                    }
                    response.addResults(resolved);
                }
            }
            reply(observer, response.build());
        });
    }

    /** A v2 content type string to the built-in kind; UNSPECIFIED for custom content types. */
    static ContentType contentType(String wire) {
        return switch (wire) {
            case "page" -> ContentType.CONTENT_TYPE_PAGE;
            case "blogpost" -> ContentType.CONTENT_TYPE_BLOG_POST;
            case "attachment" -> ContentType.CONTENT_TYPE_ATTACHMENT;
            case "footer-comment" -> ContentType.CONTENT_TYPE_FOOTER_COMMENT;
            case "inline-comment" -> ContentType.CONTENT_TYPE_INLINE_COMMENT;
            case "whiteboard" -> ContentType.CONTENT_TYPE_WHITEBOARD;
            case "database" -> ContentType.CONTENT_TYPE_DATABASE;
            case "folder" -> ContentType.CONTENT_TYPE_FOLDER;
            case "embed" -> ContentType.CONTENT_TYPE_SMART_LINK;
            default -> ContentType.CONTENT_TYPE_UNSPECIFIED;
        };
    }

    // ======================================================================
    // FULL READ SURFACE: version details, likes, operations, properties by
    // id, app properties, space permission catalogue and transitions, admin
    // key, email access check
    // ======================================================================

    /** Content kinds with a {@code /versions/{version-number}} route. */
    private static final Set<ContentType> VERSIONED = java.util.EnumSet.of(
            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
            ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_FOOTER_COMMENT,
            ContentType.CONTENT_TYPE_INLINE_COMMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT);
    /** Content kinds with {@code /likes/users} and {@code /likes/count} routes. */
    private static final Set<ContentType> LIKEABLE = java.util.EnumSet.of(
            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
            ContentType.CONTENT_TYPE_FOOTER_COMMENT, ContentType.CONTENT_TYPE_INLINE_COMMENT);
    /** Content kinds with an {@code /operations} route (every built-in kind). */
    private static final Set<ContentType> OPERABLE = java.util.EnumSet.of(
            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
            ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT,
            ContentType.CONTENT_TYPE_FOOTER_COMMENT, ContentType.CONTENT_TYPE_INLINE_COMMENT,
            ContentType.CONTENT_TYPE_WHITEBOARD, ContentType.CONTENT_TYPE_DATABASE,
            ContentType.CONTENT_TYPE_FOLDER, ContentType.CONTENT_TYPE_SMART_LINK);
    /** Content kinds with a {@code /properties} route (comments share {@code /comments}). */
    private static final Set<ContentType> PROPERTY_HOLDERS = java.util.EnumSet.of(
            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
            ContentType.CONTENT_TYPE_ATTACHMENT, ContentType.CONTENT_TYPE_CUSTOM_CONTENT,
            ContentType.CONTENT_TYPE_WHITEBOARD, ContentType.CONTENT_TYPE_DATABASE,
            ContentType.CONTENT_TYPE_FOLDER, ContentType.CONTENT_TYPE_SMART_LINK);

    @Override
    public void getVersion(GetVersionRequest request, StreamObserver<GetVersionResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            if (request.getNumber() <= 0) {
                throw invalid("number must be a positive version number");
            }
            String path = ConfluenceRoutes.contentPath(request.getContent(), VERSIONED, "GetVersion")
                    + "/versions/" + request.getNumber();
            reply(observer, GetVersionResponse.newBuilder().setVersion(requireValid(
                    session.mapper.toDetailedVersion(session.client.get(path)))).build());
        });
    }

    @Override
    public void listLikes(ListLikesRequest request, StreamObserver<ListLikesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceRoutes.contentPath(request.getContent(), LIKEABLE, "ListLikes")
                    + "/likes/users";
            stream(session, path, limit(session), observer, node -> ListLikesResponse.newBuilder()
                    .setLike(requireValid(session.mapper.toLike(node))).build());
        });
    }

    @Override
    public void getLikeCount(GetLikeCountRequest request,
            StreamObserver<GetLikeCountResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceRoutes.contentPath(request.getContent(), LIKEABLE, "GetLikeCount")
                    + "/likes/count";
            JsonNode count = session.client.get(path).path("count");
            if (!count.isIntegralNumber()) {
                throw Status.INTERNAL.withDescription("GET " + path + " answered without an integer count")
                        .asRuntimeException();
            }
            reply(observer, GetLikeCountResponse.newBuilder().setCount(count.longValue()).build());
        });
    }

    @Override
    public void listOperations(ListOperationsRequest request,
            StreamObserver<ListOperationsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = switch (request.getTargetCase()) {
                case CONTENT -> ConfluenceRoutes.contentPath(request.getContent(), OPERABLE,
                        "ListOperations");
                case SPACE_ID -> "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id");
                case TARGET_NOT_SET -> throw invalid("content or space_id is required");
            };
            reply(observer, ListOperationsResponse.newBuilder().addAllOperations(
                    session.mapper.toOperations(session.client.get(path + "/operations"))).build());
        });
    }

    @Override
    public void getContentProperty(GetContentPropertyRequest request,
            StreamObserver<GetContentPropertyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            ContentRef content = request.getContent();
            String path;
            if (content.getType() == ContentType.CONTENT_TYPE_FOOTER_COMMENT
                    || content.getType() == ContentType.CONTENT_TYPE_INLINE_COMMENT) {
                // Both comment kinds share one properties route.
                path = "/api/v2/comments/" + requireId(content.getId(), "content id");
            } else {
                path = ConfluenceRoutes.contentPath(content, PROPERTY_HOLDERS, "GetContentProperty");
            }
            JsonNode node = session.client.get(path + "/properties/"
                    + requireId(request.getPropertyId(), "property_id"));
            reply(observer, GetContentPropertyResponse.newBuilder()
                    .setProperty(requireValid(session.mapper.toContentProperty(node))).build());
        });
    }

    @Override
    public void getSpaceProperty(GetSpacePropertyRequest request,
            StreamObserver<GetSpacePropertyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get("/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                    + "/properties/" + requireId(request.getPropertyId(), "property_id"));
            reply(observer, GetSpacePropertyResponse.newBuilder()
                    .setProperty(requireValid(session.mapper.toSpaceProperty(node))).build());
        });
    }

    @Override
    public void listAppProperties(ListAppPropertiesRequest request,
            StreamObserver<ListAppPropertiesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/app/properties", limit(session), observer, node ->
                    ListAppPropertiesResponse.newBuilder()
                            .setProperty(requireValid(session.mapper.toAppProperty(node))).build());
        });
    }

    @Override
    public void getAppProperty(GetAppPropertyRequest request,
            StreamObserver<GetAppPropertyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String key = java.net.URLEncoder.encode(requireId(request.getKey(), "key"),
                    java.nio.charset.StandardCharsets.UTF_8).replace("+", "%20");
            JsonNode node = session.client.get("/api/v2/app/properties/" + key);
            reply(observer, GetAppPropertyResponse.newBuilder()
                    .setProperty(requireValid(session.mapper.toAppProperty(node))).build());
        });
    }

    @Override
    public void getSpaceRole(GetSpaceRoleRequest request, StreamObserver<GetSpaceRoleResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get("/api/v2/space-roles/" + requireId(request.getId(), "id"));
            reply(observer, GetSpaceRoleResponse.newBuilder()
                    .setRole(session.mapper.toSpaceRole(node)).build());
        });
    }

    @Override
    public void listSpacePermissions(ListSpacePermissionsRequest request,
            StreamObserver<ListSpacePermissionsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/space-permissions", limit(session), observer, node ->
                    ListSpacePermissionsResponse.newBuilder()
                            .setPermission(session.mapper.toSpacePermission(node)).build());
        });
    }

    /**
     * The combinations route pages through a body-level {@code cursor}
     * (not {@code _links.next}): each page's cursor is sent back as the
     * {@code cursor} query parameter until the API answers none.
     */
    @Override
    public void listSpacePermissionTransitionCombinations(
            ListSpacePermissionTransitionCombinationsRequest request,
            StreamObserver<ListSpacePermissionTransitionCombinationsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = "/api/v2/space-permissions/transition/combinations";
            Set<String> seen = new java.util.HashSet<>();
            String cursor = null;
            do {
                Query query = limit(session).put("cursor", cursor);
                JsonNode page = session.client.getList(path, query.map());
                com.google.protobuf.Timestamp generatedAt =
                        ConfluenceMapper.timestamp(page.path("generatedAt").asString(""));
                for (JsonNode node : page.path("results")) {
                    ListSpacePermissionTransitionCombinationsResponse.Builder out =
                            ListSpacePermissionTransitionCombinationsResponse.newBuilder()
                                    .setCombination(session.mapper.toBulkTransitionCombination(node));
                    if (generatedAt != null) {
                        out.setGeneratedAt(generatedAt);
                    }
                    observer.onNext(out.build());
                }
                JsonNode next = page.path("cursor");
                cursor = next.isString() && !next.asString().isBlank() ? next.asString() : null;
                if (cursor != null && !seen.add(cursor)) {
                    throw Status.INTERNAL.withDescription("GET " + path
                            + " repeated the cursor " + cursor + "; refusing to loop").asRuntimeException();
                }
            } while (cursor != null);
            observer.onCompleted();
        });
    }

    @Override
    public void getSpacePermissionTransitionTask(GetSpacePermissionTransitionTaskRequest request,
            StreamObserver<GetSpacePermissionTransitionTaskResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client.get("/api/v2/space-permissions/transition/tasks/"
                    + requireId(request.getTaskId(), "task_id"));
            reply(observer, GetSpacePermissionTransitionTaskResponse.newBuilder()
                    .setTask(requireValid(session.mapper.toBulkTransitionTaskStatus(node))).build());
        });
    }

    @Override
    public void getAdminKey(GetAdminKeyRequest request, StreamObserver<GetAdminKeyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetAdminKeyResponse.newBuilder().setAdminKey(requireValid(
                    session.mapper.toAdminKey(session.client.get("/api/v2/admin-key")))).build());
        });
    }

    @Override
    public void searchContent(SearchContentRequest request,
            StreamObserver<SearchContentResponse> observer) {
        handle(observer, () -> {
            Map<String, String> query = CqlSearch.contentQuery(request);
            Session session = session(request.getConnectionId());
            CqlSearch search = new CqlSearch(session.client, session.mapper);
            searchPages(search, CqlSearch.CONTENT_ROUTE, query, request.getCursor(),
                    request.getMaxResults(),
                    node -> observer.onNext(SearchContentResponse.newBuilder()
                            .setResult(search.toResult(node)).build()),
                    page -> observer.onNext(SearchContentResponse.newBuilder().setPage(page).build()));
            observer.onCompleted();
        });
    }

    @Override
    public void searchUsers(SearchUsersRequest request,
            StreamObserver<SearchUsersResponse> observer) {
        handle(observer, () -> {
            Map<String, String> query = CqlSearch.userQuery(request);
            Session session = session(request.getConnectionId());
            CqlSearch search = new CqlSearch(session.client, session.mapper);
            searchPages(search, CqlSearch.USER_ROUTE, query, "", request.getMaxResults(),
                    node -> observer.onNext(SearchUsersResponse.newBuilder()
                            .setResult(search.toResult(node)).build()),
                    page -> observer.onNext(SearchUsersResponse.newBuilder().setPage(page).build()));
            observer.onCompleted();
        });
    }

    /**
     * Streams the results of a search page by page, each page followed by
     * its {@link SearchPage}, until the last page or {@code maxResults}
     * results (0 = no cap).
     */
    private static void searchPages(CqlSearch search, String route, Map<String, String> query,
            String cursor, int maxResults, Consumer<JsonNode> onResult, Consumer<SearchPage> onPage)
            throws IOException, InterruptedException {
        long[] sent = {0};
        search.walk(route, query, cursor, (results, page) -> {
            requireNotCancelled();
            for (JsonNode node : results) {
                if (maxResults > 0 && sent[0] == maxResults) {
                    break;
                }
                onResult.accept(node);
                sent[0]++;
            }
            onPage.accept(page);
            return maxResults == 0 || sent[0] < maxResults;
        });
    }

    @Override
    public void checkAccessByEmail(CheckAccessByEmailRequest request,
            StreamObserver<CheckAccessByEmailResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<String> emails = distinctNonBlank(request.getEmailsList());
            CheckAccessByEmailResponse.Builder response = CheckAccessByEmailResponse.newBuilder();
            for (int from = 0; from < emails.size(); from += CHECK_ACCESS_MAX_EMAILS) {
                tools.jackson.databind.node.ObjectNode body = JSON.createObjectNode();
                tools.jackson.databind.node.ArrayNode chunk = body.putArray("emails");
                emails.subList(from, Math.min(emails.size(), from + CHECK_ACCESS_MAX_EMAILS))
                        .forEach(chunk::add);
                JsonNode result = session.client.post("/api/v2/user/access/check-access-by-email", body);
                result.path("emailsWithoutAccess").forEach(email -> {
                    if (email.isString()) {
                        response.addEmailsWithoutAccess(email.asString());
                    }
                });
                result.path("invalidEmails").forEach(email -> {
                    if (email.isString()) {
                        response.addInvalidEmails(email.asString());
                    }
                });
            }
            reply(observer, response.build());
        });
    }

    // ======================================================================
    // SYNC AND PROBE
    // ======================================================================

    /** A crawler over the connection's credentials that emits to {@code sink}. */
    ConfluenceCrawler crawler(String connectionId, ChangeSink sink) {
        Session session = session(connectionId);
        return new ConfluenceCrawler(session.config, session.client, sink, limits.crawlWorkers());
    }

    /** The space keys a Sync of {@code request} covers; empty = every space. */
    List<String> spaceScope(SyncRequest request) {
        if (!request.getSpaceKeysList().isEmpty()) {
            return request.getSpaceKeysList();
        }
        ConfluenceConnectorConfig config = session(request.getConnectionId()).config;
        return config.hasSpaceAllowlist() ? List.copyOf(config.spaces()) : List.of();
    }

    @Override
    public void sync(SyncRequest request, StreamObserver<SyncResponse> observer) {
        sync(request, observer, null);
    }

    /**
     * A Sync whose passes find deletes by absence against {@code inventory}
     * ({@link ConfluenceCrawler#reconcileWith}); {@code null} = none.
     */
    void sync(SyncRequest request, StreamObserver<SyncResponse> observer,
            ContentInventory inventory) {
        try {
            Session session = session(request.getConnectionId());
            ConfluenceConnectorConfig effective = request.getSpaceKeysList().isEmpty()
                    ? session.config
                    : new ConfluenceConnectorConfig(session.config.baseUrl(), session.config.email(),
                            session.config.apiToken(), request.getSpaceKeysList(),
                            session.config.pageSize(), session.config.bodyFormat(),
                            session.config.maxAttachmentBytes());
            Object lock = new Object();
            AtomicReference<String> runId = new AtomicReference<>("");
            ChangeSink observerSink = new ChangeSink() {
                @Override
                public void emit(ConfluenceChange change) {
                    runId.compareAndSet("", change.getCursor());
                    ConfluenceChange out = request.getIncludeBodies() ? change : stripBodies(change);
                    VALIDATOR.requireValid(out);
                    synchronized (lock) {
                        observer.onNext(SyncResponse.newBuilder().setChange(out).build());
                    }
                }

                @Override
                public void snapshot(ConfluenceSnapshot snapshot) {
                    VALIDATOR.requireValid(snapshot);
                    synchronized (lock) {
                        observer.onNext(SyncResponse.newBuilder().setSnapshot(snapshot).build());
                    }
                }
            };
            List<ChangeSink> extras = new ArrayList<>();
            extras.add(observerSink);
            if (ledgerSink != null) {
                // The ledger reconciles only on a full sweep, see below.
                extras.add(ledgerSink.boundTo(session.connectionId));
            }
            OutputChangeSink runtimeOutput = bindOutput(session);
            if (runtimeOutput != null) {
                extras.add(runtimeOutput);
            }
            if (downstream != null) {
                extras.add(downstream.forConnection(session.connectionId));
            }
            ChangeSink sink = extras.size() == 1 ? extras.get(0) : new CompositeChangeSink(extras);
            ConfluenceCrawler crawler = new ConfluenceCrawler(effective, session.client, sink,
                    limits.crawlWorkers());
            if (inventory != null) {
                crawler.reconcileWith(inventory);
            }
            try {
                String resumeCursor;
                if (request.getSinceCursor().isBlank()) {
                    resumeCursor = crawler.crawl();
                    // A crawl of a requested subset of spaces cannot prove
                    // absence outside those spaces: only a crawl of all the
                    // connection covers is a full sweep, which lets the
                    // ledger soft-delete the rows it did not see and the
                    // outputs drop the records it did not emit. A crawl
                    // that emitted nothing at all proves nothing either.
                    boolean fullSweep = request.getSpaceKeysList().isEmpty()
                            && !runId.get().isEmpty();
                    sink.completeRun(runId.get(), fullSweep);
                } else {
                    resumeCursor = crawler.crawlIncremental(request.getSinceCursor(),
                            request.getCqlChangeStep());
                    // The outputs still write their end-of-run artifacts for
                    // an incremental pass; nothing is reconciled.
                    sink.completeRun(request.getSinceCursor(), false);
                }
                synchronized (lock) {
                    observer.onNext(SyncResponse.newBuilder().setResumeCursor(resumeCursor).build());
                    observer.onCompleted();
                }
            } finally {
                if (runtimeOutput != null) {
                    runtimeOutput.close();
                }
            }
        } catch (Throwable t) {
            fail(observer, t);
        }
    }

    @Override
    public void probeConnection(ProbeConnectionRequest request,
            StreamObserver<ProbeConnectionResponse> observer) {
        String connectionId = request.getConnectionId();
        try {
            Session session;
            if (!request.getBaseUrl().isBlank() && !request.getEmail().isBlank()
                    && !request.getToken().isBlank()) {
                ConfluenceConnectorConfig inline = ConfluenceConnectorConfig.builder()
                        .baseUrl(request.getBaseUrl())
                        .email(request.getEmail())
                        .apiToken(request.getToken())
                        .build();
                session = new Session(connectionId, inline, newClient(inline),
                        new ConfluenceMapper(inline.baseUrl()),
                        ConnectionOutput.getDefaultInstance());
            } else {
                session = session(connectionId);
            }
            int cap = request.getLimit() > 0 ? request.getLimit() : 5;
            List<String> keys = new ArrayList<>();
            try {
                walk(session, "/api/v2/spaces", Map.of(
                        "limit", String.valueOf(session.config.pageSize()),
                        "description-format", "view"), node -> {
                    if (keys.size() < cap) {
                        Space space = requireValid(session.mapper.toSpace(node));
                        keys.add(space.getKey().isBlank() ? space.getId() : space.getKey());
                    }
                }, () -> keys.size() >= cap);
            } catch (IOException e) {
                // The probe itself ran; per the ProbeConnectionResponse contract
                // a bad token or unreachable Confluence is an ok=false result,
                // not an rpc failure. Only catalog-resolution problems (unknown
                // connection, wrong kind, missing credentials) fail the rpc.
                recordProbe(connectionId, false, String.valueOf(e.getMessage()));
                observer.onNext(ProbeConnectionResponse.newBuilder()
                        .setOk(false)
                        .setConnectionId(connectionId)
                        .setErrorMessage(String.valueOf(e.getMessage()))
                        .build());
                observer.onCompleted();
                return;
            }
            recordProbe(connectionId, true, null);
            observer.onNext(ProbeConnectionResponse.newBuilder()
                    .setOk(true)
                    .setConnectionId(connectionId)
                    .addAllSpaceKeys(keys)
                    .build());
            observer.onCompleted();
        } catch (Throwable t) {
            recordProbe(connectionId, false, String.valueOf(t.getMessage()));
            fail(observer, t);
        }
    }

    private void recordProbe(String connectionId, boolean ok, String errorMessage) {
        if (connections == null || connectionId.isBlank()) {
            return;
        }
        try {
            RecordProbeRequest.Builder record = RecordProbeRequest.newBuilder()
                    .setConnectionId(connectionId)
                    .setOk(ok);
            if (!ok) {
                record.setErrorMessage(errorMessage);
            }
            connections.recordProbe(record.build());
        } catch (RuntimeException ignored) {
            // catalog update is best-effort
        }
    }

    /** The smaller of two caps where 0 (or less) means "no cap". */
    private static long tighterCap(long a, long b) {
        if (a <= 0) {
            return Math.max(b, 0);
        }
        return b <= 0 ? a : Math.min(a, b);
    }

    /**
     * Inlines the binary. Fails with FAILED_PRECONDITION when it is above
     * {@code cap} (0 means no cap) or cannot fit in one reply: on the
     * declared {@code file_size}, then on the download's declared length
     * before any byte is read, then on the bytes read.
     */
    private static Attachment withContent(Session session, Attachment attachment, long cap)
            throws IOException, InterruptedException {
        long room = inlineRoom(attachment);
        long limit = cap > 0 ? Math.min(cap, room) : room;
        String bound = limit < room ? "the " + limit + " byte inline cap"
                : "the " + limit + " bytes one reply can hold";
        if (attachment.getFileSize() > limit) {
            throw tooLargeToInline(attachment,
                    "is " + attachment.getFileSize() + " bytes, above " + bound);
        }
        if (attachment.getDownloadUrl().isBlank()) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("attachment " + attachment.getId() + " has no download link")
                    .asRuntimeException();
        }
        byte[] bytes;
        ConfluenceClient.StreamedBinary binary = session.client.openAttachmentStream(
                attachment.getDownloadUrl());
        try (java.io.InputStream in = binary.body()) {
            if (binary.contentLength() > limit) {
                throw tooLargeToInline(attachment,
                        "downloads as " + binary.contentLength() + " bytes, above " + bound);
            }
            bytes = in.readNBytes((int) (limit + 1));
        }
        if (bytes.length > limit) {
            throw tooLargeToInline(attachment, "downloaded past " + bound);
        }
        return attachment.toBuilder().setContent(ByteString.copyFrom(bytes)).build();
    }

    /** The most content bytes a {@code GetAttachmentResponse} carrying {@code attachment} can hold. */
    private static long inlineRoom(Attachment attachment) {
        int length = CodedOutputStream.computeUInt32SizeNoTag(Integer.MAX_VALUE);
        return MAX_MESSAGE_BYTES - attachment.getSerializedSize()
                - CodedOutputStream.computeTagSize(Attachment.CONTENT_FIELD_NUMBER) - length
                - CodedOutputStream.computeTagSize(GetAttachmentResponse.ATTACHMENT_FIELD_NUMBER)
                - length;
    }

    private static io.grpc.StatusRuntimeException tooLargeToInline(Attachment attachment,
            String why) {
        return Status.FAILED_PRECONDITION
                .withDescription("attachment " + attachment.getId() + " " + why
                        + "; use DownloadAttachment instead")
                .asRuntimeException();
    }

    // ======================================================================
    // WRITES
    // ======================================================================

    /** Runs one unary write on the connection its request names. */
    private <Q extends Message, R> void write(Q request, StreamObserver<R> observer,
            ConfluenceWriter.Op<Q, R> op) {
        handle(observer, () -> reply(observer, op.apply(sessionOf(request), request)));
    }

    /** The session of the connection a write request names. */
    private Session sessionOf(Message request) {
        return session((String) request.getField(
                request.getDescriptorForType().findFieldByName("connection_id")));
    }

    @Override
    public void createPage(CreatePageRequest request, StreamObserver<CreatePageResponse> observer) {
        write(request, observer, ConfluenceWriter::createPage);
    }

    @Override
    public void updatePage(UpdatePageRequest request, StreamObserver<UpdatePageResponse> observer) {
        write(request, observer, ConfluenceWriter::updatePage);
    }

    @Override
    public void deletePage(DeletePageRequest request, StreamObserver<DeletePageResponse> observer) {
        write(request, observer, ConfluenceWriter::deletePage);
    }

    @Override
    public void updatePageTitle(UpdatePageTitleRequest request,
            StreamObserver<UpdatePageTitleResponse> observer) {
        write(request, observer, ConfluenceWriter::updatePageTitle);
    }

    @Override
    public void copyPage(CopyPageRequest request, StreamObserver<CopyPageResponse> observer) {
        write(request, observer, ConfluenceWriter::copyPage);
    }

    @Override
    public void copyPageHierarchy(CopyPageHierarchyRequest request,
            StreamObserver<CopyPageHierarchyResponse> observer) {
        write(request, observer, ConfluenceWriter::copyPageHierarchy);
    }

    @Override
    public void archivePages(ArchivePagesRequest request,
            StreamObserver<ArchivePagesResponse> observer) {
        write(request, observer, ConfluenceWriter::archivePages);
    }

    @Override
    public void createGroup(CreateGroupRequest request,
            StreamObserver<CreateGroupResponse> observer) {
        write(request, observer, ConfluenceWriter::createGroup);
    }

    @Override
    public void deleteGroup(DeleteGroupRequest request,
            StreamObserver<DeleteGroupResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteGroup);
    }

    @Override
    public void addGroupMember(AddGroupMemberRequest request,
            StreamObserver<AddGroupMemberResponse> observer) {
        write(request, observer, ConfluenceWriter::addGroupMember);
    }

    @Override
    public void removeGroupMember(RemoveGroupMemberRequest request,
            StreamObserver<RemoveGroupMemberResponse> observer) {
        write(request, observer, ConfluenceWriter::removeGroupMember);
    }

    @Override
    public void createBlogPost(CreateBlogPostRequest request,
            StreamObserver<CreateBlogPostResponse> observer) {
        write(request, observer, ConfluenceWriter::createBlogPost);
    }

    @Override
    public void updateBlogPost(UpdateBlogPostRequest request,
            StreamObserver<UpdateBlogPostResponse> observer) {
        write(request, observer, ConfluenceWriter::updateBlogPost);
    }

    @Override
    public void deleteBlogPost(DeleteBlogPostRequest request,
            StreamObserver<DeleteBlogPostResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteBlogPost);
    }

    @Override
    public void createFooterComment(CreateFooterCommentRequest request,
            StreamObserver<CreateFooterCommentResponse> observer) {
        write(request, observer, ConfluenceWriter::createFooterComment);
    }

    @Override
    public void updateFooterComment(UpdateFooterCommentRequest request,
            StreamObserver<UpdateFooterCommentResponse> observer) {
        write(request, observer, ConfluenceWriter::updateFooterComment);
    }

    @Override
    public void deleteFooterComment(DeleteFooterCommentRequest request,
            StreamObserver<DeleteFooterCommentResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteFooterComment);
    }

    @Override
    public void createInlineComment(CreateInlineCommentRequest request,
            StreamObserver<CreateInlineCommentResponse> observer) {
        write(request, observer, ConfluenceWriter::createInlineComment);
    }

    @Override
    public void updateInlineComment(UpdateInlineCommentRequest request,
            StreamObserver<UpdateInlineCommentResponse> observer) {
        write(request, observer, ConfluenceWriter::updateInlineComment);
    }

    @Override
    public void deleteInlineComment(DeleteInlineCommentRequest request,
            StreamObserver<DeleteInlineCommentResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteInlineComment);
    }

    @Override
    public void createCustomContent(CreateCustomContentRequest request,
            StreamObserver<CreateCustomContentResponse> observer) {
        write(request, observer, ConfluenceWriter::createCustomContent);
    }

    @Override
    public void updateCustomContent(UpdateCustomContentRequest request,
            StreamObserver<UpdateCustomContentResponse> observer) {
        write(request, observer, ConfluenceWriter::updateCustomContent);
    }

    @Override
    public void deleteCustomContent(DeleteCustomContentRequest request,
            StreamObserver<DeleteCustomContentResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteCustomContent);
    }

    @Override
    public void createDatabase(CreateDatabaseRequest request,
            StreamObserver<CreateDatabaseResponse> observer) {
        write(request, observer, ConfluenceWriter::createDatabase);
    }

    @Override
    public void deleteDatabase(DeleteDatabaseRequest request,
            StreamObserver<DeleteDatabaseResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteDatabase);
    }

    @Override
    public void createFolder(CreateFolderRequest request,
            StreamObserver<CreateFolderResponse> observer) {
        write(request, observer, ConfluenceWriter::createFolder);
    }

    @Override
    public void deleteFolder(DeleteFolderRequest request,
            StreamObserver<DeleteFolderResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteFolder);
    }

    @Override
    public void createWhiteboard(CreateWhiteboardRequest request,
            StreamObserver<CreateWhiteboardResponse> observer) {
        write(request, observer, ConfluenceWriter::createWhiteboard);
    }

    @Override
    public void deleteWhiteboard(DeleteWhiteboardRequest request,
            StreamObserver<DeleteWhiteboardResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteWhiteboard);
    }

    @Override
    public void createSmartLink(CreateSmartLinkRequest request,
            StreamObserver<CreateSmartLinkResponse> observer) {
        write(request, observer, ConfluenceWriter::createSmartLink);
    }

    @Override
    public void deleteSmartLink(DeleteSmartLinkRequest request,
            StreamObserver<DeleteSmartLinkResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteSmartLink);
    }

    @Override
    public void deleteAttachment(DeleteAttachmentRequest request,
            StreamObserver<DeleteAttachmentResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteAttachment);
    }

    @Override
    public void createSpace(CreateSpaceRequest request,
            StreamObserver<CreateSpaceResponse> observer) {
        write(request, observer, ConfluenceWriter::createSpace);
    }

    @Override
    public void updateTask(UpdateTaskRequest request, StreamObserver<UpdateTaskResponse> observer) {
        write(request, observer, ConfluenceWriter::updateTask);
    }

    @Override
    public void createContentProperty(CreateContentPropertyRequest request,
            StreamObserver<CreateContentPropertyResponse> observer) {
        write(request, observer, ConfluenceWriter::createContentProperty);
    }

    @Override
    public void updateContentProperty(UpdateContentPropertyRequest request,
            StreamObserver<UpdateContentPropertyResponse> observer) {
        write(request, observer, ConfluenceWriter::updateContentProperty);
    }

    @Override
    public void deleteContentProperty(DeleteContentPropertyRequest request,
            StreamObserver<DeleteContentPropertyResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteContentProperty);
    }

    @Override
    public void createSpaceProperty(CreateSpacePropertyRequest request,
            StreamObserver<CreateSpacePropertyResponse> observer) {
        write(request, observer, ConfluenceWriter::createSpaceProperty);
    }

    @Override
    public void updateSpaceProperty(UpdateSpacePropertyRequest request,
            StreamObserver<UpdateSpacePropertyResponse> observer) {
        write(request, observer, ConfluenceWriter::updateSpaceProperty);
    }

    @Override
    public void deleteSpaceProperty(DeleteSpacePropertyRequest request,
            StreamObserver<DeleteSpacePropertyResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteSpaceProperty);
    }

    @Override
    public void setAppProperty(SetAppPropertyRequest request,
            StreamObserver<SetAppPropertyResponse> observer) {
        write(request, observer, ConfluenceWriter::setAppProperty);
    }

    @Override
    public void deleteAppProperty(DeleteAppPropertyRequest request,
            StreamObserver<DeleteAppPropertyResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteAppProperty);
    }

    @Override
    public void setContentState(SetContentStateRequest request,
            StreamObserver<SetContentStateResponse> observer) {
        write(request, observer, ConfluenceWriter::setContentState);
    }

    @Override
    public void removeContentState(RemoveContentStateRequest request,
            StreamObserver<RemoveContentStateResponse> observer) {
        write(request, observer, ConfluenceWriter::removeContentState);
    }

    @Override
    public void movePage(MovePageRequest request,
            StreamObserver<MovePageResponse> observer) {
        write(request, observer, ConfluenceWriter::movePage);
    }

    @Override
    public void deletePageTree(DeletePageTreeRequest request,
            StreamObserver<DeletePageTreeResponse> observer) {
        write(request, observer, ConfluenceWriter::deletePageTree);
    }

    @Override
    public void restoreContentVersion(RestoreContentVersionRequest request,
            StreamObserver<RestoreContentVersionResponse> observer) {
        write(request, observer, ConfluenceWriter::restoreContentVersion);
    }

    @Override
    public void deleteContentVersion(DeleteContentVersionRequest request,
            StreamObserver<DeleteContentVersionResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteContentVersion);
    }

    @Override
    public void updateAttachmentProperties(UpdateAttachmentPropertiesRequest request,
            StreamObserver<UpdateAttachmentPropertiesResponse> observer) {
        write(request, observer, ConfluenceWriter::updateAttachmentProperties);
    }

    @Override
    public void updateSpace(UpdateSpaceRequest request,
            StreamObserver<UpdateSpaceResponse> observer) {
        write(request, observer, ConfluenceWriter::updateSpace);
    }

    @Override
    public void updateSpaceSettings(UpdateSpaceSettingsRequest request,
            StreamObserver<UpdateSpaceSettingsResponse> observer) {
        write(request, observer, ConfluenceWriter::updateSpaceSettings);
    }

    @Override
    public void addSpaceLabels(AddSpaceLabelsRequest request,
            StreamObserver<AddSpaceLabelsResponse> observer) {
        write(request, observer, ConfluenceWriter::addSpaceLabels);
    }

    @Override
    public void removeSpaceLabel(RemoveSpaceLabelRequest request,
            StreamObserver<RemoveSpaceLabelResponse> observer) {
        write(request, observer, ConfluenceWriter::removeSpaceLabel);
    }

    @Override
    public void addSpacePermission(AddSpacePermissionRequest request,
            StreamObserver<AddSpacePermissionResponse> observer) {
        write(request, observer, ConfluenceWriter::addSpacePermission);
    }

    @Override
    public void setSpaceCustomContentPermissions(SetSpaceCustomContentPermissionsRequest request,
            StreamObserver<SetSpaceCustomContentPermissionsResponse> observer) {
        write(request, observer, ConfluenceWriter::setSpaceCustomContentPermissions);
    }

    @Override
    public void removeSpacePermission(RemoveSpacePermissionRequest request,
            StreamObserver<RemoveSpacePermissionResponse> observer) {
        write(request, observer, ConfluenceWriter::removeSpacePermission);
    }

    @Override
    public void addWatcher(AddWatcherRequest request,
            StreamObserver<AddWatcherResponse> observer) {
        write(request, observer, ConfluenceWriter::addWatcher);
    }

    @Override
    public void removeWatcher(RemoveWatcherRequest request,
            StreamObserver<RemoveWatcherResponse> observer) {
        write(request, observer, ConfluenceWriter::removeWatcher);
    }

    @Override
    public void createContentTemplate(CreateContentTemplateRequest request,
            StreamObserver<CreateContentTemplateResponse> observer) {
        write(request, observer, ConfluenceWriter::createContentTemplate);
    }

    @Override
    public void updateContentTemplate(UpdateContentTemplateRequest request,
            StreamObserver<UpdateContentTemplateResponse> observer) {
        write(request, observer, ConfluenceWriter::updateContentTemplate);
    }

    @Override
    public void deleteContentTemplate(DeleteContentTemplateRequest request,
            StreamObserver<DeleteContentTemplateResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteContentTemplate);
    }

    @Override
    public void createRelation(CreateRelationRequest request,
            StreamObserver<CreateRelationResponse> observer) {
        write(request, observer, ConfluenceWriter::createRelation);
    }

    @Override
    public void deleteRelation(DeleteRelationRequest request,
            StreamObserver<DeleteRelationResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteRelation);
    }

    @Override
    public void createUserProperty(CreateUserPropertyRequest request,
            StreamObserver<CreateUserPropertyResponse> observer) {
        write(request, observer, ConfluenceWriter::createUserProperty);
    }

    @Override
    public void updateUserProperty(UpdateUserPropertyRequest request,
            StreamObserver<UpdateUserPropertyResponse> observer) {
        write(request, observer, ConfluenceWriter::updateUserProperty);
    }

    @Override
    public void deleteUserProperty(DeleteUserPropertyRequest request,
            StreamObserver<DeleteUserPropertyResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteUserProperty);
    }

    @Override
    public void publishBlueprintDraft(PublishBlueprintDraftRequest request,
            StreamObserver<PublishBlueprintDraftResponse> observer) {
        write(request, observer, ConfluenceWriter::publishBlueprintDraft);
    }

    @Override
    public void setAuditRetentionPeriod(SetAuditRetentionPeriodRequest request,
            StreamObserver<SetAuditRetentionPeriodResponse> observer) {
        write(request, observer, ConfluenceWriter::setAuditRetentionPeriod);
    }

    @Override
    public void createAuditRecord(CreateAuditRecordRequest request,
            StreamObserver<CreateAuditRecordResponse> observer) {
        write(request, observer, ConfluenceWriter::createAuditRecord);
    }

    @Override
    public void selectLookAndFeel(SelectLookAndFeelRequest request,
            StreamObserver<SelectLookAndFeelResponse> observer) {
        write(request, observer, ConfluenceWriter::selectLookAndFeel);
    }

    @Override
    public void updateCustomLookAndFeel(UpdateCustomLookAndFeelRequest request,
            StreamObserver<UpdateCustomLookAndFeelResponse> observer) {
        write(request, observer, ConfluenceWriter::updateCustomLookAndFeel);
    }

    @Override
    public void resetCustomLookAndFeel(ResetCustomLookAndFeelRequest request,
            StreamObserver<ResetCustomLookAndFeelResponse> observer) {
        write(request, observer, ConfluenceWriter::resetCustomLookAndFeel);
    }

    @Override
    public void setSpaceTheme(SetSpaceThemeRequest request,
            StreamObserver<SetSpaceThemeResponse> observer) {
        write(request, observer, ConfluenceWriter::setSpaceTheme);
    }

    @Override
    public void resetSpaceTheme(ResetSpaceThemeRequest request,
            StreamObserver<ResetSpaceThemeResponse> observer) {
        write(request, observer, ConfluenceWriter::resetSpaceTheme);
    }

    @Override
    public void addLabels(AddLabelsRequest request, StreamObserver<AddLabelsResponse> observer) {
        write(request, observer, ConfluenceWriter::addLabels);
    }

    @Override
    public void removeLabel(RemoveLabelRequest request,
            StreamObserver<RemoveLabelResponse> observer) {
        write(request, observer, ConfluenceWriter::removeLabel);
    }

    @Override
    public void addContentPermissions(AddContentPermissionsRequest request,
            StreamObserver<AddContentPermissionsResponse> observer) {
        write(request, observer, ConfluenceWriter::addContentPermissions);
    }

    @Override
    public void setContentPermissions(SetContentPermissionsRequest request,
            StreamObserver<SetContentPermissionsResponse> observer) {
        write(request, observer, ConfluenceWriter::setContentPermissions);
    }

    @Override
    public void deleteContentPermissions(DeleteContentPermissionsRequest request,
            StreamObserver<DeleteContentPermissionsResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteContentPermissions);
    }

    @Override
    public void setRestrictionState(SetRestrictionStateRequest request,
            StreamObserver<SetRestrictionStateResponse> observer) {
        write(request, observer, ConfluenceWriter::setRestrictionState);
    }

    @Override
    public void setContentClassificationLevel(SetContentClassificationLevelRequest request,
            StreamObserver<SetContentClassificationLevelResponse> observer) {
        write(request, observer, ConfluenceWriter::setContentClassificationLevel);
    }

    @Override
    public void resetContentClassificationLevel(ResetContentClassificationLevelRequest request,
            StreamObserver<ResetContentClassificationLevelResponse> observer) {
        write(request, observer, ConfluenceWriter::resetContentClassificationLevel);
    }

    @Override
    public void updateSpaceDefaultClassificationLevel(UpdateSpaceDefaultClassificationLevelRequest request,
            StreamObserver<UpdateSpaceDefaultClassificationLevelResponse> observer) {
        write(request, observer, ConfluenceWriter::updateSpaceDefaultClassificationLevel);
    }

    @Override
    public void deleteSpaceDefaultClassificationLevel(DeleteSpaceDefaultClassificationLevelRequest request,
            StreamObserver<DeleteSpaceDefaultClassificationLevelResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteSpaceDefaultClassificationLevel);
    }

    @Override
    public void createSpaceRole(CreateSpaceRoleRequest request,
            StreamObserver<CreateSpaceRoleResponse> observer) {
        write(request, observer, ConfluenceWriter::createSpaceRole);
    }

    @Override
    public void updateSpaceRole(UpdateSpaceRoleRequest request,
            StreamObserver<UpdateSpaceRoleResponse> observer) {
        write(request, observer, ConfluenceWriter::updateSpaceRole);
    }

    @Override
    public void deleteSpace(DeleteSpaceRequest request,
            StreamObserver<DeleteSpaceResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteSpace);
    }

    @Override
    public void deleteSpaceRole(DeleteSpaceRoleRequest request,
            StreamObserver<DeleteSpaceRoleResponse> observer) {
        write(request, observer, ConfluenceWriter::deleteSpaceRole);
    }

    @Override
    public void setSpaceRoleAssignments(SetSpaceRoleAssignmentsRequest request,
            StreamObserver<SetSpaceRoleAssignmentsResponse> observer) {
        write(request, observer, ConfluenceWriter::setSpaceRoleAssignments);
    }

    @Override
    public void generateSpacePermissionTransitionCombinations(
            GenerateSpacePermissionTransitionCombinationsRequest request,
            StreamObserver<GenerateSpacePermissionTransitionCombinationsResponse> observer) {
        write(request, observer, ConfluenceWriter::generateSpacePermissionTransitionCombinations);
    }

    @Override
    public void bulkAssignSpaceRoles(BulkAssignSpaceRolesRequest request,
            StreamObserver<BulkAssignSpaceRolesResponse> observer) {
        write(request, observer, ConfluenceWriter::bulkAssignSpaceRoles);
    }

    @Override
    public void bulkRemoveSpaceAccess(BulkRemoveSpaceAccessRequest request,
            StreamObserver<BulkRemoveSpaceAccessResponse> observer) {
        write(request, observer, ConfluenceWriter::bulkRemoveSpaceAccess);
    }

    @Override
    public void inviteByEmail(InviteByEmailRequest request,
            StreamObserver<InviteByEmailResponse> observer) {
        write(request, observer, ConfluenceWriter::inviteByEmail);
    }

    @Override
    public void redactPage(RedactPageRequest request, StreamObserver<RedactPageResponse> observer) {
        write(request, observer, ConfluenceWriter::redactPage);
    }

    @Override
    public void redactBlogPost(RedactBlogPostRequest request,
            StreamObserver<RedactBlogPostResponse> observer) {
        write(request, observer, ConfluenceWriter::redactBlogPost);
    }

    @Override
    public void enableAdminKey(EnableAdminKeyRequest request,
            StreamObserver<EnableAdminKeyResponse> observer) {
        write(request, observer, ConfluenceWriter::enableAdminKey);
    }

    @Override
    public void disableAdminKey(DisableAdminKeyRequest request,
            StreamObserver<DisableAdminKeyResponse> observer) {
        write(request, observer, ConfluenceWriter::disableAdminKey);
    }

    @Override
    public StreamObserver<MutateRequest> mutate(StreamObserver<MutateResponse> observer) {
        return new MutateStream(observer);
    }

    @Override
    public StreamObserver<UploadAttachmentRequest> uploadAttachment(
            StreamObserver<UploadAttachmentResponse> observer) {
        return new UploadStream(observer);
    }

    /** One {@code Mutate} call: runs its operations concurrently and answers each once. */
    private final class MutateStream implements StreamObserver<MutateRequest> {
        private static final com.google.protobuf.Descriptors.OneofDescriptor OPERATION =
                MutateRequest.getDescriptor().getOneofs().get(0);

        private final StreamObserver<MutateResponse> observer;
        private final java.util.concurrent.Semaphore slots =
                new java.util.concurrent.Semaphore(MUTATE_CONCURRENCY);
        private boolean closed;

        private MutateStream(StreamObserver<MutateResponse> observer) {
            this.observer = observer;
        }

        @Override
        public void onNext(MutateRequest request) {
            try {
                slots.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                send(answer(request, null, e));
                return;
            }
            Thread.startVirtualThread(() -> {
                try {
                    send(run(request));
                } finally {
                    slots.release();
                }
            });
        }

        private MutateResponse run(MutateRequest request) {
            try {
                com.google.protobuf.Descriptors.FieldDescriptor arm =
                        request.getOneofFieldDescriptor(OPERATION);
                if (arm == null) {
                    throw invalid("operation is required");
                }
                Message operation = (Message) request.getField(arm);
                ConfluenceWriter.Op<Message, Message> op = ConfluenceWriter.OPS.get(operation.getClass());
                if (op == null) {
                    throw Status.UNIMPLEMENTED.withDescription(arm.getName() + " is not served")
                            .asRuntimeException();
                }
                return answer(request, op.apply(sessionOf(operation), operation), null);
            } catch (Throwable t) {
                return answer(request, null, t);
            }
        }

        private MutateResponse answer(MutateRequest request, Message result, Throwable failure) {
            MutateResponse.Builder response = MutateResponse.newBuilder().setOpId(request.getOpId());
            if (failure != null) {
                return response.setError(Failure.of(failure).toMutateError()).build();
            }
            int arm = request.getOneofFieldDescriptor(OPERATION).getNumber();
            return response.setField(MutateResponse.getDescriptor().findFieldByNumber(arm), result)
                    .build();
        }

        private synchronized void send(MutateResponse response) {
            if (closed) {
                return;
            }
            try {
                observer.onNext(response);
            } catch (RuntimeException e) {
                closed = true;
            }
        }

        @Override
        public synchronized void onError(Throwable t) {
            closed = true;
        }

        @Override
        public void onCompleted() {
            slots.acquireUninterruptibly(MUTATE_CONCURRENCY);
            synchronized (this) {
                if (!closed) {
                    closed = true;
                    observer.onCompleted();
                }
            }
        }
    }

    /** One {@code UploadAttachment} call: pipes the chunks into one multipart request. */
    private final class UploadStream implements StreamObserver<UploadAttachmentRequest> {
        private final StreamObserver<UploadAttachmentResponse> observer;
        private Session session;
        private ChunkPipe pipe;
        private java.util.concurrent.CompletableFuture<JsonNode> upload;
        private long received;
        private boolean done;

        private UploadStream(StreamObserver<UploadAttachmentResponse> observer) {
            this.observer = observer;
        }

        @Override
        public void onNext(UploadAttachmentRequest frame) {
            if (done) {
                return;
            }
            try {
                switch (frame.getFrameCase()) {
                    case HEADER -> start(frame.getHeader());
                    case CHUNK -> {
                        requireStarted();
                        long limit = session.config().maxAttachmentBytes();
                        if (limit > 0 && received + frame.getChunk().size() > limit) {
                            throw invalid("the attachment is larger than the site's limit of "
                                    + limit + " bytes");
                        }
                        pipe.write(frame.getChunk(), upload);
                        received += frame.getChunk().size();
                        observer.onNext(UploadAttachmentResponse.newBuilder()
                                .setProgress(UploadAttachmentProgress.newBuilder()
                                        .setBytesReceived(received)).build());
                    }
                    case END -> finish();
                    case FRAME_NOT_SET -> throw invalid("frame is required");
                }
            } catch (Throwable t) {
                abort(t);
            }
        }

        private void requireStarted() {
            if (upload == null) {
                throw invalid("the first frame must be the header");
            }
        }

        private void start(UploadAttachmentHeader header) {
            if (upload != null) {
                throw invalid("the header was already sent");
            }
            Session target = session(header.getConnectionId());
            boolean byId = !header.getAttachmentId().isBlank();
            String path = ConfluenceWriter.attachmentUploadPath(header.getContentId())
                    + (byId ? "/" + ConfluenceWriter.pathId(header.getAttachmentId(), "attachment_id")
                            + "/data" : "");
            String fileName = requireId(header.getFileName(), "file_name");
            String mediaType = header.getMediaType().isBlank() ? "application/octet-stream"
                    : header.getMediaType();
            if ((fileName + mediaType).indexOf('\r') >= 0 || (fileName + mediaType).indexOf('\n') >= 0) {
                throw invalid("file_name and media_type must not contain line breaks");
            }
            Map<String, String> fields = new java.util.LinkedHashMap<>();
            if (!header.getComment().isEmpty()) {
                fields.put("comment", header.getComment());
            }
            fields.put("minorEdit", String.valueOf(header.getMinorEdit()));
            String method = !byId && header.getReplaceExisting() ? "PUT" : "POST";
            ChunkPipe body = new ChunkPipe();
            java.util.concurrent.CompletableFuture<JsonNode> response =
                    new java.util.concurrent.CompletableFuture<>();
            Thread.startVirtualThread(() -> {
                try {
                    response.complete(target.client().uploadMultipart(method, path, fields, fileName,
                            mediaType, body));
                } catch (Throwable t) {
                    response.completeExceptionally(t);
                }
            });
            session = target;
            pipe = body;
            upload = response;
        }

        private void finish() throws Exception {
            requireStarted();
            pipe.finish(upload);
            JsonNode stored;
            try {
                JsonNode answer = upload.get();
                stored = answer.path("results").isArray() ? answer.path("results").path(0) : answer;
            } catch (java.util.concurrent.ExecutionException e) {
                if (e.getCause() instanceof ConfluenceClient.ConfluenceApiException api
                        && api.status() == 500) {
                    throw Status.INTERNAL.withDescription("Confluence answered 500 to an upload of "
                            + received + " bytes; it answers this way to a file over the site's"
                            + " attachment size limit (" + ConfluenceConnectorConfig
                                    .ENV_MAX_ATTACHMENT_BYTES + " names that limit): "
                            + api.getMessage()).asRuntimeException();
                }
                throw e.getCause() instanceof Exception cause ? cause : e;
            }
            done = true;
            observer.onNext(UploadAttachmentResponse.newBuilder()
                    .setAttachment(requireValid(storedAttachment(session, stored))).build());
            observer.onCompleted();
        }

        private void abort(Throwable t) {
            done = true;
            if (pipe != null) {
                pipe.fail(new IOException("the upload was abandoned"));
            }
            fail(observer, t);
        }

        @Override
        public void onError(Throwable t) {
            done = true;
            if (pipe != null) {
                pipe.fail(new IOException("the client cancelled the upload"));
            }
        }

        @Override
        public void onCompleted() {
            if (!done) {
                abort(invalid("the stream ended before the end frame"));
            }
        }
    }

    /**
     * The attachment an upload stored: read back by id, or mapped from the
     * upload answer when it cannot be read back.
     */
    static Attachment storedAttachment(Session session, JsonNode stored)
            throws IOException, InterruptedException {
        String id = stored.path("id").asString("");
        for (String candidate : id.startsWith("att") ? List.of(id, id.substring(3)) : List.of(id)) {
            if (candidate.isEmpty()) {
                continue;
            }
            try {
                return session.mapper.toAttachment(
                        session.client.get("/api/v2/attachments/" + candidate));
            } catch (ConfluenceClient.ConfluenceApiException e) {
                if (e.status() != 404) {
                    throw e;
                }
            }
        }
        JsonNode extensions = stored.path("extensions");
        return Attachment.newBuilder()
                .setId(id)
                .setTitle(stored.path("title").asString(""))
                .setMediaType(extensions.path("mediaType").asString(""))
                .setFileSize(extensions.path("fileSize").asLong(0))
                .setComment(extensions.path("comment").asString(""))
                .build();
    }

    // ======================================================================
    // REQUEST PLUMBING
    // ======================================================================

    /** One rpc body: blocking, may throw anything {@link #fail} maps. */
    @FunctionalInterface
    private interface Handler {
        void run() throws Exception;
    }

    /** Runs an rpc body, mapping any failure onto the observer. */
    private static void handle(StreamObserver<?> observer, Handler body) {
        try {
            body.run();
        } catch (Throwable t) {
            fail(observer, t);
        }
    }

    /** Sends the single message of a unary rpc and completes it. */
    private static <T> void reply(StreamObserver<T> observer, T message) {
        observer.onNext(message);
        observer.onCompleted();
    }

    /** Walks a list route, streaming each mapped result, then completes the stream. */
    private <T> void stream(Session session, String path, Query query, StreamObserver<T> observer,
            Function<JsonNode, T> map) throws IOException, InterruptedException {
        walk(session, path, query.map(), node -> observer.onNext(map.apply(node)));
        observer.onCompleted();
    }

    /** A query carrying the connection's list page size. */
    private static Query limit(Session session) {
        return new Query().put("limit", String.valueOf(session.config.pageSize()));
    }

    /** INVALID_ARGUMENT when a request field is set that the chosen route does not accept. */
    private static void reject(boolean set, String field, String route) {
        if (set) {
            throw invalid(field + " is not accepted by " + route);
        }
    }

    /**
     * The answer of a single-entity read, once every body it holds has a slot
     * in {@code Body}. INTERNAL otherwise: the reply would come back OK with
     * the body the caller asked for left out.
     */
    private static JsonNode requireBodySlots(JsonNode node, String route) {
        List<String> unknown = ConfluenceMapper.bodyKeysWithoutSlot(node);
        if (!unknown.isEmpty()) {
            throw Status.INTERNAL.withDescription("Confluence answered " + route
                    + " with a body under " + String.join(", ", unknown)
                    + ", a representation Body has no slot for; not answering without it")
                    .asRuntimeException();
        }
        return node;
    }

    /** A single-entity read's body format: UNSPECIFIED = storage, per the request docs. */
    private static Query singleBodyQuery(BodyFormat format, Set<BodyFormat> accepted, String route) {
        BodyFormat effective = format == BodyFormat.BODY_FORMAT_UNSPECIFIED
                ? BodyFormat.BODY_FORMAT_STORAGE_XHTML : format;
        return new Query().put("body-format", ConfluenceRoutes.bodyFormat(effective, accepted, route));
    }

    /** A list's body format: UNSPECIFIED = metadata-only, so nothing is sent. */
    private static void listBodyFormat(Query query, BodyFormat format, Set<BodyFormat> accepted,
            String route) {
        if (format != BodyFormat.BODY_FORMAT_UNSPECIFIED) {
            query.put("body-format", ConfluenceRoutes.bodyFormat(format, accepted, route));
        }
    }

    /** The {@code include-*} flags of {@code include} that the route offers. */
    private static void includes(Query query, ContentIncludes include, Set<String> offered) {
        include(query, offered, "include-labels", include.getLabels());
        include(query, offered, "include-properties", include.getProperties());
        include(query, offered, "include-operations", include.getOperations());
        include(query, offered, "include-likes", include.getLikes());
        include(query, offered, "include-versions", include.getVersions());
        include(query, offered, "include-favorited-by-current-user-status",
                include.getFavoritedByCurrentUser());
        include(query, offered, "include-direct-children", include.getDirectChildren());
        include(query, offered, "include-collaborators", include.getCollaborators());
        include(query, offered, "include-webresources", include.getWebResources());
    }

    private static void include(Query query, Set<String> offered, String flag, boolean set) {
        if (set && offered.contains(flag)) {
            query.put(flag, "true");
        }
    }

    /** The v2 query value of a proto enum: its name without the prefix, lower-cased. */
    private static String apiValue(ProtocolMessageEnum value, String prefix) {
        String name = value.getValueDescriptor().getName();
        if (!name.startsWith(prefix)) {
            throw invalid("enum " + name + " lacks prefix " + prefix);
        }
        return name.substring(prefix.length()).toLowerCase(Locale.ROOT);
    }

    private void walk(Session session, String path, Map<String, String> query,
            Consumer<JsonNode> onNode, java.util.function.BooleanSupplier done)
            throws IOException, InterruptedException {
        String url = path;
        Map<String, String> params = query;
        ConfluenceClient.CursorGuard guard = new ConfluenceClient.CursorGuard(path);
        while (url != null && !done.getAsBoolean()) {
            requireNotCancelled();
            ConfluenceClient.ResultPage resultPage = session.client.getPage(url, params);
            resultPage.body().path("results").forEach(onNode);
            url = guard.check(resultPage.nextUrl());
            params = Map.of();
        }
    }

    /**
     * Walks a list route like {@link #walk}, but answers {@code false}
     * instead of failing when the first page is a 404 (the id is not of
     * this route's kind).
     */
    private boolean walkIfFound(Session session, String path, Map<String, String> query,
            Consumer<JsonNode> onNode) throws IOException, InterruptedException {
        ConfluenceClient.ResultPage first;
        try {
            first = session.client.getPage(path, query);
        } catch (ConfluenceClient.ConfluenceApiException e) {
            if (e.status() == 404) {
                return false;
            }
            throw e;
        }
        first.body().path("results").forEach(onNode);
        if (first.nextUrl() != null) {
            walk(session, first.nextUrl(), Map.of(), onNode);
        }
        return true;
    }

    /** CANCELLED once the client has gone: stop paging instead of reading on for nobody. */
    private static void requireNotCancelled() {
        if (io.grpc.Context.current().isCancelled()) {
            throw Status.CANCELLED.withDescription("the client cancelled the call")
                    .asRuntimeException();
        }
    }

    private void walk(Session session, String path, Map<String, String> query,
            Consumer<JsonNode> onNode) throws IOException, InterruptedException {
        walk(session, path, query, onNode, () -> false);
    }

    private Session session(String connectionId) {
        if (connectionId == null || connectionId.isBlank()
                || connectionId.equals(SyncTableChangeSink.DEFAULT_CONNECTION_ID)) {
            if (config == null || client == null) {
                throw Status.FAILED_PRECONDITION
                        .withDescription("connection_id is required")
                        .asRuntimeException();
            }
            return new Session(SyncTableChangeSink.DEFAULT_CONNECTION_ID, config, client,
                    mapper, ConnectionOutput.getDefaultInstance());
        }
        if (connections == null) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("ConnectionService is not configured")
                    .asRuntimeException();
        }
        Connection row = catalogConnection(connectionId);
        if (row.getKind() != ConnectionKind.CONNECTION_KIND_UNSPECIFIED
                && row.getKind() != ConnectionKind.CONNECTION_KIND_CONFLUENCE) {
            throw Status.INVALID_ARGUMENT
                    .withDescription("connection " + connectionId + " is not Confluence")
                    .asRuntimeException();
        }
        if (row.getBaseUrl().isBlank() || row.getEmail().isBlank() || row.getToken().isBlank()) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("connection " + connectionId + " is missing credentials")
                    .asRuntimeException();
        }
        ConfluenceConnectorConfig resolved = ConfluenceConnectorConfig.builder()
                .baseUrl(row.getBaseUrl())
                .email(row.getEmail())
                .apiToken(row.getToken())
                .spaces(row.getSpaceKeysList())
                .build();
        return new Session(row.getConnectionId(), resolved,
                catalogClient(row.getConnectionId(), resolved),
                new ConfluenceMapper(resolved.baseUrl()), row.getOutput());
    }

    /**
     * The catalog's row for {@code connectionId}, secret included: the one
     * read within the last {@link ConfluenceLimits#catalogCache()}, else a new
     * read. Concurrent callers of one connection wait for one read. A failed
     * read is not kept.
     */
    private Connection catalogConnection(String connectionId) {
        if (limits.catalogCache().isZero()) {
            return readConnection(connectionId);
        }
        return catalogRows.computeIfAbsent(connectionId, id -> new CatalogRow())
                .get(connectionId);
    }

    private Connection readConnection(String connectionId) {
        catalogReads.incrementAndGet();
        return connections.getConnection(GetConnectionRequest.newBuilder()
                .setConnectionId(connectionId)
                .setIncludeSecret(true)
                .build()).getConnection();
    }

    /** One catalog connection as last read, and when it is read again. */
    private final class CatalogRow {
        private final java.util.concurrent.locks.ReentrantLock lock =
                new java.util.concurrent.locks.ReentrantLock();
        private Connection row;
        private java.time.Instant expires;

        Connection get(String connectionId) {
            lock.lock();
            try {
                java.time.Instant now = clock.instant();
                if (row == null || !now.isBefore(expires)) {
                    row = readConnection(connectionId);
                    expires = plus(now, limits.catalogCache());
                }
                return row;
            } finally {
                lock.unlock();
            }
        }
    }

    /** {@code instant + ttl}, or {@link java.time.Instant#MAX} when that is past it. */
    private static java.time.Instant plus(java.time.Instant instant, java.time.Duration ttl) {
        try {
            return instant.plus(ttl);
        } catch (java.time.DateTimeException | ArithmeticException e) {
            return java.time.Instant.MAX;
        }
    }

    /**
     * The reads of a connection from the catalog so far.
     *
     * @return the number of {@code GetConnection} calls
     */
    int catalogReads() {
        return catalogReads.get();
    }

    /**
     * Sets the time source of the catalog cache.
     *
     * @param clock the time source
     */
    void catalogClock(java.time.Clock clock) {
        this.clock = java.util.Objects.requireNonNull(clock, "clock");
    }

    /** One catalog connection's client and the fingerprint of the credentials it was built for. */
    private static final class CatalogClient {
        private final byte[] fingerprint;
        private final ConfluenceClient client;

        CatalogClient(byte[] fingerprint, ConfluenceClient client) {
            this.fingerprint = fingerprint;
            this.client = client;
        }
    }

    /**
     * The client of a catalog connection: the one built for it before, or a
     * new one in its place when the base URL, email or token changed.
     */
    private ConfluenceClient catalogClient(String connectionId, ConfluenceConnectorConfig resolved) {
        byte[] fingerprint = fingerprint(resolved);
        return catalogClients.compute(connectionId, (id, cached) -> {
            if (cached != null && java.security.MessageDigest.isEqual(cached.fingerprint, fingerprint)) {
                return cached;
            }
            CatalogClient built = new CatalogClient(fingerprint, newClient(resolved));
            catalogClientsBuilt.incrementAndGet();
            return built;
        }).client;
    }

    /** A client with its own request budget on the shared HTTP client. */
    private ConfluenceClient newClient(ConfluenceConnectorConfig resolved) {
        return new ConfluenceClient(resolved.baseUrl(), resolved.email(), resolved.apiToken(),
                limits, catalogHttp());
    }

    private synchronized java.net.http.HttpClient catalogHttp() {
        if (closed) {
            throw Status.UNAVAILABLE.withDescription("the service is shut down").asRuntimeException();
        }
        if (catalogHttp == null) {
            catalogHttp = java.net.http.HttpClient.newBuilder()
                    .connectTimeout(java.time.Duration.ofSeconds(20)).build();
            httpClientsBuilt.incrementAndGet();
        }
        return catalogHttp;
    }

    /** SHA-256 over the base URL, email and token of a connection, each with its length. */
    private static byte[] fingerprint(ConfluenceConnectorConfig resolved) {
        java.security.MessageDigest digest;
        try {
            digest = java.security.MessageDigest.getInstance("SHA-256");
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        for (String part : List.of(resolved.baseUrl(), resolved.email(), resolved.apiToken())) {
            byte[] bytes = part.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            digest.update(java.nio.ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
            digest.update(bytes);
        }
        return digest.digest();
    }

    /**
     * The clients built for catalog connections so far, replacements included.
     *
     * @return the number of clients built
     */
    int catalogClientsBuilt() {
        return catalogClientsBuilt.get();
    }

    /**
     * The catalog connections that have a client now.
     *
     * @return the number of cached clients
     */
    int catalogClientCount() {
        return catalogClients.size();
    }

    /**
     * The HTTP clients this service built so far.
     *
     * @return the number of HTTP clients built; at most 1
     */
    int httpClientsBuilt() {
        return httpClientsBuilt.get();
    }

    /**
     * Opens the output a Sync of {@code session} writes to: the connection's
     * own, else the process output from the catalog's settings.
     *
     * <p>Only "no output configured" returns {@code null}. An operator who
     * configured an output expects every Sync to write to it, so a store
     * that is not loaded or cannot be opened fails the rpc with
     * {@code FAILED_PRECONDITION}, and a catalog that cannot say what the
     * process output is fails it with {@code UNAVAILABLE} (or
     * {@code INTERNAL} when the catalog refuses the read).
     *
     * @param session the resolved connection
     * @return the sink, or {@code null} when no output is configured
     */
    private OutputChangeSink bindOutput(Session session) {
        ConnectionOutput output = session.output;
        if (!OutputChangeSink.configured(output)) {
            if (connections == null) {
                return null;
            }
            try {
                output = connections.getSettings(GetSettingsRequest.getDefaultInstance())
                        .getSettings()
                        .getOutput();
            } catch (io.grpc.StatusRuntimeException e) {
                // The catalog's own code is not this call's: its
                // PERMISSION_DENIED would read as Confluence's.
                Status status = switch (e.getStatus().getCode()) {
                    case UNAVAILABLE, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED, CANCELLED, ABORTED ->
                            Status.UNAVAILABLE;
                    default -> Status.INTERNAL;
                };
                String description = e.getStatus().getDescription();
                throw status.withDescription("connection catalog GetSettings failed, so the "
                        + "configured output is unknown: " + e.getStatus().getCode()
                        + (description == null ? "" : ": " + description))
                        .withCause(e).asRuntimeException();
            }
            if (!OutputChangeSink.configured(output)) {
                return null;
            }
        }
        try {
            return OutputChangeSink.from(output);
        } catch (IllegalStateException | IllegalArgumentException | java.io.UncheckedIOException e) {
            Throwable cause = e instanceof java.io.UncheckedIOException ? e.getCause() : e;
            throw Status.FAILED_PRECONDITION
                    .withDescription("the configured output could not be opened: "
                            + cause.getMessage())
                    .withCause(e).asRuntimeException();
        }
    }

    /**
     * One resolved connection.
     *
     * @param connectionId the catalog connection id
     * @param config the connector config
     * @param client the authorized REST client
     * @param mapper the response mapper
     * @param output the connection's output settings
     */
    record Session(String connectionId, ConfluenceConnectorConfig config,
            ConfluenceClient client, ConfluenceMapper mapper, ConnectionOutput output) {
    }

    static ConfluenceChange stripBodies(ConfluenceChange change) {
        ConfluenceEntity entity = change.getEntity();
        ConfluenceEntity stripped = switch (entity.getEntityCase()) {
            case PAGE -> entity.toBuilder()
                    .setPage(entity.getPage().toBuilder().clearBody()).build();
            case BLOG_POST -> entity.toBuilder()
                    .setBlogPost(entity.getBlogPost().toBuilder().clearBody()).build();
            case COMMENT -> entity.toBuilder()
                    .setComment(entity.getComment().toBuilder().clearBody()).build();
            default -> entity;
        };
        return stripped == entity ? change : change.toBuilder().setEntity(stripped).build();
    }

    private static <T extends Message> T requireValid(T message) {
        VALIDATOR.requireValid(message);
        return message;
    }

    /** Takes the failure of an rpc body on the thread that ends the call with it, when bound. */
    static final ScopedValue<java.util.function.Consumer<Failure>> FAILURE_TAP = ScopedValue.newInstance();

    private static void fail(StreamObserver<?> observer, Throwable t) {
        Failure failure = Failure.of(t);
        if (FAILURE_TAP.isBound()) {
            FAILURE_TAP.get().accept(failure);
        }
        observer.onError(failure.toException());
    }

    /**
     * A failure as the gRPC status it maps to.
     *
     * @param status the gRPC status
     * @param httpStatus the HTTP status Confluence answered with; 0 when it did not answer
     * @param retryAfterSeconds the seconds Confluence asked to wait; -1 when it named none
     */
    record Failure(Status status, int httpStatus, long retryAfterSeconds) {

        /** Maps any failure of an rpc body. */
        static Failure of(Throwable t) {
            if (t instanceof io.grpc.StatusRuntimeException e) {
                return new Failure(e.getStatus(), 0, -1L);
            } else if (t instanceof ConfluenceClient.ConfluenceApiException e) {
                // A redirect is not followed: the base URL names another
                // place than the one the API is served from, and no retry of
                // this call changes that.
                Status status = (switch (e.status()) {
                    case 400 -> Status.INVALID_ARGUMENT;
                    case 401, 403 -> Status.PERMISSION_DENIED;
                    case 404 -> Status.NOT_FOUND;
                    case 409 -> Status.ABORTED;
                    case 429 -> Status.RESOURCE_EXHAUSTED;
                    case 501 -> Status.UNIMPLEMENTED;
                    default -> e.status() >= 300 && e.status() < 400
                            ? Status.FAILED_PRECONDITION : Status.INTERNAL;
                }).withDescription(e.getMessage());
                return new Failure(status, e.status(), e.retryAfterSeconds());
            }
            Status status;
            if (t instanceof SyncTableChangeSink.WriteFailedException e) {
                // The ledger's own code is not this call's: its PERMISSION_DENIED
                // or NOT_FOUND would read as Confluence's. A ledger that could
                // not be reached in time is UNAVAILABLE (run the Sync again);
                // any other refusal is INTERNAL. The description names the RPC.
                status = (switch (e.ledgerStatus()) {
                    case UNAVAILABLE, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED, CANCELLED, ABORTED ->
                            Status.UNAVAILABLE;
                    default -> Status.INTERNAL;
                }).withDescription(e.getMessage());
            } else if (t instanceof ConfluenceCrawler.SpacesNotFoundException e) {
                status = Status.NOT_FOUND.withDescription(e.getMessage());
            } else if (t instanceof ConfluenceClient.ForgeAppRequiredException e) {
                status = Status.FAILED_PRECONDITION.withDescription(e.getMessage());
            } else if (t instanceof KafkaChangeSink.DeliveryFailedException e) {
                // Kafka's refusal is not this call's: a missing grant there
                // would read as Confluence's. Retriable (broker unreachable,
                // timed out) is UNAVAILABLE, run the Sync again; any other
                // refusal is INTERNAL. The description names topic and key.
                status = (e.retriable() ? Status.UNAVAILABLE : Status.INTERNAL)
                        .withDescription(e.getMessage());
            } else if (t instanceof ConfluenceClient.RepeatedCursorException
                    || t instanceof ConfluenceClient.MalformedResponseException) {
                // Confluence was reached and answered; the answer cannot be read.
                status = Status.INTERNAL.withDescription(t.getMessage());
            } else if (t instanceof ConfluenceClient.UnsafePathException
                    || t instanceof AdfCodec.AdfException) {
                status = Status.INVALID_ARGUMENT.withDescription(t.getMessage());
            } else if (t instanceof InterruptedException e) {
                Thread.currentThread().interrupt();
                status = Status.CANCELLED.withDescription("interrupted: " + e.getMessage());
            } else if (t instanceof IOException e) {
                status = Status.UNAVAILABLE.withDescription("Confluence unreachable: " + e.getMessage());
            } else {
                status = Status.INTERNAL.withDescription(String.valueOf(t.getMessage()));
            }
            return new Failure(status, 0, -1L);
        }

        /** The status as an exception, with {@code RetryInfo} when a wait was named. */
        io.grpc.StatusRuntimeException toException() {
            if (retryAfterSeconds < 0) {
                return status.asRuntimeException();
            }
            return io.grpc.protobuf.StatusProto.toStatusRuntimeException(
                    com.google.rpc.Status.newBuilder()
                            .setCode(status.getCode().value())
                            .setMessage(String.valueOf(status.getDescription()))
                            .addDetails(com.google.protobuf.Any.pack(
                                    com.google.rpc.RetryInfo.newBuilder()
                                            .setRetryDelay(com.google.protobuf.Duration.newBuilder()
                                                    .setSeconds(retryAfterSeconds))
                                            .build()))
                            .build());
        }

        /** The failure as a {@code Mutate} outcome. */
        MutateError toMutateError() {
            MutateError.Builder error = MutateError.newBuilder()
                    .setCode(switch (status.getCode()) {
                        case INVALID_ARGUMENT -> MutateErrorCode.MUTATE_ERROR_CODE_INVALID_ARGUMENT;
                        case PERMISSION_DENIED -> MutateErrorCode.MUTATE_ERROR_CODE_PERMISSION_DENIED;
                        case NOT_FOUND -> MutateErrorCode.MUTATE_ERROR_CODE_NOT_FOUND;
                        case ABORTED -> MutateErrorCode.MUTATE_ERROR_CODE_CONFLICT;
                        case RESOURCE_EXHAUSTED -> MutateErrorCode.MUTATE_ERROR_CODE_THROTTLED;
                        case UNAVAILABLE -> MutateErrorCode.MUTATE_ERROR_CODE_UNAVAILABLE;
                        case FAILED_PRECONDITION -> MutateErrorCode.MUTATE_ERROR_CODE_FAILED_PRECONDITION;
                        default -> MutateErrorCode.MUTATE_ERROR_CODE_INTERNAL;
                    })
                    .setMessage(String.valueOf(status.getDescription()))
                    .setHttpStatus(httpStatus);
            if (retryAfterSeconds >= 0) {
                error.setRetryAfter(com.google.protobuf.Duration.newBuilder()
                        .setSeconds(retryAfterSeconds));
            }
            return error.build();
        }
    }
}
