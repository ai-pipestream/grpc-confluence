package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.sync.v1.ConnectionServiceGrpc;
import com.google.protobuf.CodedOutputStream;
import io.grpc.BindableService;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.stub.StreamObserver;
import java.util.List;

/**
 * The {@code ConfluenceService} gRPC service. Each rpc delegates to the
 * handler class of its area; {@link ConfluenceSessions} resolves the
 * connection a request names. Handlers are plain blocking code that the
 * server runs on virtual threads (see {@link ConfluenceServer}).
 *
 * <p>Each rpc maps to the Confluence Cloud REST route named on it in
 * {@code confluence_service.proto}. Request filters, sorts, statuses and
 * body formats reach the API with their exact query names and enum wire
 * values; a value the chosen route does not accept is answered with
 * {@code INVALID_ARGUMENT}. Outgoing messages are checked by
 * {@link ConfluenceValidator}.</p>
 */
public final class ConfluenceGrpcService
        implements ConfluenceServiceGrpc.AsyncService, BindableService, AutoCloseable {

    /**
     * The service definition, with every server-streaming rpc behind
     * {@link FlowControlInterceptor} (isReady-aware sends that stop on
     * cancellation).
     *
     * @return the bound service
     */
    @Override
    public ServerServiceDefinition bindService() {
        return ServerInterceptors.intercept(ConfluenceServiceGrpc.bindService(this),
                new FlowControlInterceptor());
    }

    /** Default inline byte cap: 0, meaning no cap. Set a positive value to enforce one. */
    public static final long DEFAULT_ATTACHMENT_MAX_BYTES = 0L;

    /**
     * The server implementation's default size of one {@code DownloadAttachment}
     * data message when the request leaves {@code chunk_bytes} at 0: 1 MiB.
     * This is gRPC framing chosen by this server, not a contract constant;
     * override it with {@link Builder#downloadChunkBytes}.
     */
    public static final int DEFAULT_DOWNLOAD_CHUNK_BYTES = 1024 * 1024;

    /** The largest message a gRPC client accepts unless its channel is configured otherwise. */
    private static final int GRPC_DEFAULT_MAX_MESSAGE_BYTES = 4 * 1024 * 1024;

    /**
     * The default ceiling on the bytes of one download data message, which a
     * larger {@code chunk_bytes} is lowered to: the most bytes whose message
     * fits in the 4 MiB a gRPC client accepts by default. Override it with
     * {@link Builder#downloadMaxChunkBytes}.
     */
    public static final int DEFAULT_DOWNLOAD_MAX_CHUNK_BYTES = GRPC_DEFAULT_MAX_MESSAGE_BYTES
            - CodedOutputStream.computeTagSize(DownloadAttachmentResponse.DATA_FIELD_NUMBER)
            - CodedOutputStream.computeUInt32SizeNoTag(GRPC_DEFAULT_MAX_MESSAGE_BYTES);

    private final ConfluenceSessions sessions;
    private final SpaceHandlers spaces;
    private final PageHandlers pages;
    private final AttachmentHandlers attachments;
    private final CommentHandlers comments;
    private final ContentTreeHandlers contentTree;
    private final ContentDetailHandlers contentDetails;
    private final PeopleHandlers people;
    private final PermissionHandlers permissions;
    private final V1ContentHandlers v1Content;
    private final V1SiteHandlers v1Site;
    private final SyncHandlers sync;
    private final WriteHandlers writes;

    private ConfluenceGrpcService(Builder builder) {
        if (builder.attachmentMaxBytes < 0) {
            throw new IllegalArgumentException("attachmentMaxBytes must not be negative");
        }
        if (builder.downloadChunkBytes <= 0) {
            throw new IllegalArgumentException("downloadChunkBytes must be positive");
        }
        if (builder.downloadMaxChunkBytes <= 0) {
            throw new IllegalArgumentException("downloadMaxChunkBytes must be positive");
        }
        this.sessions = new ConfluenceSessions(builder.config, builder.client, builder.connections,
                builder.limits == null ? ConfluenceLimits.fromEnvironment(System.getenv()) : builder.limits);
        ConfluenceHandlers.Shared shared = new ConfluenceHandlers.Shared(sessions,
                builder.attachmentMaxBytes, builder.downloadChunkBytes, builder.downloadMaxChunkBytes,
                builder.downstream, builder.ledgerSink);
        this.spaces = new SpaceHandlers(shared);
        this.pages = new PageHandlers(shared);
        this.attachments = new AttachmentHandlers(shared);
        this.comments = new CommentHandlers(shared);
        this.contentTree = new ContentTreeHandlers(shared);
        this.contentDetails = new ContentDetailHandlers(shared);
        this.people = new PeopleHandlers(shared, contentTree);
        this.permissions = new PermissionHandlers(shared);
        this.v1Content = new V1ContentHandlers(shared);
        this.v1Site = new V1SiteHandlers(shared);
        this.sync = new SyncHandlers(shared);
        this.writes = new WriteHandlers(shared);
    }

    /**
     * Starts a service. Set the process-default connection, the
     * {@code ConnectionService} stub of the catalog, or both.
     *
     * @return a builder with the defaults: no inline cap, the default download
     *         chunk sizes and the limits of the environment
     */
    public static Builder builder() {
        return new Builder();
    }

    /** Settings of a {@link ConfluenceGrpcService}. */
    public static final class Builder {
        private ConfluenceConnectorConfig config;
        private ConfluenceClient client;
        private long attachmentMaxBytes = DEFAULT_ATTACHMENT_MAX_BYTES;
        private ChangeSink downstream;
        private ConnectionServiceGrpc.ConnectionServiceBlockingStub connections;
        private SyncTableChangeSink ledgerSink;
        private int downloadChunkBytes = DEFAULT_DOWNLOAD_CHUNK_BYTES;
        private int downloadMaxChunkBytes = DEFAULT_DOWNLOAD_MAX_CHUNK_BYTES;
        private ConfluenceLimits limits;

        private Builder() {
        }

        /**
         * The connection a request with an empty {@code connection_id} uses.
         *
         * @param config connector config
         * @param client the authorized REST client
         * @return this builder
         */
        public Builder defaultConnection(ConfluenceConnectorConfig config, ConfluenceClient client) {
            this.config = config;
            this.client = client;
            return this;
        }

        /**
         * The inline attachment byte cap.
         *
         * @param attachmentMaxBytes 0 means no cap; never negative
         * @return this builder
         */
        public Builder attachmentMaxBytes(long attachmentMaxBytes) {
            this.attachmentMaxBytes = attachmentMaxBytes;
            return this;
        }

        /**
         * An extra sink every {@code Sync} also writes to.
         *
         * @param downstream the sink; {@code null} for none
         * @return this builder
         */
        public Builder downstream(ChangeSink downstream) {
            this.downstream = downstream;
            return this;
        }

        /**
         * The catalog that resolves a request's {@code connection_id}.
         *
         * @param connections the {@code ConnectionService} stub; {@code null} for none
         * @return this builder
         */
        public Builder catalog(ConnectionServiceGrpc.ConnectionServiceBlockingStub connections) {
            this.connections = connections;
            return this;
        }

        /**
         * The ledger sink that {@code Sync} stamps with the connection id.
         *
         * @param ledgerSink the sink; {@code null} for none
         * @return this builder
         */
        public Builder ledgerSink(SyncTableChangeSink ledgerSink) {
            this.ledgerSink = ledgerSink;
            return this;
        }

        /**
         * The bytes per {@code DownloadAttachment} message when a request sets no
         * {@code chunk_bytes}.
         *
         * @param downloadChunkBytes must be positive
         * @return this builder
         */
        public Builder downloadChunkBytes(int downloadChunkBytes) {
            this.downloadChunkBytes = downloadChunkBytes;
            return this;
        }

        /**
         * The most bytes per {@code DownloadAttachment} message; a larger chunk
         * size is lowered to it.
         *
         * @param downloadMaxChunkBytes must be positive
         * @return this builder
         */
        public Builder downloadMaxChunkBytes(int downloadMaxChunkBytes) {
            this.downloadMaxChunkBytes = downloadMaxChunkBytes;
            return this;
        }

        /**
         * The request budget of each catalog connection's client and the crawl
         * worker limit of every {@code Sync}.
         *
         * @param limits the limits
         * @return this builder
         */
        public Builder limits(ConfluenceLimits limits) {
            this.limits = limits;
            return this;
        }

        /**
         * Builds the service.
         *
         * @return the service
         * @throws IllegalArgumentException when neither a default connection nor a
         *         catalog is set, or a size is out of range
         */
        public ConfluenceGrpcService build() {
            return new ConfluenceGrpcService(this);
        }
    }

    /** Shuts down the HTTP client of the catalog connections, if one was built. */
    @Override
    public void close() {
        sessions.close();
    }

    /** @return the connections of this service, for tests that count catalog reads */
    ConfluenceSessions sessions() {
        return sessions;
    }

    @Override
    public void streamSpaces(StreamSpacesRequest request,
            StreamObserver<StreamSpacesResponse> observer) {
        spaces.streamSpaces(request, observer);
    }

    @Override
    public void getSpace(GetSpaceRequest request, StreamObserver<GetSpaceResponse> observer) {
        spaces.getSpace(request, observer);
    }

    @Override
    public void getPage(GetPageRequest request, StreamObserver<GetPageResponse> observer) {
        pages.getPage(request, observer);
    }

    @Override
    public void getBlogPost(GetBlogPostRequest request,
            StreamObserver<GetBlogPostResponse> observer) {
        pages.getBlogPost(request, observer);
    }

    @Override
    public void listPages(ListPagesRequest request, StreamObserver<ListPagesResponse> observer) {
        pages.listPages(request, observer);
    }

    @Override
    public void listBlogPosts(ListBlogPostsRequest request,
            StreamObserver<ListBlogPostsResponse> observer) {
        pages.listBlogPosts(request, observer);
    }

    @Override
    public void getAttachment(GetAttachmentRequest request,
            StreamObserver<GetAttachmentResponse> observer) {
        attachments.getAttachment(request, observer);
    }

    @Override
    public void listAttachments(ListAttachmentsRequest request,
            StreamObserver<ListAttachmentsResponse> observer) {
        attachments.listAttachments(request, observer);
    }

    @Override
    public void downloadAttachment(DownloadAttachmentRequest request,
            StreamObserver<DownloadAttachmentResponse> observer) {
        attachments.downloadAttachment(request, observer);
    }

    @Override
    public void downloadAttachmentThumbnail(DownloadAttachmentThumbnailRequest request,
            StreamObserver<DownloadAttachmentThumbnailResponse> observer) {
        attachments.downloadAttachmentThumbnail(request, observer);
    }

    @Override
    public void listComments(ListCommentsRequest request,
            StreamObserver<ListCommentsResponse> observer) {
        comments.listComments(request, observer);
    }

    @Override
    public void getComment(GetCommentRequest request, StreamObserver<GetCommentResponse> observer) {
        comments.getComment(request, observer);
    }

    @Override
    public void listCustomContent(ListCustomContentRequest request,
            StreamObserver<ListCustomContentResponse> observer) {
        contentTree.listCustomContent(request, observer);
    }

    @Override
    public void getCustomContent(GetCustomContentRequest request,
            StreamObserver<GetCustomContentResponse> observer) {
        contentTree.getCustomContent(request, observer);
    }

    @Override
    public void getWhiteboard(GetWhiteboardRequest request,
            StreamObserver<GetWhiteboardResponse> observer) {
        contentTree.getWhiteboard(request, observer);
    }

    @Override
    public void getDatabase(GetDatabaseRequest request, StreamObserver<GetDatabaseResponse> observer) {
        contentTree.getDatabase(request, observer);
    }

    @Override
    public void getFolder(GetFolderRequest request, StreamObserver<GetFolderResponse> observer) {
        contentTree.getFolder(request, observer);
    }

    @Override
    public void getSmartLink(GetSmartLinkRequest request,
            StreamObserver<GetSmartLinkResponse> observer) {
        contentTree.getSmartLink(request, observer);
    }

    @Override
    public void listChildren(ListChildrenRequest request,
            StreamObserver<ListChildrenResponse> observer) {
        contentTree.listChildren(request, observer);
    }

    @Override
    public void listDescendants(ListDescendantsRequest request,
            StreamObserver<ListDescendantsResponse> observer) {
        contentTree.listDescendants(request, observer);
    }

    @Override
    public void listAncestors(ListAncestorsRequest request,
            StreamObserver<ListAncestorsResponse> observer) {
        contentTree.listAncestors(request, observer);
    }

    @Override
    public void listDatabaseFields(ListDatabaseFieldsRequest request,
            StreamObserver<ListDatabaseFieldsResponse> observer) {
        contentTree.listDatabaseFields(request, observer);
    }

    @Override
    public void listDatabaseEntries(ListDatabaseEntriesRequest request,
            StreamObserver<ListDatabaseEntriesResponse> observer) {
        contentTree.listDatabaseEntries(request, observer);
    }

    @Override
    public void getDatabaseEntry(GetDatabaseEntryRequest request,
            StreamObserver<GetDatabaseEntryResponse> observer) {
        contentTree.getDatabaseEntry(request, observer);
    }

    @Override
    public void listDatabaseViews(ListDatabaseViewsRequest request,
            StreamObserver<ListDatabaseViewsResponse> observer) {
        contentTree.listDatabaseViews(request, observer);
    }

    @Override
    public void listLabels(ListLabelsRequest request, StreamObserver<ListLabelsResponse> observer) {
        contentDetails.listLabels(request, observer);
    }

    @Override
    public void listVersions(ListVersionsRequest request,
            StreamObserver<ListVersionsResponse> observer) {
        contentDetails.listVersions(request, observer);
    }

    @Override
    public void listClassificationLevels(ListClassificationLevelsRequest request,
            StreamObserver<ListClassificationLevelsResponse> observer) {
        contentDetails.listClassificationLevels(request, observer);
    }

    @Override
    public void getClassificationLevel(GetClassificationLevelRequest request,
            StreamObserver<GetClassificationLevelResponse> observer) {
        contentDetails.getClassificationLevel(request, observer);
    }

    @Override
    public void listDataPolicySpaces(ListDataPolicySpacesRequest request,
            StreamObserver<ListDataPolicySpacesResponse> observer) {
        contentDetails.listDataPolicySpaces(request, observer);
    }

    @Override
    public void getDataPolicyMetadata(GetDataPolicyMetadataRequest request,
            StreamObserver<GetDataPolicyMetadataResponse> observer) {
        contentDetails.getDataPolicyMetadata(request, observer);
    }

    @Override
    public void listContentProperties(ListContentPropertiesRequest request,
            StreamObserver<ListContentPropertiesResponse> observer) {
        contentDetails.listContentProperties(request, observer);
    }

    @Override
    public void listSpaceProperties(ListSpacePropertiesRequest request,
            StreamObserver<ListSpacePropertiesResponse> observer) {
        contentDetails.listSpaceProperties(request, observer);
    }

    @Override
    public void resolveContentTypes(ResolveContentTypesRequest request,
            StreamObserver<ResolveContentTypesResponse> observer) {
        contentDetails.resolveContentTypes(request, observer);
    }

    @Override
    public void getVersion(GetVersionRequest request, StreamObserver<GetVersionResponse> observer) {
        contentDetails.getVersion(request, observer);
    }

    @Override
    public void listLikes(ListLikesRequest request, StreamObserver<ListLikesResponse> observer) {
        contentDetails.listLikes(request, observer);
    }

    @Override
    public void getLikeCount(GetLikeCountRequest request,
            StreamObserver<GetLikeCountResponse> observer) {
        contentDetails.getLikeCount(request, observer);
    }

    @Override
    public void listOperations(ListOperationsRequest request,
            StreamObserver<ListOperationsResponse> observer) {
        contentDetails.listOperations(request, observer);
    }

    @Override
    public void getContentProperty(GetContentPropertyRequest request,
            StreamObserver<GetContentPropertyResponse> observer) {
        contentDetails.getContentProperty(request, observer);
    }

    @Override
    public void getSpaceProperty(GetSpacePropertyRequest request,
            StreamObserver<GetSpacePropertyResponse> observer) {
        contentDetails.getSpaceProperty(request, observer);
    }

    @Override
    public void listAppProperties(ListAppPropertiesRequest request,
            StreamObserver<ListAppPropertiesResponse> observer) {
        contentDetails.listAppProperties(request, observer);
    }

    @Override
    public void getAppProperty(GetAppPropertyRequest request,
            StreamObserver<GetAppPropertyResponse> observer) {
        contentDetails.getAppProperty(request, observer);
    }

    @Override
    public void getSpaceRole(GetSpaceRoleRequest request, StreamObserver<GetSpaceRoleResponse> observer) {
        contentDetails.getSpaceRole(request, observer);
    }

    @Override
    public void listSpacePermissions(ListSpacePermissionsRequest request,
            StreamObserver<ListSpacePermissionsResponse> observer) {
        contentDetails.listSpacePermissions(request, observer);
    }

    @Override
    public void listSpacePermissionTransitionCombinations(
            ListSpacePermissionTransitionCombinationsRequest request,
            StreamObserver<ListSpacePermissionTransitionCombinationsResponse> observer) {
        contentDetails.listSpacePermissionTransitionCombinations(request, observer);
    }

    @Override
    public void getSpacePermissionTransitionTask(GetSpacePermissionTransitionTaskRequest request,
            StreamObserver<GetSpacePermissionTransitionTaskResponse> observer) {
        contentDetails.getSpacePermissionTransitionTask(request, observer);
    }

    @Override
    public void getAdminKey(GetAdminKeyRequest request, StreamObserver<GetAdminKeyResponse> observer) {
        contentDetails.getAdminKey(request, observer);
    }

    @Override
    public void searchContent(SearchContentRequest request,
            StreamObserver<SearchContentResponse> observer) {
        contentDetails.searchContent(request, observer);
    }

    @Override
    public void searchUsers(SearchUsersRequest request,
            StreamObserver<SearchUsersResponse> observer) {
        contentDetails.searchUsers(request, observer);
    }

    @Override
    public void checkAccessByEmail(CheckAccessByEmailRequest request,
            StreamObserver<CheckAccessByEmailResponse> observer) {
        contentDetails.checkAccessByEmail(request, observer);
    }

    @Override
    public void listTasks(ListTasksRequest request, StreamObserver<ListTasksResponse> observer) {
        people.listTasks(request, observer);
    }

    @Override
    public void getTask(GetTaskRequest request, StreamObserver<GetTaskResponse> observer) {
        people.getTask(request, observer);
    }

    @Override
    public void batchGetUsers(BatchGetUsersRequest request,
            StreamObserver<BatchGetUsersResponse> observer) {
        people.batchGetUsers(request, observer);
    }

    @Override
    public void getGroup(GetGroupRequest request, StreamObserver<GetGroupResponse> observer) {
        people.getGroup(request, observer);
    }

    @Override
    public void listGroups(ListGroupsRequest request, StreamObserver<ListGroupsResponse> observer) {
        people.listGroups(request, observer);
    }

    @Override
    public void listGroupMembers(ListGroupMembersRequest request,
            StreamObserver<ListGroupMembersResponse> observer) {
        people.listGroupMembers(request, observer);
    }

    @Override
    public void listUserGroups(ListUserGroupsRequest request,
            StreamObserver<ListUserGroupsResponse> observer) {
        people.listUserGroups(request, observer);
    }

    @Override
    public void getContentAccess(GetContentAccessRequest request,
            StreamObserver<GetContentAccessResponse> observer) {
        people.getContentAccess(request, observer);
    }

    @Override
    public void getSpaceRoleMode(GetSpaceRoleModeRequest request,
            StreamObserver<GetSpaceRoleModeResponse> observer) {
        people.getSpaceRoleMode(request, observer);
    }

    @Override
    public void getLongRunningTask(GetLongRunningTaskRequest request,
            StreamObserver<GetLongRunningTaskResponse> observer) {
        people.getLongRunningTask(request, observer);
    }

    @Override
    public void checkContentPermission(CheckContentPermissionRequest request,
            StreamObserver<CheckContentPermissionResponse> observer) {
        permissions.checkContentPermission(request, observer);
    }

    @Override
    public void getRestrictionState(GetRestrictionStateRequest request,
            StreamObserver<GetRestrictionStateResponse> observer) {
        permissions.getRestrictionState(request, observer);
    }

    @Override
    public void listContentPermissions(ListContentPermissionsRequest request,
            StreamObserver<ListContentPermissionsResponse> observer) {
        permissions.listContentPermissions(request, observer);
    }

    @Override
    public void listSpacePermissionAssignments(ListSpacePermissionAssignmentsRequest request,
            StreamObserver<ListSpacePermissionAssignmentsResponse> observer) {
        permissions.listSpacePermissionAssignments(request, observer);
    }

    @Override
    public void listSpaceRoles(ListSpaceRolesRequest request,
            StreamObserver<ListSpaceRolesResponse> observer) {
        permissions.listSpaceRoles(request, observer);
    }

    @Override
    public void listSpaceRoleAssignments(ListSpaceRoleAssignmentsRequest request,
            StreamObserver<ListSpaceRoleAssignmentsResponse> observer) {
        permissions.listSpaceRoleAssignments(request, observer);
    }

    @Override
    public void getContentState(GetContentStateRequest request,
            StreamObserver<GetContentStateResponse> observer) {
        v1Content.getContentState(request, observer);
    }

    @Override
    public void getAvailableContentStates(GetAvailableContentStatesRequest request,
            StreamObserver<GetAvailableContentStatesResponse> observer) {
        v1Content.getAvailableContentStates(request, observer);
    }

    @Override
    public void listCustomContentStates(ListCustomContentStatesRequest request,
            StreamObserver<ListCustomContentStatesResponse> observer) {
        v1Content.listCustomContentStates(request, observer);
    }

    @Override
    public void listSpaceContentStates(ListSpaceContentStatesRequest request,
            StreamObserver<ListSpaceContentStatesResponse> observer) {
        v1Content.listSpaceContentStates(request, observer);
    }

    @Override
    public void getContentStateSettings(GetContentStateSettingsRequest request,
            StreamObserver<GetContentStateSettingsResponse> observer) {
        v1Content.getContentStateSettings(request, observer);
    }

    @Override
    public void listContentWithState(ListContentWithStateRequest request,
            StreamObserver<ListContentWithStateResponse> observer) {
        v1Content.listContentWithState(request, observer);
    }

    @Override
    public void getSpaceSettings(GetSpaceSettingsRequest request,
            StreamObserver<GetSpaceSettingsResponse> observer) {
        v1Content.getSpaceSettings(request, observer);
    }

    @Override
    public void searchGroups(SearchGroupsRequest request,
            StreamObserver<SearchGroupsResponse> observer) {
        v1Content.searchGroups(request, observer);
    }

    @Override
    public void listLongRunningTasks(ListLongRunningTasksRequest request,
            StreamObserver<ListLongRunningTasksResponse> observer) {
        v1Content.listLongRunningTasks(request, observer);
    }

    @Override
    public void getAnonymousUser(GetAnonymousUserRequest request,
            StreamObserver<GetAnonymousUserResponse> observer) {
        v1Content.getAnonymousUser(request, observer);
    }

    @Override
    public void getWatchStatus(GetWatchStatusRequest request,
            StreamObserver<GetWatchStatusResponse> observer) {
        v1Content.getWatchStatus(request, observer);
    }

    @Override
    public void listContentWatches(ListContentWatchesRequest request,
            StreamObserver<ListContentWatchesResponse> observer) {
        v1Content.listContentWatches(request, observer);
    }

    @Override
    public void listSpaceWatches(ListSpaceWatchesRequest request,
            StreamObserver<ListSpaceWatchesResponse> observer) {
        v1Content.listSpaceWatches(request, observer);
    }

    @Override
    public void listContentTemplates(ListContentTemplatesRequest request,
            StreamObserver<ListContentTemplatesResponse> observer) {
        v1Content.listContentTemplates(request, observer);
    }

    @Override
    public void listBlueprintTemplates(ListBlueprintTemplatesRequest request,
            StreamObserver<ListBlueprintTemplatesResponse> observer) {
        v1Content.listBlueprintTemplates(request, observer);
    }

    @Override
    public void getContentTemplate(GetContentTemplateRequest request,
            StreamObserver<GetContentTemplateResponse> observer) {
        v1Content.getContentTemplate(request, observer);
    }

    @Override
    public void listRelationTargets(ListRelationTargetsRequest request,
            StreamObserver<ListRelationTargetsResponse> observer) {
        v1Content.listRelationTargets(request, observer);
    }

    @Override
    public void listRelationSources(ListRelationSourcesRequest request,
            StreamObserver<ListRelationSourcesResponse> observer) {
        v1Content.listRelationSources(request, observer);
    }

    @Override
    public void getRelation(GetRelationRequest request,
            StreamObserver<GetRelationResponse> observer) {
        v1Content.getRelation(request, observer);
    }

    @Override
    public void listUserPropertyKeys(ListUserPropertyKeysRequest request,
            StreamObserver<ListUserPropertyKeysResponse> observer) {
        v1Content.listUserPropertyKeys(request, observer);
    }

    @Override
    public void getUserProperty(GetUserPropertyRequest request,
            StreamObserver<GetUserPropertyResponse> observer) {
        v1Content.getUserProperty(request, observer);
    }

    @Override
    public void listAuditRecords(ListAuditRecordsRequest request,
            StreamObserver<ListAuditRecordsResponse> observer) {
        v1Site.listAuditRecords(request, observer);
    }

    @Override
    public void listRecentAuditRecords(ListRecentAuditRecordsRequest request,
            StreamObserver<ListRecentAuditRecordsResponse> observer) {
        v1Site.listRecentAuditRecords(request, observer);
    }

    @Override
    public void exportAuditRecords(ExportAuditRecordsRequest request,
            StreamObserver<ExportAuditRecordsResponse> observer) {
        v1Site.exportAuditRecords(request, observer);
    }

    @Override
    public void getAuditRetentionPeriod(GetAuditRetentionPeriodRequest request,
            StreamObserver<GetAuditRetentionPeriodResponse> observer) {
        v1Site.getAuditRetentionPeriod(request, observer);
    }

    @Override
    public void listThemes(ListThemesRequest request, StreamObserver<ListThemesResponse> observer) {
        v1Site.listThemes(request, observer);
    }

    @Override
    public void getGlobalTheme(GetGlobalThemeRequest request,
            StreamObserver<GetGlobalThemeResponse> observer) {
        v1Site.getGlobalTheme(request, observer);
    }

    @Override
    public void getTheme(GetThemeRequest request, StreamObserver<GetThemeResponse> observer) {
        v1Site.getTheme(request, observer);
    }

    @Override
    public void getSpaceTheme(GetSpaceThemeRequest request,
            StreamObserver<GetSpaceThemeResponse> observer) {
        v1Site.getSpaceTheme(request, observer);
    }

    @Override
    public void getLookAndFeelSettings(GetLookAndFeelSettingsRequest request,
            StreamObserver<GetLookAndFeelSettingsResponse> observer) {
        v1Site.getLookAndFeelSettings(request, observer);
    }

    @Override
    public void getSystemInfo(GetSystemInfoRequest request,
            StreamObserver<GetSystemInfoResponse> observer) {
        v1Site.getSystemInfo(request, observer);
    }

    @Override
    public void startBodyConversion(StartBodyConversionRequest request,
            StreamObserver<StartBodyConversionResponse> observer) {
        v1Site.startBodyConversion(request, observer);
    }

    @Override
    public void getBodyConversion(GetBodyConversionRequest request,
            StreamObserver<GetBodyConversionResponse> observer) {
        v1Site.getBodyConversion(request, observer);
    }

    @Override
    public void startBodyConversions(StartBodyConversionsRequest request,
            StreamObserver<StartBodyConversionsResponse> observer) {
        v1Site.startBodyConversions(request, observer);
    }

    @Override
    public void batchGetBodyConversions(BatchGetBodyConversionsRequest request,
            StreamObserver<BatchGetBodyConversionsResponse> observer) {
        v1Site.batchGetBodyConversions(request, observer);
    }

    @Override
    public void getMacroBody(GetMacroBodyRequest request,
            StreamObserver<GetMacroBodyResponse> observer) {
        v1Site.getMacroBody(request, observer);
    }

    @Override
    public void convertMacroBody(ConvertMacroBodyRequest request,
            StreamObserver<ConvertMacroBodyResponse> observer) {
        v1Site.convertMacroBody(request, observer);
    }

    @Override
    public void startMacroBodyConversion(StartMacroBodyConversionRequest request,
            StreamObserver<StartMacroBodyConversionResponse> observer) {
        v1Site.startMacroBodyConversion(request, observer);
    }

    @Override
    public void getContentViews(GetContentViewsRequest request,
            StreamObserver<GetContentViewsResponse> observer) {
        v1Site.getContentViews(request, observer);
    }

    @Override
    public void getContentViewers(GetContentViewersRequest request,
            StreamObserver<GetContentViewersResponse> observer) {
        v1Site.getContentViewers(request, observer);
    }

    /** Delegates to {@link SyncHandlers}. */
    ConfluenceCrawler crawler(String connectionId, ChangeSink sink) {
        return sync.crawler(connectionId, sink);
    }

    /** Delegates to {@link SyncHandlers}. */
    List<String> spaceScope(SyncRequest request) {
        return sync.spaceScope(request);
    }

    @Override
    public void sync(SyncRequest request, StreamObserver<SyncResponse> observer) {
        sync.sync(request, observer);
    }

    /** Delegates to {@link SyncHandlers}. */
    void sync(SyncRequest request, StreamObserver<SyncResponse> observer,
            ContentInventory inventory) {
        sync.sync(request, observer, inventory);
    }

    @Override
    public void probeConnection(ProbeConnectionRequest request,
            StreamObserver<ProbeConnectionResponse> observer) {
        sync.probeConnection(request, observer);
    }

    @Override
    public void createPage(CreatePageRequest request, StreamObserver<CreatePageResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createPage);
    }

    @Override
    public void updatePage(UpdatePageRequest request, StreamObserver<UpdatePageResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updatePage);
    }

    @Override
    public void deletePage(DeletePageRequest request, StreamObserver<DeletePageResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deletePage);
    }

    @Override
    public void updatePageTitle(UpdatePageTitleRequest request,
            StreamObserver<UpdatePageTitleResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updatePageTitle);
    }

    @Override
    public void copyPage(CopyPageRequest request, StreamObserver<CopyPageResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::copyPage);
    }

    @Override
    public void copyPageHierarchy(CopyPageHierarchyRequest request,
            StreamObserver<CopyPageHierarchyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::copyPageHierarchy);
    }

    @Override
    public void archivePages(ArchivePagesRequest request,
            StreamObserver<ArchivePagesResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::archivePages);
    }

    @Override
    public void createGroup(CreateGroupRequest request,
            StreamObserver<CreateGroupResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createGroup);
    }

    @Override
    public void deleteGroup(DeleteGroupRequest request,
            StreamObserver<DeleteGroupResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteGroup);
    }

    @Override
    public void addGroupMember(AddGroupMemberRequest request,
            StreamObserver<AddGroupMemberResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::addGroupMember);
    }

    @Override
    public void removeGroupMember(RemoveGroupMemberRequest request,
            StreamObserver<RemoveGroupMemberResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::removeGroupMember);
    }

    @Override
    public void createBlogPost(CreateBlogPostRequest request,
            StreamObserver<CreateBlogPostResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createBlogPost);
    }

    @Override
    public void updateBlogPost(UpdateBlogPostRequest request,
            StreamObserver<UpdateBlogPostResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateBlogPost);
    }

    @Override
    public void deleteBlogPost(DeleteBlogPostRequest request,
            StreamObserver<DeleteBlogPostResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteBlogPost);
    }

    @Override
    public void createFooterComment(CreateFooterCommentRequest request,
            StreamObserver<CreateFooterCommentResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createFooterComment);
    }

    @Override
    public void updateFooterComment(UpdateFooterCommentRequest request,
            StreamObserver<UpdateFooterCommentResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateFooterComment);
    }

    @Override
    public void deleteFooterComment(DeleteFooterCommentRequest request,
            StreamObserver<DeleteFooterCommentResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteFooterComment);
    }

    @Override
    public void createInlineComment(CreateInlineCommentRequest request,
            StreamObserver<CreateInlineCommentResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createInlineComment);
    }

    @Override
    public void updateInlineComment(UpdateInlineCommentRequest request,
            StreamObserver<UpdateInlineCommentResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateInlineComment);
    }

    @Override
    public void deleteInlineComment(DeleteInlineCommentRequest request,
            StreamObserver<DeleteInlineCommentResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteInlineComment);
    }

    @Override
    public void createCustomContent(CreateCustomContentRequest request,
            StreamObserver<CreateCustomContentResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createCustomContent);
    }

    @Override
    public void updateCustomContent(UpdateCustomContentRequest request,
            StreamObserver<UpdateCustomContentResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateCustomContent);
    }

    @Override
    public void deleteCustomContent(DeleteCustomContentRequest request,
            StreamObserver<DeleteCustomContentResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteCustomContent);
    }

    @Override
    public void createDatabase(CreateDatabaseRequest request,
            StreamObserver<CreateDatabaseResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createDatabase);
    }

    @Override
    public void deleteDatabase(DeleteDatabaseRequest request,
            StreamObserver<DeleteDatabaseResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteDatabase);
    }

    @Override
    public void createFolder(CreateFolderRequest request,
            StreamObserver<CreateFolderResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createFolder);
    }

    @Override
    public void deleteFolder(DeleteFolderRequest request,
            StreamObserver<DeleteFolderResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteFolder);
    }

    @Override
    public void createWhiteboard(CreateWhiteboardRequest request,
            StreamObserver<CreateWhiteboardResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createWhiteboard);
    }

    @Override
    public void deleteWhiteboard(DeleteWhiteboardRequest request,
            StreamObserver<DeleteWhiteboardResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteWhiteboard);
    }

    @Override
    public void createSmartLink(CreateSmartLinkRequest request,
            StreamObserver<CreateSmartLinkResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createSmartLink);
    }

    @Override
    public void deleteSmartLink(DeleteSmartLinkRequest request,
            StreamObserver<DeleteSmartLinkResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteSmartLink);
    }

    @Override
    public void deleteAttachment(DeleteAttachmentRequest request,
            StreamObserver<DeleteAttachmentResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteAttachment);
    }

    @Override
    public void createSpace(CreateSpaceRequest request,
            StreamObserver<CreateSpaceResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createSpace);
    }

    @Override
    public void updateTask(UpdateTaskRequest request, StreamObserver<UpdateTaskResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateTask);
    }

    @Override
    public void createContentProperty(CreateContentPropertyRequest request,
            StreamObserver<CreateContentPropertyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createContentProperty);
    }

    @Override
    public void updateContentProperty(UpdateContentPropertyRequest request,
            StreamObserver<UpdateContentPropertyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateContentProperty);
    }

    @Override
    public void deleteContentProperty(DeleteContentPropertyRequest request,
            StreamObserver<DeleteContentPropertyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteContentProperty);
    }

    @Override
    public void createSpaceProperty(CreateSpacePropertyRequest request,
            StreamObserver<CreateSpacePropertyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createSpaceProperty);
    }

    @Override
    public void updateSpaceProperty(UpdateSpacePropertyRequest request,
            StreamObserver<UpdateSpacePropertyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateSpaceProperty);
    }

    @Override
    public void deleteSpaceProperty(DeleteSpacePropertyRequest request,
            StreamObserver<DeleteSpacePropertyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteSpaceProperty);
    }

    @Override
    public void setAppProperty(SetAppPropertyRequest request,
            StreamObserver<SetAppPropertyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::setAppProperty);
    }

    @Override
    public void deleteAppProperty(DeleteAppPropertyRequest request,
            StreamObserver<DeleteAppPropertyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteAppProperty);
    }

    @Override
    public void setContentState(SetContentStateRequest request,
            StreamObserver<SetContentStateResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::setContentState);
    }

    @Override
    public void removeContentState(RemoveContentStateRequest request,
            StreamObserver<RemoveContentStateResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::removeContentState);
    }

    @Override
    public void movePage(MovePageRequest request,
            StreamObserver<MovePageResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::movePage);
    }

    @Override
    public void deletePageTree(DeletePageTreeRequest request,
            StreamObserver<DeletePageTreeResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deletePageTree);
    }

    @Override
    public void restoreContentVersion(RestoreContentVersionRequest request,
            StreamObserver<RestoreContentVersionResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::restoreContentVersion);
    }

    @Override
    public void deleteContentVersion(DeleteContentVersionRequest request,
            StreamObserver<DeleteContentVersionResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteContentVersion);
    }

    @Override
    public void updateAttachmentProperties(UpdateAttachmentPropertiesRequest request,
            StreamObserver<UpdateAttachmentPropertiesResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateAttachmentProperties);
    }

    @Override
    public void updateSpace(UpdateSpaceRequest request,
            StreamObserver<UpdateSpaceResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateSpace);
    }

    @Override
    public void updateSpaceSettings(UpdateSpaceSettingsRequest request,
            StreamObserver<UpdateSpaceSettingsResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateSpaceSettings);
    }

    @Override
    public void addSpaceLabels(AddSpaceLabelsRequest request,
            StreamObserver<AddSpaceLabelsResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::addSpaceLabels);
    }

    @Override
    public void removeSpaceLabel(RemoveSpaceLabelRequest request,
            StreamObserver<RemoveSpaceLabelResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::removeSpaceLabel);
    }

    @Override
    public void addSpacePermission(AddSpacePermissionRequest request,
            StreamObserver<AddSpacePermissionResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::addSpacePermission);
    }

    @Override
    public void setSpaceCustomContentPermissions(SetSpaceCustomContentPermissionsRequest request,
            StreamObserver<SetSpaceCustomContentPermissionsResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::setSpaceCustomContentPermissions);
    }

    @Override
    public void removeSpacePermission(RemoveSpacePermissionRequest request,
            StreamObserver<RemoveSpacePermissionResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::removeSpacePermission);
    }

    @Override
    public void addWatcher(AddWatcherRequest request,
            StreamObserver<AddWatcherResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::addWatcher);
    }

    @Override
    public void removeWatcher(RemoveWatcherRequest request,
            StreamObserver<RemoveWatcherResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::removeWatcher);
    }

    @Override
    public void createContentTemplate(CreateContentTemplateRequest request,
            StreamObserver<CreateContentTemplateResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createContentTemplate);
    }

    @Override
    public void updateContentTemplate(UpdateContentTemplateRequest request,
            StreamObserver<UpdateContentTemplateResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateContentTemplate);
    }

    @Override
    public void deleteContentTemplate(DeleteContentTemplateRequest request,
            StreamObserver<DeleteContentTemplateResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteContentTemplate);
    }

    @Override
    public void createRelation(CreateRelationRequest request,
            StreamObserver<CreateRelationResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createRelation);
    }

    @Override
    public void deleteRelation(DeleteRelationRequest request,
            StreamObserver<DeleteRelationResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteRelation);
    }

    @Override
    public void createUserProperty(CreateUserPropertyRequest request,
            StreamObserver<CreateUserPropertyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createUserProperty);
    }

    @Override
    public void updateUserProperty(UpdateUserPropertyRequest request,
            StreamObserver<UpdateUserPropertyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateUserProperty);
    }

    @Override
    public void deleteUserProperty(DeleteUserPropertyRequest request,
            StreamObserver<DeleteUserPropertyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteUserProperty);
    }

    @Override
    public void publishBlueprintDraft(PublishBlueprintDraftRequest request,
            StreamObserver<PublishBlueprintDraftResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::publishBlueprintDraft);
    }

    @Override
    public void setAuditRetentionPeriod(SetAuditRetentionPeriodRequest request,
            StreamObserver<SetAuditRetentionPeriodResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::setAuditRetentionPeriod);
    }

    @Override
    public void createAuditRecord(CreateAuditRecordRequest request,
            StreamObserver<CreateAuditRecordResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createAuditRecord);
    }

    @Override
    public void selectLookAndFeel(SelectLookAndFeelRequest request,
            StreamObserver<SelectLookAndFeelResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::selectLookAndFeel);
    }

    @Override
    public void updateCustomLookAndFeel(UpdateCustomLookAndFeelRequest request,
            StreamObserver<UpdateCustomLookAndFeelResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateCustomLookAndFeel);
    }

    @Override
    public void resetCustomLookAndFeel(ResetCustomLookAndFeelRequest request,
            StreamObserver<ResetCustomLookAndFeelResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::resetCustomLookAndFeel);
    }

    @Override
    public void setSpaceTheme(SetSpaceThemeRequest request,
            StreamObserver<SetSpaceThemeResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::setSpaceTheme);
    }

    @Override
    public void resetSpaceTheme(ResetSpaceThemeRequest request,
            StreamObserver<ResetSpaceThemeResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::resetSpaceTheme);
    }

    @Override
    public void addLabels(AddLabelsRequest request, StreamObserver<AddLabelsResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::addLabels);
    }

    @Override
    public void removeLabel(RemoveLabelRequest request,
            StreamObserver<RemoveLabelResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::removeLabel);
    }

    @Override
    public void addContentPermissions(AddContentPermissionsRequest request,
            StreamObserver<AddContentPermissionsResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::addContentPermissions);
    }

    @Override
    public void setContentPermissions(SetContentPermissionsRequest request,
            StreamObserver<SetContentPermissionsResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::setContentPermissions);
    }

    @Override
    public void deleteContentPermissions(DeleteContentPermissionsRequest request,
            StreamObserver<DeleteContentPermissionsResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteContentPermissions);
    }

    @Override
    public void setRestrictionState(SetRestrictionStateRequest request,
            StreamObserver<SetRestrictionStateResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::setRestrictionState);
    }

    @Override
    public void setContentClassificationLevel(SetContentClassificationLevelRequest request,
            StreamObserver<SetContentClassificationLevelResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::setContentClassificationLevel);
    }

    @Override
    public void resetContentClassificationLevel(ResetContentClassificationLevelRequest request,
            StreamObserver<ResetContentClassificationLevelResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::resetContentClassificationLevel);
    }

    @Override
    public void updateSpaceDefaultClassificationLevel(UpdateSpaceDefaultClassificationLevelRequest request,
            StreamObserver<UpdateSpaceDefaultClassificationLevelResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateSpaceDefaultClassificationLevel);
    }

    @Override
    public void deleteSpaceDefaultClassificationLevel(DeleteSpaceDefaultClassificationLevelRequest request,
            StreamObserver<DeleteSpaceDefaultClassificationLevelResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteSpaceDefaultClassificationLevel);
    }

    @Override
    public void createSpaceRole(CreateSpaceRoleRequest request,
            StreamObserver<CreateSpaceRoleResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::createSpaceRole);
    }

    @Override
    public void updateSpaceRole(UpdateSpaceRoleRequest request,
            StreamObserver<UpdateSpaceRoleResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::updateSpaceRole);
    }

    @Override
    public void deleteSpace(DeleteSpaceRequest request,
            StreamObserver<DeleteSpaceResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteSpace);
    }

    @Override
    public void deleteSpaceRole(DeleteSpaceRoleRequest request,
            StreamObserver<DeleteSpaceRoleResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::deleteSpaceRole);
    }

    @Override
    public void setSpaceRoleAssignments(SetSpaceRoleAssignmentsRequest request,
            StreamObserver<SetSpaceRoleAssignmentsResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::setSpaceRoleAssignments);
    }

    @Override
    public void generateSpacePermissionTransitionCombinations(
            GenerateSpacePermissionTransitionCombinationsRequest request,
            StreamObserver<GenerateSpacePermissionTransitionCombinationsResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::generateSpacePermissionTransitionCombinations);
    }

    @Override
    public void bulkAssignSpaceRoles(BulkAssignSpaceRolesRequest request,
            StreamObserver<BulkAssignSpaceRolesResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::bulkAssignSpaceRoles);
    }

    @Override
    public void bulkRemoveSpaceAccess(BulkRemoveSpaceAccessRequest request,
            StreamObserver<BulkRemoveSpaceAccessResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::bulkRemoveSpaceAccess);
    }

    @Override
    public void inviteByEmail(InviteByEmailRequest request,
            StreamObserver<InviteByEmailResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::inviteByEmail);
    }

    @Override
    public void redactPage(RedactPageRequest request, StreamObserver<RedactPageResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::redactPage);
    }

    @Override
    public void redactBlogPost(RedactBlogPostRequest request,
            StreamObserver<RedactBlogPostResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::redactBlogPost);
    }

    @Override
    public void enableAdminKey(EnableAdminKeyRequest request,
            StreamObserver<EnableAdminKeyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::enableAdminKey);
    }

    @Override
    public void disableAdminKey(DisableAdminKeyRequest request,
            StreamObserver<DisableAdminKeyResponse> observer) {
        writes.write(request.getConnectionId(), request, observer, ConfluenceWriter::disableAdminKey);
    }

    @Override
    public StreamObserver<MutateRequest> mutate(StreamObserver<MutateResponse> observer) {
        return writes.mutate(observer);
    }

    @Override
    public StreamObserver<UploadAttachmentRequest> uploadAttachment(
            StreamObserver<UploadAttachmentResponse> observer) {
        return writes.uploadAttachment(observer);
    }
}
