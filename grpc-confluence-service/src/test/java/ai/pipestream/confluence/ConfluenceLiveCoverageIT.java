package ai.pipestream.confluence;

import ai.pipestream.sync.v1.AclCompleteness;
import ai.pipestream.confluence.v1.*;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.FetchCompleted;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.ScopeCompleted;
import com.google.protobuf.Message;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Calls every read rpc of {@code ConfluenceService} once against the real
 * Confluence workspace (write rpcs are reported SKIPPED; see
 * {@link ConfluenceLiveWriteIT}) and writes a coverage report
 * ({@code build/live-coverage.md}, also printed to stdout).
 *
 * <p>Gated on the same credentials as {@link ConfluenceLiveSmokeIT}
 * ({@code CONFLUENCE_EMAIL} + {@code CONFLUENCE_API_TOKEN}, or the
 * {@code CONFLUENCE_USER} / {@code CONFLUENCE_TOKEN} aliases; base URL from
 * {@code CONFLUENCE_BASE_URL}), optionally {@code CONFLUENCE_SPACES} to pick
 * the candidate spaces. Excluded from the default {@code test} task; run with
 * {@code ./gradlew :grpc-confluence-service:liveCoverageTest}.</p>
 *
 * <p>Ids are discovered first (space, page, blog post, attachment, comments,
 * tree nodes, label, task, user, ...); an entity kind the tenant does not
 * have is reported SKIPPED. The test fails only on defects in this
 * codebase: INTERNAL / UNKNOWN that is not an upstream 5xx, a mapping
 * (validation) failure, a download byte mismatch, duplicate Sync entity ids,
 * or a non-gRPC exception. Permission and not-found answers are reported,
 * not failed. Credential values never reach the report or stdout.</p>
 */
class ConfluenceLiveCoverageIT {

    private static final String DEFAULT_BASE_URL = "https://pipestreamai.atlassian.net/wiki";
    private static final ConfluenceValidator VALIDATOR = ConfluenceValidator.create();
    private static final String TAG = "[ConfluenceLiveCoverageIT] ";

    /** Max items read from a list stream before the call is cancelled. */
    private static final int LIST_CAP = 5;
    /** Max candidate spaces probed when picking the richest one. */
    private static final int SPACE_CANDIDATES = 5;
    /** Max tree entries read while discovering whiteboards, databases, ... */
    private static final int TREE_CAP = 200;
    /** Attachments above this size are not downloaded. */
    private static final long DOWNLOAD_CAP = 10L * 1024 * 1024;
    /** Safety valve on the one Sync pass (SyncRequest has no bound of its own). */
    private static final int SYNC_MESSAGE_CAP = 5000;
    private static final long SYNC_DEADLINE_MINUTES = 10;
    private static final long CALL_DEADLINE_SECONDS = 90;

    /** Served upstream to app (Connect/Forge) credentials only. */
    private static final Set<String> APP_CREDENTIAL_RPCS = Set.of(
            "ListDataPolicySpaces", "GetDataPolicyMetadata", "ListAppProperties", "GetAppProperty");
    /** Need an admin user (or an enabled admin key) upstream. */
    private static final Set<String> ADMIN_RPCS = Set.of(
            "GetAdminKey", "ListSpacePermissionTransitionCombinations",
            "GetSpacePermissionTransitionTask");
    /** Access-control owners: Sync stamps security_completeness on these. */
    private static final Set<ConfluenceEntity.EntityCase> SECURITY_OWNERS = Set.of(
            ConfluenceEntity.EntityCase.SPACE, ConfluenceEntity.EntityCase.PAGE,
            ConfluenceEntity.EntityCase.BLOG_POST, ConfluenceEntity.EntityCase.WHITEBOARD,
            ConfluenceEntity.EntityCase.DATABASE, ConfluenceEntity.EntityCase.FOLDER,
            ConfluenceEntity.EntityCase.RESTRICTION_STATE);

    /** The v2 route each rpc is served by (the main one, for the report). */
    private static final Map<String, String> ROUTES = Map.ofEntries(
            Map.entry("ListSpaces", "GET /spaces"),
            Map.entry("StreamSpaces", "GET /spaces"),
            Map.entry("GetSpace", "GET /spaces/{id}"),
            Map.entry("GetPage", "GET /pages/{id}"),
            Map.entry("GetBlogPost", "GET /blogposts/{id}"),
            Map.entry("ListPages", "GET /pages, GET /labels/{id}/pages"),
            Map.entry("ListBlogPosts", "GET /blogposts, GET /spaces/{id}/blogposts"),
            Map.entry("GetAttachment", "GET /attachments/{id}"),
            Map.entry("ListAttachments", "GET /pages/{id}/attachments"),
            Map.entry("DownloadAttachment", "GET /attachments/{id} + download link"),
            Map.entry("DownloadAttachmentThumbnail", "GET /attachments/{id}/thumbnail/download"),
            Map.entry("ListComments", "GET /pages/{id}/{footer|inline}-comments"),
            Map.entry("GetComment", "GET /{footer|inline}-comments/{id}"),
            Map.entry("ListCustomContent", "GET /spaces/{id}/custom-content"),
            Map.entry("GetCustomContent", "GET /custom-content/{id}"),
            Map.entry("GetWhiteboard", "GET /whiteboards/{id}"),
            Map.entry("GetDatabase", "GET /databases/{id}"),
            Map.entry("GetFolder", "GET /folders/{id}"),
            Map.entry("GetSmartLink", "GET /embeds/{id}"),
            Map.entry("ListChildren", "GET /{type}/{id}/direct-children"),
            Map.entry("ListDescendants", "GET /{type}/{id}/descendants"),
            Map.entry("ListAncestors", "GET /{type}/{id}/ancestors"),
            Map.entry("ListDatabaseFields", "GET /databases/{id}/fields"),
            Map.entry("ListDatabaseEntries", "GET /databases/{id}/entries"),
            Map.entry("GetDatabaseEntry", "GET /databases/{id}/entries/{entryId}"),
            Map.entry("ListDatabaseViews", "GET /databases/{id}/views"),
            Map.entry("ListLabels", "GET /spaces/{id}/content/labels, GET /{type}/{id}/labels"),
            Map.entry("ListVersions", "GET /{type}/{id}/versions"),
            Map.entry("GetVersion", "GET /{type}/{id}/versions/{n}"),
            Map.entry("ListLikes", "GET /{type}/{id}/likes/users"),
            Map.entry("GetLikeCount", "GET /{type}/{id}/likes/count"),
            Map.entry("ListOperations", "GET /{type}/{id}/operations, GET /spaces/{id}/operations"),
            Map.entry("ListTasks", "GET /tasks"),
            Map.entry("GetTask", "GET /tasks/{id}"),
            Map.entry("BatchGetUsers", "POST /users-bulk"),
            Map.entry("CheckAccessByEmail", "POST /user/access/check-access-by-email"),
            Map.entry("ListClassificationLevels", "GET /classification-levels"),
            Map.entry("GetClassificationLevel", "GET /{type}/{id}/classification-level"),
            Map.entry("ListDataPolicySpaces", "GET /data-policies/spaces"),
            Map.entry("GetDataPolicyMetadata", "GET /data-policies/metadata"),
            Map.entry("ListContentProperties", "GET /{type}/{id}/properties"),
            Map.entry("ListSpaceProperties", "GET /spaces/{id}/properties"),
            Map.entry("GetContentProperty", "GET /{type}/{id}/properties/{propertyId}"),
            Map.entry("GetSpaceProperty", "GET /spaces/{id}/properties/{propertyId}"),
            Map.entry("ListAppProperties", "GET /app/properties"),
            Map.entry("GetAppProperty", "GET /app/properties/{key}"),
            Map.entry("GetRestrictionState", "GET /{type}/{id}/restriction-state"),
            Map.entry("GetContentAccess", "GET /{type}/{id}, /ancestors, /restriction-state, /permissions"),
            Map.entry("CheckContentPermission", "v1 POST /rest/api/content/{id}/permission/check"),
            Map.entry("GetGroup", "v1 GET /rest/api/group/by-id"),
            Map.entry("ListGroups", "v1 GET /rest/api/group"),
            Map.entry("SearchContent", "v1 GET /rest/api/search"),
            Map.entry("SearchUsers", "v1 GET /rest/api/search/user"),
            Map.entry("GetContentState", "v1 GET /rest/api/content/{id}/state"),
            Map.entry("GetAvailableContentStates", "v1 GET /rest/api/content/{id}/state/available"),
            Map.entry("ListCustomContentStates", "v1 GET /rest/api/content-states"),
            Map.entry("ListSpaceContentStates", "v1 GET /rest/api/space/{spaceKey}/state"),
            Map.entry("GetContentStateSettings", "v1 GET /rest/api/space/{spaceKey}/state/settings"),
            Map.entry("ListContentWithState", "v1 GET /rest/api/space/{spaceKey}/state/content"),
            Map.entry("GetSpaceSettings", "v1 GET /rest/api/space/{spaceKey}/settings"),
            Map.entry("SearchGroups", "v1 GET /rest/api/group/picker"),
            Map.entry("ListLongRunningTasks", "v1 GET /rest/api/longtask"),
            Map.entry("GetAnonymousUser", "v1 GET /rest/api/user/anonymous"),
            Map.entry("ListAuditRecords", "v1 GET /rest/api/audit"),
            Map.entry("ListRecentAuditRecords", "v1 GET /rest/api/audit/since"),
            Map.entry("ExportAuditRecords", "v1 GET /rest/api/audit/export"),
            Map.entry("GetAuditRetentionPeriod", "v1 GET /rest/api/audit/retention"),
            Map.entry("ListThemes", "v1 GET /rest/api/settings/theme"),
            Map.entry("GetGlobalTheme", "v1 GET /rest/api/settings/theme/selected"),
            Map.entry("GetTheme", "v1 GET /rest/api/settings/theme/{themeKey}"),
            Map.entry("GetSpaceTheme", "v1 GET /rest/api/space/{spaceKey}/theme"),
            Map.entry("GetLookAndFeelSettings", "v1 GET /rest/api/settings/lookandfeel"),
            Map.entry("GetSystemInfo", "v1 GET /rest/api/settings/systemInfo"),
            Map.entry("StartBodyConversion", "v1 POST /rest/api/contentbody/convert/async/{to}"),
            Map.entry("GetBodyConversion", "v1 GET /rest/api/contentbody/convert/async/{id}"),
            Map.entry("StartBodyConversions",
                    "v1 POST /rest/api/contentbody/convert/async/bulk/tasks"),
            Map.entry("BatchGetBodyConversions",
                    "v1 GET /rest/api/contentbody/convert/async/bulk/tasks"),
            Map.entry("GetMacroBody",
                    "v1 GET /rest/api/content/{id}/history/{version}/macro/id/{macroId}"),
            Map.entry("ConvertMacroBody",
                    "v1 GET /rest/api/content/{id}/history/{version}/macro/id/{macroId}/convert/{to}"),
            Map.entry("StartMacroBodyConversion",
                    "v1 GET /rest/api/content/{id}/history/{version}/macro/id/{macroId}/convert/async/{to}"),
            Map.entry("GetContentViews", "v1 GET /rest/api/analytics/content/{contentId}/views"),
            Map.entry("GetContentViewers", "v1 GET /rest/api/analytics/content/{contentId}/viewers"),
            Map.entry("GetWatchStatus", "v1 GET /rest/api/user/watch/{content|label|space}/{id}"),
            Map.entry("ListContentWatches", "v1 GET /rest/api/content/{id}/notification/child-created"),
            Map.entry("ListSpaceWatches", "v1 GET /rest/api/space/{spaceKey}/watch, "
                    + "/rest/api/content/{id}/notification/created"),
            Map.entry("ListContentTemplates", "v1 GET /rest/api/template/page"),
            Map.entry("ListBlueprintTemplates", "v1 GET /rest/api/template/blueprint"),
            Map.entry("GetContentTemplate", "v1 GET /rest/api/template/{contentTemplateId}"),
            Map.entry("ListRelationTargets", "v1 GET /rest/api/relation/{relationName}/from/"
                    + "{sourceType}/{sourceKey}/to/{targetType}"),
            Map.entry("ListRelationSources", "v1 GET /rest/api/relation/{relationName}/to/"
                    + "{targetType}/{targetKey}/from/{sourceType}"),
            Map.entry("GetRelation", "v1 GET /rest/api/relation/{relationName}/from/{sourceType}/"
                    + "{sourceKey}/to/{targetType}/{targetKey}"),
            Map.entry("ListUserPropertyKeys", "v1 GET /rest/api/user/{userId}/property"),
            Map.entry("GetUserProperty", "v1 GET /rest/api/user/{userId}/property/{key}"),
            Map.entry("ListGroupMembers", "v1 GET /rest/api/group/{groupId}/membersByGroupId"),
            Map.entry("ListUserGroups", "v1 GET /rest/api/user/memberof"),
            Map.entry("ListContentPermissions", "GET /{type}/{id}/permissions"),
            Map.entry("ListSpacePermissionAssignments", "GET /spaces/{id}/permissions"),
            Map.entry("ListSpaceRoles", "GET /space-roles"),
            Map.entry("GetSpaceRole", "GET /space-roles/{id}"),
            Map.entry("ListSpacePermissions", "GET /space-permissions"),
            Map.entry("ListSpacePermissionTransitionCombinations",
                    "GET /space-permissions/transition/combinations"),
            Map.entry("GetSpacePermissionTransitionTask", "GET /space-permissions/transition/tasks/{taskId}"),
            Map.entry("ListSpaceRoleAssignments", "GET /spaces/{id}/role-assignments"),
            Map.entry("GetSpaceRoleMode", "GET /space-role-mode"),
            Map.entry("GetLongRunningTask", "GET /rest/api/longtask/{id}"),
            Map.entry("GetAdminKey", "GET /admin-key"),
            Map.entry("ResolveContentTypes", "POST /content/convert-ids-to-types"),
            Map.entry("Sync", "crawl of one space"),
            Map.entry("Extract", "crawl of one space"),
            Map.entry("Fetch", "one entity by id"),
            Map.entry("ProbeConnection", "GET /spaces"));

    private record Row(String rpc, String label, String outcome, String detail, boolean failure) {
    }

    private final List<Row> rows = new ArrayList<>();
    private final Map<String, String> discovered = new LinkedHashMap<>();
    private final List<String> syncLines = new ArrayList<>();
    private final List<String> extractLines = new ArrayList<>();
    private final List<String> fetchLines = new ArrayList<>();
    private String baseUrl;
    private ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub;
    private ConfluenceServiceGrpc.ConfluenceServiceBlockingStub syncStub;
    private String email;
    private String token;

    private static String credential(String canonical, String alias) {
        String value = System.getenv(canonical);
        if (value == null || value.isBlank()) {
            value = System.getenv(alias);
        }
        return value == null || value.isBlank() ? null : value;
    }

    @Test
    void everyRpcAgainstTheLiveWorkspace() throws Exception {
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
        List<String> spaceKeys = new ArrayList<>();
        String spacesEnv = System.getenv(ConfluenceConnectorConfig.ENV_SPACES);
        if (spacesEnv != null) {
            for (String part : Strings.split(spacesEnv, ',')) {
                if (!part.isBlank()) {
                    spaceKeys.add(part.strip());
                }
            }
        }
        Path out = Path.of(System.getProperty("liveCoverage.report", "build/live-coverage.md"));
        List<String> failures = run(baseUrl, email, token, spaceKeys, out);
        assertThat(failures).as("defects found by the live coverage run (see %s)", out).isEmpty();
    }

    /**
     * The whole run against {@code baseUrl}: exercises every rpc, writes and
     * prints the report, and answers the failure lines (empty when clean).
     */
    List<String> run(String baseUrl, String email, String token, List<String> spaceKeys, Path out)
            throws Exception {
        this.baseUrl = baseUrl;
        this.email = email;
        this.token = token;
        // Small REST pages for the per-rpc probes; the crawl gets the default.
        ConfluenceConnectorConfig probeConfig = ConfluenceConnectorConfig.builder()
                .baseUrl(baseUrl).email(email).apiToken(token).pageSize(25).build();
        ConfluenceConnectorConfig syncConfig = ConfluenceConnectorConfig.builder()
                .baseUrl(baseUrl).email(email).apiToken(token).build();
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        String probeName = InProcessServerBuilder.generateName();
        String syncName = InProcessServerBuilder.generateName();
        Server probeServer = InProcessServerBuilder.forName(probeName).executor(executor)
                .addService(new ConfluenceGrpcService(probeConfig, new ConfluenceClient(probeConfig),
                        ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES))
                .build().start();
        Server syncServer = InProcessServerBuilder.forName(syncName).executor(executor)
                .addService(new ConfluenceGrpcService(syncConfig, new ConfluenceClient(syncConfig),
                        ConfluenceGrpcService.DEFAULT_ATTACHMENT_MAX_BYTES))
                .build().start();
        ManagedChannel probeChannel = InProcessChannelBuilder.forName(probeName).build();
        ManagedChannel syncChannel = InProcessChannelBuilder.forName(syncName).build();
        Instant started = Instant.now();
        try {
            stub = ConfluenceServiceGrpc.newBlockingStub(probeChannel);
            syncStub = ConfluenceServiceGrpc.newBlockingStub(syncChannel);
            exercise(spaceKeys);
        } finally {
            probeChannel.shutdownNow();
            syncChannel.shutdownNow();
            probeServer.shutdownNow();
            syncServer.shutdownNow();
            probeServer.awaitTermination(10, TimeUnit.SECONDS);
            syncServer.awaitTermination(10, TimeUnit.SECONDS);
            executor.shutdownNow();
        }

        // Writes are never sent to a real workspace.
        ConfluenceWriteRoutes.rpcs().forEach(rpc ->
                rows.add(new Row(rpc, rpc, "SKIPPED", "write rpc: the live run is read-only", false)));

        // Every rpc of the service must have been called (or skipped for lack of data).
        Set<String> seen = new LinkedHashSet<>();
        rows.forEach(row -> seen.add(row.rpc()));
        for (MethodDescriptor<?, ?> method : ConfluenceServiceGrpc.getServiceDescriptor().getMethods()) {
            String rpc = method.getBareMethodName();
            if (!seen.contains(rpc)) {
                rows.add(new Row(rpc, rpc, "FAIL", "not exercised by this test", true));
            }
        }

        String report = report(URI.create(baseUrl).getHost(), started);
        Files.createDirectories(out.toAbsolutePath().getParent());
        Files.writeString(out, report, StandardCharsets.UTF_8);
        System.out.println(report);
        System.out.println(TAG + "report written to " + out.toAbsolutePath());

        List<String> failures = new ArrayList<>();
        rows.stream().filter(Row::failure)
                .forEach(row -> failures.add(scrub(row.label() + ": " + row.outcome() + " " + row.detail())));
        return failures;
    }

    // ======================================================================
    // THE RUN
    // ======================================================================

    // Exercises every rpc, the deprecated ListSpaces included.
    @SuppressWarnings("deprecation")
    private void exercise(List<String> spaceKeys) {
        // ------------------------------------------------------- spaces --
        int candidates = spaceKeys.isEmpty() ? SPACE_CANDIDATES : spaceKeys.size();
        List<StreamSpacesResponse> spaceRows = stream("StreamSpaces", "StreamSpaces", candidates,
                s -> s.streamSpaces(StreamSpacesRequest.newBuilder().addAllKeys(spaceKeys)
                        .setLimit(candidates).build()),
                list -> "keys " + join(list, r -> r.getSpace().getKey()));
        unary("ListSpaces", "ListSpaces (deprecated)",
                s -> s.listSpaces(ListSpacesRequest.newBuilder().addAllKeys(spaceKeys).setLimit(1).build()),
                r -> r.getSpacesCount() + " space(s)");
        if (spaceRows == null || spaceRows.isEmpty()) {
            skipAll("no space visible to the credentials");
            return;
        }
        Space space = null;
        Space syncSpace = null;
        int best = -1;
        int smallest = Integer.MAX_VALUE;
        for (StreamSpacesResponse row : spaceRows) {
            Space candidate = row.getSpace();
            int size = countContent(candidate.getId());
            if (size > best) {
                best = size;
                space = candidate;
            }
            if (size > 0 && size < smallest) {
                smallest = size;
                syncSpace = candidate;
            }
        }
        if (syncSpace == null) {
            syncSpace = space;
        }
        discovered.put("space (probes)", space.getKey() + " (" + space.getId() + ") \"" + space.getName()
                + "\", " + best + " pages+blog posts counted (capped at 50)");
        discovered.put("space (Sync)", syncSpace.getKey() + " (" + syncSpace.getId() + ")");
        String spaceId = space.getId();

        unary("GetSpace", "GetSpace [id, all includes]",
                s -> s.getSpace(GetSpaceRequest.newBuilder().setId(spaceId)
                        .setInclude(SpaceIncludes.newBuilder().setIcon(true).setOperations(true)
                                .setProperties(true).setPermissions(true).setRoleAssignments(true)
                                .setLabels(true))
                        .build()),
                r -> "key " + r.getSpace().getKey() + ", " + r.getSpace().getPermissionsCount()
                        + " permissions, " + r.getSpace().getSpacePropertiesCount() + " properties");
        String spaceKey = space.getKey();
        unary("GetSpace", "GetSpace [key]",
                s -> s.getSpace(GetSpaceRequest.newBuilder().setKey(spaceKey).build()),
                r -> "id " + r.getSpace().getId());

        // ------------------------------------------- pages and blog posts --
        List<ListPagesResponse> pages = stream("ListPages", "ListPages [space]", LIST_CAP,
                s -> s.listPages(ListPagesRequest.newBuilder().setSpaceId(spaceId).build()),
                list -> join(list, r -> r.getPage().getId()));
        String pageId = !space.getHomepageId().isBlank() ? space.getHomepageId()
                : pages == null || pages.isEmpty() ? null : pages.get(0).getPage().getId();
        Page page = pageId == null ? null : unary("GetPage", "GetPage [all includes]",
                s -> s.getPage(GetPageRequest.newBuilder().setId(pageId)
                        .setInclude(ContentIncludes.newBuilder().setLabels(true).setProperties(true)
                                .setOperations(true).setLikes(true).setVersions(true)
                                .setFavoritedByCurrentUser(true).setDirectChildren(true)
                                .setCollaborators(true))
                        .build()),
                r -> "\"" + r.getPage().getTitle() + "\" v" + r.getPage().getVersion().getNumber()).getPage();
        if (pageId == null) {
            skip("GetPage", "no page in the space");
        } else {
            discovered.put("page", pageId + (page == null ? "" : " \"" + page.getTitle() + "\""));
        }

        List<ListBlogPostsResponse> blogs = stream("ListBlogPosts", "ListBlogPosts [space]", LIST_CAP,
                s -> s.listBlogPosts(ListBlogPostsRequest.newBuilder().setSpaceId(spaceId).build()),
                list -> join(list, r -> r.getBlogPost().getId()));
        if (blogs != null && blogs.isEmpty()) {
            blogs = stream("ListBlogPosts", "ListBlogPosts [workspace]", 1,
                    s -> s.listBlogPosts(ListBlogPostsRequest.getDefaultInstance()),
                    list -> join(list, r -> r.getBlogPost().getId()));
        }
        String blogId = blogs == null || blogs.isEmpty() ? null : blogs.get(0).getBlogPost().getId();
        if (blogId == null) {
            skip("GetBlogPost", "no blog post found");
        } else {
            discovered.put("blog post", blogId + " \"" + blogs.get(0).getBlogPost().getTitle() + "\"");
            unary("GetBlogPost", "GetBlogPost",
                    s -> s.getBlogPost(GetBlogPostRequest.newBuilder().setId(blogId)
                            .setInclude(ContentIncludes.newBuilder().setLabels(true).setOperations(true))
                            .build()),
                    r -> "\"" + r.getBlogPost().getTitle() + "\"");
        }

        // --------------------------------------------------- attachments --
        Attachment attachment = attachments(pageId);

        // ------------------------------------------------------ comments --
        String footerId = comment(pageId, CommentKind.COMMENT_KIND_FOOTER, "footer");
        String inlineId = comment(pageId, CommentKind.COMMENT_KIND_INLINE, "inline");

        // ------------------------------------------------- content tree --
        Map<String, ContentTreeEntry> tree = tree(pageId, pages);
        String customType = null;
        for (String type : tree.keySet()) {
            if (type.startsWith("custom:")) {
                customType = type.substring("custom:".length());
                break;
            }
        }
        customContent(spaceId, customType, tree);
        treeNode("GetWhiteboard", tree.get("whiteboard"), id ->
                s -> s.getWhiteboard(GetWhiteboardRequest.newBuilder().setId(id).build()),
                r -> "\"" + r.getWhiteboard().getTitle() + "\"");
        treeNode("GetDatabase", tree.get("database"), id ->
                s -> s.getDatabase(GetDatabaseRequest.newBuilder().setId(id).build()),
                r -> "\"" + r.getDatabase().getTitle() + "\"");
        treeNode("GetFolder", tree.get("folder"), id ->
                s -> s.getFolder(GetFolderRequest.newBuilder().setId(id).build()),
                r -> "\"" + r.getFolder().getTitle() + "\"");
        treeNode("GetSmartLink", tree.get("embed"), id ->
                s -> s.getSmartLink(GetSmartLinkRequest.newBuilder().setId(id).build()),
                r -> "\"" + r.getSmartLink().getTitle() + "\"");
        database(tree.get("database"));

        if (pageId == null) {
            skip("ListChildren", "no page");
            skip("ListAncestors", "no page");
        } else {
            stream("ListChildren", "ListChildren [page]", LIST_CAP,
                    s -> s.listChildren(ListChildrenRequest.newBuilder().setParent(ref(
                            ContentType.CONTENT_TYPE_PAGE, pageId)).build()),
                    list -> join(list, r -> r.getEntry().getType() + ":" + r.getEntry().getId()));
            ContentTreeEntry deep = tree.get("deep-page");
            String ancestorOf = deep == null ? pageId : deep.getId();
            stream("ListAncestors", "ListAncestors [page]", LIST_CAP,
                    s -> s.listAncestors(ListAncestorsRequest.newBuilder().setContent(ref(
                            ContentType.CONTENT_TYPE_PAGE, ancestorOf)).build()),
                    list -> "of " + ancestorOf + ": " + join(list, r -> r.getAncestor().getId()));
        }

        // -------------------------------------------------------- labels --
        List<ListLabelsResponse> labels = stream("ListLabels", "ListLabels [space content]", LIST_CAP,
                s -> s.listLabels(ListLabelsRequest.newBuilder().setContentSpaceId(spaceId).build()),
                list -> join(list, r -> r.getLabel().getName()));
        if (pageId != null) {
            stream("ListLabels", "ListLabels [page]", LIST_CAP,
                    s -> s.listLabels(ListLabelsRequest.newBuilder().setContent(ref(
                            ContentType.CONTENT_TYPE_PAGE, pageId)).build()),
                    list -> join(list, r -> r.getLabel().getName()));
        }
        if (labels != null && !labels.isEmpty()) {
            Label label = labels.get(0).getLabel();
            discovered.put("label", label.getId() + " \"" + label.getName() + "\"");
            stream("ListPages", "ListPages [label]", 1,
                    s -> s.listPages(ListPagesRequest.newBuilder().setLabelId(label.getId()).build()),
                    list -> join(list, r -> r.getPage().getId()));
        }

        // --------------------------------- per-content sub-resources (page) --
        if (pageId == null) {
            for (String rpc : List.of("ListVersions", "GetVersion", "ListLikes", "GetLikeCount",
                    "ListContentProperties", "GetContentProperty", "GetRestrictionState",
                    "ListContentPermissions", "GetClassificationLevel")) {
                skip(rpc, "no page");
            }
        } else {
            ContentRef pageRef = ref(ContentType.CONTENT_TYPE_PAGE, pageId);
            List<ListVersionsResponse> versions = stream("ListVersions", "ListVersions [page]", LIST_CAP,
                    s -> s.listVersions(ListVersionsRequest.newBuilder().setContent(pageRef).build()),
                    list -> "numbers " + join(list, r -> String.valueOf(r.getVersion().getNumber())));
            long number = page != null && page.getVersion().getNumber() > 0 ? page.getVersion().getNumber()
                    : versions != null && !versions.isEmpty() ? versions.get(0).getVersion().getNumber() : 1;
            unary("GetVersion", "GetVersion [page]",
                    s -> s.getVersion(GetVersionRequest.newBuilder().setContent(pageRef).setNumber(number).build()),
                    r -> "v" + r.getVersion().getNumber());
            stream("ListLikes", "ListLikes [page]", LIST_CAP,
                    s -> s.listLikes(ListLikesRequest.newBuilder().setContent(pageRef).build()),
                    list -> "");
            unary("GetLikeCount", "GetLikeCount [page]",
                    s -> s.getLikeCount(GetLikeCountRequest.newBuilder().setContent(pageRef).build()),
                    r -> "count " + r.getCount());
            List<ListContentPropertiesResponse> props = stream("ListContentProperties",
                    "ListContentProperties [page]", LIST_CAP,
                    s -> s.listContentProperties(ListContentPropertiesRequest.newBuilder()
                            .setContent(pageRef).build()),
                    list -> join(list, r -> r.getProperty().getId()));
            if (props == null || props.isEmpty()) {
                skip("GetContentProperty", "the page has no content property");
            } else {
                String propertyId = props.get(0).getProperty().getId();
                unary("GetContentProperty", "GetContentProperty [page]",
                        s -> s.getContentProperty(GetContentPropertyRequest.newBuilder().setContent(pageRef)
                                .setPropertyId(propertyId).build()),
                        r -> "id " + r.getProperty().getId());
            }
            unary("GetRestrictionState", "GetRestrictionState [page]",
                    s -> s.getRestrictionState(GetRestrictionStateRequest.newBuilder().setContent(pageRef).build()),
                    r -> r.getRestrictionState().getState().name());
            stream("ListContentPermissions", "ListContentPermissions [page]", LIST_CAP,
                    s -> s.listContentPermissions(ListContentPermissionsRequest.newBuilder()
                            .setContent(pageRef).build()),
                    list -> "");
            unary("GetContentAccess", "GetContentAccess [page]",
                    s -> s.getContentAccess(GetContentAccessRequest.newBuilder().setContent(pageRef).build()),
                    r -> r.getOwnersCount() + " owners, " + r.getSpacePermissionsCount() + " space permissions, "
                            + r.getCompleteness().name());
            unary("GetClassificationLevel", "GetClassificationLevel [page]",
                    s -> s.getClassificationLevel(GetClassificationLevelRequest.newBuilder()
                            .setContent(pageRef).build()),
                    r -> "\"" + r.getLevel().getName() + "\"");
            unary("ListOperations", "ListOperations [page]",
                    s -> s.listOperations(ListOperationsRequest.newBuilder().setContent(pageRef).build()),
                    r -> r.getOperationsCount() + " operations");
        }
        unary("ListOperations", "ListOperations [space]",
                s -> s.listOperations(ListOperationsRequest.newBuilder().setSpaceId(spaceId).build()),
                r -> r.getOperationsCount() + " operations");
        unary("GetClassificationLevel", "GetClassificationLevel [space default]",
                s -> s.getClassificationLevel(GetClassificationLevelRequest.newBuilder()
                        .setSpaceId(spaceId).build()),
                r -> "\"" + r.getLevel().getName() + "\"");
        unary("ListClassificationLevels", "ListClassificationLevels",
                s -> s.listClassificationLevels(ListClassificationLevelsRequest.getDefaultInstance()),
                r -> r.getLevelsCount() + " levels");

        // --------------------------------------------------------- tasks --
        List<ListTasksResponse> tasks = stream("ListTasks", "ListTasks [space]", LIST_CAP,
                s -> s.listTasks(ListTasksRequest.newBuilder().addSpaceIds(spaceId).build()),
                list -> join(list, r -> r.getTask().getId()));
        if (tasks != null && tasks.isEmpty()) {
            tasks = stream("ListTasks", "ListTasks [workspace]", 1,
                    s -> s.listTasks(ListTasksRequest.getDefaultInstance()),
                    list -> join(list, r -> r.getTask().getId()));
        }
        if (tasks == null || tasks.isEmpty()) {
            skip("GetTask", "no task found");
        } else {
            String taskId = tasks.get(0).getTask().getId();
            discovered.put("task", taskId);
            unary("GetTask", "GetTask",
                    s -> s.getTask(GetTaskRequest.newBuilder().setId(taskId).build()),
                    r -> r.getTask().getStatus().name());
        }

        // --------------------------------------------------------- users --
        String accountId = page != null && !page.getAuthorId().isBlank() ? page.getAuthorId()
                : space.getAuthorId();
        if (accountId.isBlank()) {
            skip("BatchGetUsers", "no account id discovered");
        } else {
            discovered.put("user (page author)", accountId);
            unary("BatchGetUsers", "BatchGetUsers [page author]",
                    s -> s.batchGetUsers(BatchGetUsersRequest.newBuilder().addAccountIds(accountId).build()),
                    r -> r.getUsersCount() + " user(s)"
                            + (r.getUsersCount() > 0 ? ", " + r.getUsers(0).getAccountType().name() : ""));
        }
        if (accountId.isBlank() || pageId == null) {
            skip("CheckContentPermission", "no page and account id discovered");
        } else {
            unary("CheckContentPermission", "CheckContentPermission [page, its author, read]",
                    s -> s.checkContentPermission(CheckContentPermissionRequest.newBuilder().setContentId(pageId)
                            .setSubject(ContentPermissionPrincipal.newBuilder()
                                    .setPrincipalType(
                                            ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_USER)
                                    .setPrincipalId(accountId))
                            .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_READ).build()),
                    r -> (r.getHasPermission() ? "allowed" : "refused") + ", " + r.getReasonsCount()
                            + " reason(s)");
        }
        unary("CheckAccessByEmail", "CheckAccessByEmail [the configured account]",
                s -> s.checkAccessByEmail(CheckAccessByEmailRequest.newBuilder().addEmails(email).build()),
                r -> r.getEmailsWithoutAccessCount() + " without access, " + r.getInvalidEmailsCount()
                        + " invalid");

        // -------------------------------------------- data policy and app --
        stream("ListDataPolicySpaces", "ListDataPolicySpaces", 1,
                s -> s.listDataPolicySpaces(ListDataPolicySpacesRequest.newBuilder().addIds(spaceId).build()),
                list -> "");
        unary("GetDataPolicyMetadata", "GetDataPolicyMetadata",
                s -> s.getDataPolicyMetadata(GetDataPolicyMetadataRequest.getDefaultInstance()),
                r -> "");
        List<ListAppPropertiesResponse> appProps = stream("ListAppProperties", "ListAppProperties",
                LIST_CAP, s -> s.listAppProperties(ListAppPropertiesRequest.getDefaultInstance()),
                list -> "");
        String appKey = appProps == null || appProps.isEmpty()
                || appProps.get(0).getProperty().getCustomKey().isBlank() ? "pipestream-coverage-probe"
                : appProps.get(0).getProperty().getCustomKey();
        unary("GetAppProperty", "GetAppProperty [" + appKey + "]",
                s -> s.getAppProperty(GetAppPropertyRequest.newBuilder().setKey(appKey).build()),
                r -> "");

        // ------------------------------------------- space sub-resources --
        List<ListSpacePropertiesResponse> spaceProps = stream("ListSpaceProperties", "ListSpaceProperties",
                LIST_CAP, s -> s.listSpaceProperties(ListSpacePropertiesRequest.newBuilder()
                        .setSpaceId(spaceId).build()),
                list -> join(list, r -> r.getProperty().getId()));
        if (spaceProps == null || spaceProps.isEmpty()) {
            skip("GetSpaceProperty", "the space has no space property");
        } else {
            String propertyId = spaceProps.get(0).getProperty().getId();
            unary("GetSpaceProperty", "GetSpaceProperty",
                    s -> s.getSpaceProperty(GetSpacePropertyRequest.newBuilder().setSpaceId(spaceId)
                            .setPropertyId(propertyId).build()),
                    r -> "id " + r.getProperty().getId());
        }
        List<ListSpacePermissionAssignmentsResponse> assignments = stream("ListSpacePermissionAssignments",
                "ListSpacePermissionAssignments", LIST_CAP,
                s -> s.listSpacePermissionAssignments(ListSpacePermissionAssignmentsRequest.newBuilder()
                        .setSpaceId(spaceId).build()),
                list -> "");
        groupsAndMembers(assignments);
        stream("SearchContent", "SearchContent [pages of the space, two per call]", LIST_CAP,
                s -> s.searchContent(SearchContentRequest.newBuilder()
                        .setCql("space = \"" + spaceKey + "\" and type = page")
                        .setPageSize(2).setMaxResults(LIST_CAP)
                        .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_SPACE)
                        .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_VERSION)
                        .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_CONTAINER)
                        .build()),
                list -> join(list, r -> r.hasResult() ? r.getResult().getContent().getId()
                        : "page of " + r.getPage().getTotalSize()));
        stream("SearchUsers", "SearchUsers [type = user]", LIST_CAP,
                s -> s.searchUsers(SearchUsersRequest.newBuilder().setCql("type = user")
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> list.size() + " messages");
        unary("GetContentState", "GetContentState",
                s -> s.getContentState(GetContentStateRequest.newBuilder().setContentId(pageId).build()),
                r -> r.getAssignment().hasState() ? "state " + r.getAssignment().getState().getId()
                        : "no state");
        unary("GetAvailableContentStates", "GetAvailableContentStates",
                s -> s.getAvailableContentStates(GetAvailableContentStatesRequest.newBuilder()
                        .setContentId(pageId).build()),
                r -> r.getSpaceContentStatesCount() + " space state(s), "
                        + r.getCustomContentStatesCount() + " custom state(s)");
        stream("ListCustomContentStates", "ListCustomContentStates", LIST_CAP,
                s -> s.listCustomContentStates(ListCustomContentStatesRequest.getDefaultInstance()),
                list -> "");
        List<ListSpaceContentStatesResponse> spaceStates = stream("ListSpaceContentStates",
                "ListSpaceContentStates", LIST_CAP,
                s -> s.listSpaceContentStates(ListSpaceContentStatesRequest.newBuilder()
                        .setSpaceKey(spaceKey).build()),
                list -> join(list, r -> String.valueOf(r.getState().getId())));
        unary("GetContentStateSettings", "GetContentStateSettings",
                s -> s.getContentStateSettings(GetContentStateSettingsRequest.newBuilder()
                        .setSpaceKey(spaceKey).build()),
                r -> "states allowed: " + r.getSettings().getContentStatesAllowed());
        if (spaceStates == null || spaceStates.isEmpty()) {
            skip("ListContentWithState", "the space suggests no content state");
        } else {
            long stateId = spaceStates.get(0).getState().getId();
            stream("ListContentWithState", "ListContentWithState [first space state]", LIST_CAP,
                    s -> s.listContentWithState(ListContentWithStateRequest.newBuilder()
                            .setSpaceKey(spaceKey).setStateId(stateId).setPageSize(2)
                            .setMaxResults(LIST_CAP).build()),
                    list -> join(list, r -> r.getContent().getId()));
        }
        unary("GetSpaceSettings", "GetSpaceSettings",
                s -> s.getSpaceSettings(GetSpaceSettingsRequest.newBuilder().setSpaceKey(spaceKey).build()),
                r -> "route override: " + r.getSettings().getRouteOverrideEnabled());
        stream("SearchGroups", "SearchGroups [query \"a\", with the total]", LIST_CAP,
                s -> s.searchGroups(SearchGroupsRequest.newBuilder().setQuery("a").setPageSize(2)
                        .setMaxResults(LIST_CAP).setReturnTotalSize(true).build()),
                list -> list.size() + " messages");
        stream("ListLongRunningTasks", "ListLongRunningTasks", LIST_CAP,
                s -> s.listLongRunningTasks(ListLongRunningTasksRequest.newBuilder().setPageSize(2)
                        .setMaxResults(LIST_CAP).build()),
                list -> "");
        unary("GetAnonymousUser", "GetAnonymousUser",
                s -> s.getAnonymousUser(GetAnonymousUserRequest.newBuilder()
                        .setIncludeOperations(true).build()),
                r -> r.getUser().getType() + ", " + r.getUser().getOperationsCount() + " operation(s)");
        watchesTemplatesRelations(spaceKey, pageId, accountId);
        siteSettingsAndConversions(spaceKey, pageId);
        List<ListSpaceRolesResponse> roles = stream("ListSpaceRoles", "ListSpaceRoles", LIST_CAP,
                s -> s.listSpaceRoles(ListSpaceRolesRequest.getDefaultInstance()),
                list -> join(list, r -> r.getRole().getName()));
        if (roles == null || roles.isEmpty()) {
            skip("GetSpaceRole", "no space role listed");
        } else {
            String roleId = roles.get(0).getRole().getId();
            unary("GetSpaceRole", "GetSpaceRole",
                    s -> s.getSpaceRole(GetSpaceRoleRequest.newBuilder().setId(roleId).build()),
                    r -> "\"" + r.getRole().getName() + "\"");
        }
        stream("ListSpaceRoleAssignments", "ListSpaceRoleAssignments", LIST_CAP,
                s -> s.listSpaceRoleAssignments(ListSpaceRoleAssignmentsRequest.newBuilder()
                        .setSpaceId(spaceId).build()),
                list -> "");
        stream("ListSpacePermissions", "ListSpacePermissions", LIST_CAP,
                s -> s.listSpacePermissions(ListSpacePermissionsRequest.getDefaultInstance()),
                list -> join(list, r -> r.getPermission().getId()));
        stream("ListSpacePermissionTransitionCombinations", "ListSpacePermissionTransitionCombinations",
                LIST_CAP, s -> s.listSpacePermissionTransitionCombinations(
                        ListSpacePermissionTransitionCombinationsRequest.getDefaultInstance()),
                list -> "");
        unary("GetSpacePermissionTransitionTask",
                "GetSpacePermissionTransitionTask [synthetic id; no task is discoverable read-only]",
                s -> s.getSpacePermissionTransitionTask(GetSpacePermissionTransitionTaskRequest.newBuilder()
                        .setTaskId("0").build()),
                r -> "");
        unary("GetSpaceRoleMode", "GetSpaceRoleMode",
                s -> s.getSpaceRoleMode(GetSpaceRoleModeRequest.getDefaultInstance()),
                r -> r.getMode().name());
        unary("GetLongRunningTask",
                "GetLongRunningTask [synthetic id; no task is discoverable read-only]",
                s -> s.getLongRunningTask(GetLongRunningTaskRequest.newBuilder().setTaskId("0").build()),
                r -> "");
        unary("GetAdminKey", "GetAdminKey",
                s -> s.getAdminKey(GetAdminKeyRequest.getDefaultInstance()),
                r -> "an admin key is active");

        // ------------------------------------------------------- content --
        List<String> ids = new ArrayList<>();
        for (String id : new String[] {pageId, blogId, attachment == null ? null : attachment.getId(),
                footerId, inlineId}) {
            if (id != null) {
                ids.add(id);
            }
        }
        if (ids.isEmpty()) {
            skip("ResolveContentTypes", "no content id discovered");
        } else {
            unary("ResolveContentTypes", "ResolveContentTypes [" + ids.size() + " ids]",
                    s -> s.resolveContentTypes(ResolveContentTypesRequest.newBuilder().addAllIds(ids).build()),
                    r -> join(r.getResultsList(), x -> x.getId() + "=" + x.getType().name()));
        }

        // -------------------------------------------------------- probe --
        unary("ProbeConnection", "ProbeConnection [configured credentials]",
                s -> s.probeConnection(ProbeConnectionRequest.newBuilder().setLimit(3).build()),
                r -> "ok=" + r.getOk() + ", " + r.getSpaceKeysCount() + " key(s)"
                        + (r.getOk() ? "" : ", " + r.getErrorMessage()));

        // --------------------------------------------------------- sync --
        sync(syncSpace);

        // ------------------------------------------------------ extract --
        extract(syncSpace);
    }

    /** Pages + blog posts of a space, each counted up to 25 (one REST page). */
    private int countContent(String spaceId) {
        return quietCount(s -> s.listPages(ListPagesRequest.newBuilder().setSpaceId(spaceId).build()))
                + quietCount(s -> s.listBlogPosts(ListBlogPostsRequest.newBuilder().setSpaceId(spaceId).build()));
    }

    private int quietCount(Function<ConfluenceServiceGrpc.ConfluenceServiceBlockingStub,
            Iterator<? extends Message>> call) {
        Context.CancellableContext ctx = Context.current().withCancellation();
        int[] n = {0};
        try {
            ctx.run(() -> {
                Iterator<? extends Message> it = call.apply(stub());
                while (n[0] < 25 && it.hasNext()) {
                    it.next();
                    n[0]++;
                }
            });
        } catch (StatusRuntimeException e) {
            // Candidate ranking only; the real calls below report errors.
        } finally {
            ctx.cancel(null);
        }
        return n[0];
    }

    private Attachment attachments(String pageId) {
        List<ListAttachmentsResponse> list = null;
        if (pageId != null) {
            list = stream("ListAttachments", "ListAttachments [page]", LIST_CAP,
                    s -> s.listAttachments(ListAttachmentsRequest.newBuilder().setPageId(pageId).build()),
                    l -> join(l, r -> r.getAttachment().getId()));
        }
        if (list == null || list.isEmpty()) {
            list = stream("ListAttachments", "ListAttachments [workspace]", LIST_CAP,
                    s -> s.listAttachments(ListAttachmentsRequest.getDefaultInstance()),
                    l -> join(l, r -> r.getAttachment().getId()));
        }
        Attachment chosen = null;
        if (list != null) {
            for (ListAttachmentsResponse row : list) {
                Attachment a = row.getAttachment();
                if (a.getFileSize() > DOWNLOAD_CAP) {
                    continue;
                }
                boolean image = a.getMediaType().startsWith("image/");
                if (chosen == null || image && !chosen.getMediaType().startsWith("image/")) {
                    chosen = a;
                }
            }
        }
        if (chosen == null) {
            for (String rpc : List.of("GetAttachment", "DownloadAttachment", "DownloadAttachmentThumbnail")) {
                skip(rpc, list == null || list.isEmpty() ? "no attachment found"
                        : "no attachment at most " + DOWNLOAD_CAP + " bytes among the first " + list.size());
            }
            return null;
        }
        Attachment attachment = chosen;
        discovered.put("attachment", attachment.getId() + " \"" + attachment.getTitle() + "\" "
                + attachment.getMediaType() + ", " + attachment.getFileSize() + " bytes");
        Attachment meta = unary("GetAttachment", "GetAttachment",
                s -> s.getAttachment(GetAttachmentRequest.newBuilder().setId(attachment.getId()).build()),
                r -> r.getAttachment().getFileSize() + " bytes").getAttachment();
        if (meta == null) {
            meta = attachment;
        }
        long expected = meta.getFileSize();
        download("DownloadAttachment", "DownloadAttachment",
                s -> s.downloadAttachment(DownloadAttachmentRequest.newBuilder().setId(attachment.getId())
                        .setMaxBytes(DOWNLOAD_CAP).build()),
                DownloadAttachmentResponse::hasAttachment,
                r -> r.getAttachment().getFileSize(),
                DownloadAttachmentResponse::getData, expected);
        download("DownloadAttachmentThumbnail", "DownloadAttachmentThumbnail",
                s -> s.downloadAttachmentThumbnail(DownloadAttachmentThumbnailRequest.newBuilder()
                        .setId(attachment.getId()).setMaxBytes(DOWNLOAD_CAP).build()),
                DownloadAttachmentThumbnailResponse::hasThumbnail,
                r -> r.getThumbnail().getSizeBytes(),
                DownloadAttachmentThumbnailResponse::getData, -1);
        return attachment;
    }

    /**
     * Reads a download stream to the end and checks the byte count against
     * the size the head message declares (and, for attachments, against the
     * attachment metadata).
     */
    private <T extends Message> void download(String rpc, String label,
            Function<ConfluenceServiceGrpc.ConfluenceServiceBlockingStub, Iterator<T>> call,
            java.util.function.Predicate<T> isHead, java.util.function.ToLongFunction<T> declared,
            Function<T, com.google.protobuf.ByteString> data, long metadataSize) {
        Context.CancellableContext ctx = Context.current().withCancellation();
        Context previous = ctx.attach();
        try {
            Iterator<T> it = call.apply(stub());
            long bytes = 0;
            long head = -1;
            int messages = 0;
            boolean dataBeforeHead = false;
            while (it.hasNext()) {
                T message = it.next();
                messages++;
                if (isHead.test(message)) {
                    if (!violations(rpc, label, message)) {
                        return;
                    }
                    head = declared.applyAsLong(message);
                } else {
                    if (head < 0) {
                        dataBeforeHead = true;
                    }
                    bytes += data.apply(message).size();
                }
            }
            List<String> problems = new ArrayList<>();
            if (head < 0 || dataBeforeHead) {
                problems.add("the descriptor message did not come first");
            }
            if (head > 0 && head != bytes) {
                problems.add("declared " + head + " bytes, streamed " + bytes);
            }
            if (metadataSize > 0 && metadataSize != bytes) {
                problems.add("metadata file_size " + metadataSize + ", streamed " + bytes);
            }
            String detail = bytes + " bytes in " + messages + " messages" + (head == 0 ? " (size not declared)" : "");
            if (problems.isEmpty()) {
                rows.add(new Row(rpc, label, "OK", detail, false));
            } else {
                rows.add(new Row(rpc, label, "BYTE_MISMATCH", detail + "; " + String.join("; ", problems), true));
            }
        } catch (Throwable t) {
            error(rpc, label, t);
        } finally {
            ctx.detach(previous);
            ctx.cancel(null);
        }
    }

    private String comment(String pageId, CommentKind kind, String name) {
        List<ListCommentsResponse> list = null;
        if (pageId != null) {
            list = stream("ListComments", "ListComments [" + name + ", page]", LIST_CAP,
                    s -> s.listComments(ListCommentsRequest.newBuilder()
                            .setContainer(ref(ContentType.CONTENT_TYPE_PAGE, pageId)).setKind(kind).build()),
                    l -> join(l, r -> r.getComment().getId()));
        }
        if (list != null && list.isEmpty()) {
            list = stream("ListComments", "ListComments [" + name + ", workspace]", 1,
                    s -> s.listComments(ListCommentsRequest.newBuilder().setKind(kind).build()),
                    l -> join(l, r -> r.getComment().getId()));
        }
        if (list == null || list.isEmpty()) {
            skip("GetComment", "GetComment [" + name + "]", "no " + name + " comment found");
            return null;
        }
        String id = list.get(0).getComment().getId();
        discovered.put(name + " comment", id);
        unary("GetComment", "GetComment [" + name + "]",
                s -> s.getComment(GetCommentRequest.newBuilder().setId(id).setKind(kind).build()),
                r -> "on " + firstNonBlank(r.getComment().getPageId(), r.getComment().getBlogPostId(),
                        r.getComment().getAttachmentId(), r.getComment().getCustomContentId()));
        return id;
    }

    /**
     * Walks the descendants of the page (and, if a kind is still missing, of
     * a few root pages) and keeps the first entry of each tree type, keyed by
     * type ("page", "whiteboard", "database", "folder", "embed", or
     * "custom:{type}"), plus "deep-page": a page with a parent.
     */
    private Map<String, ContentTreeEntry> tree(String pageId, List<ListPagesResponse> pages) {
        Map<String, ContentTreeEntry> found = new LinkedHashMap<>();
        if (pageId == null) {
            skip("ListDescendants", "no page");
            return found;
        }
        List<String> roots = new ArrayList<>();
        roots.add(pageId);
        if (pages != null) {
            for (ListPagesResponse row : pages) {
                if (row.getPage().getParentId().isBlank() && !roots.contains(row.getPage().getId())) {
                    roots.add(row.getPage().getId());
                }
            }
        }
        for (int i = 0; i < roots.size() && i < 3; i++) {
            String root = roots.get(i);
            List<ListDescendantsResponse> list = stream("ListDescendants",
                    "ListDescendants [page " + root + "]", TREE_CAP,
                    s -> s.listDescendants(ListDescendantsRequest.newBuilder()
                            .setRoot(ref(ContentType.CONTENT_TYPE_PAGE, root)).setDepth(5).build()),
                    l -> {
                        Map<String, Integer> byType = new TreeMap<>();
                        l.forEach(r -> byType.merge(r.getEntry().getType(), 1, Integer::sum));
                        return byType.toString();
                    });
            if (list == null) {
                break;
            }
            for (ListDescendantsResponse row : list) {
                ContentTreeEntry entry = row.getEntry();
                String type = switch (entry.getType()) {
                    case "page", "whiteboard", "database", "folder", "embed" -> entry.getType();
                    default -> "custom:" + entry.getType();
                };
                found.putIfAbsent(type, entry);
                if (type.equals("page") && !entry.getParentId().isBlank()) {
                    found.putIfAbsent("deep-page", entry);
                }
            }
            if (found.keySet().containsAll(List.of("whiteboard", "database", "folder", "embed"))) {
                break;
            }
        }
        found.forEach((type, entry) -> {
            if (!type.equals("page") && !type.equals("deep-page")) {
                discovered.put(type, entry.getId() + " \"" + entry.getTitle() + "\"");
            }
        });
        return found;
    }

    private void customContent(String spaceId, String customType, Map<String, ContentTreeEntry> tree) {
        if (customType == null) {
            skip("ListCustomContent", "no custom content type found in the content tree");
            skip("GetCustomContent", "no custom content found");
            return;
        }
        List<ListCustomContentResponse> list = stream("ListCustomContent",
                "ListCustomContent [" + customType + ", space]", LIST_CAP,
                s -> s.listCustomContent(ListCustomContentRequest.newBuilder().setType(customType)
                        .setSpaceId(spaceId).build()),
                l -> join(l, r -> r.getCustomContent().getId()));
        String id = list != null && !list.isEmpty() ? list.get(0).getCustomContent().getId()
                : tree.get("custom:" + customType).getId();
        unary("GetCustomContent", "GetCustomContent [" + customType + "]",
                s -> s.getCustomContent(GetCustomContentRequest.newBuilder().setId(id).build()),
                r -> "\"" + r.getCustomContent().getTitle() + "\"");
    }

    private <T extends Message> void treeNode(String rpc, ContentTreeEntry entry,
            Function<String, Function<ConfluenceServiceGrpc.ConfluenceServiceBlockingStub, T>> call,
            Function<T, String> detail) {
        if (entry == null) {
            skip(rpc, "none found in the content tree");
            return;
        }
        unary(rpc, rpc, call.apply(entry.getId()), detail);
    }

    private void database(ContentTreeEntry database) {
        if (database == null) {
            for (String rpc : List.of("ListDatabaseFields", "ListDatabaseEntries", "GetDatabaseEntry",
                    "ListDatabaseViews")) {
                skip(rpc, "no database found in the content tree");
            }
            return;
        }
        String id = database.getId();
        stream("ListDatabaseFields", "ListDatabaseFields", LIST_CAP,
                s -> s.listDatabaseFields(ListDatabaseFieldsRequest.newBuilder().setDatabaseId(id).build()),
                l -> join(l, r -> r.getField().getName()));
        List<ListDatabaseEntriesResponse> entries = stream("ListDatabaseEntries", "ListDatabaseEntries",
                LIST_CAP, s -> s.listDatabaseEntries(ListDatabaseEntriesRequest.newBuilder()
                        .setDatabaseId(id).build()),
                l -> join(l, r -> r.getEntry().getId()));
        if (entries == null || entries.isEmpty()) {
            skip("GetDatabaseEntry", "the database has no entry");
        } else {
            String entryId = entries.get(0).getEntry().getId();
            unary("GetDatabaseEntry", "GetDatabaseEntry",
                    s -> s.getDatabaseEntry(GetDatabaseEntryRequest.newBuilder().setDatabaseId(id)
                            .setEntryId(entryId).build()),
                    r -> r.getEntry().getValuesCount() + " values");
        }
        stream("ListDatabaseViews", "ListDatabaseViews", LIST_CAP,
                s -> s.listDatabaseViews(ListDatabaseViewsRequest.newBuilder().setDatabaseId(id).build()),
                l -> join(l, r -> r.getView().getName()));
    }

    /**
     * One Sync pass over one space (no bodies): counts by kind, owners whose
     * security data is not COMPLETE, and duplicate entity ids (a failure).
     */
    private void sync(Space space) {
        Map<String, Long> counts = new TreeMap<>();
        Map<String, ConfluenceEntity> byId = new LinkedHashMap<>();
        List<String> duplicates = new ArrayList<>();
        List<String> incomplete = new ArrayList<>();
        Map<String, Long> snapshotCounts = new TreeMap<>();
        boolean[] resumed = {false};
        int[] messages = {0};
        Context.CancellableContext ctx = Context.current().withCancellation();
        try {
            ctx.run(() -> {
                Iterator<SyncResponse> it = syncStub.withDeadlineAfter(SYNC_DEADLINE_MINUTES, TimeUnit.MINUTES)
                        .sync(SyncRequest.newBuilder().addSpaceKeys(space.getKey()).build());
                while (messages[0] < SYNC_MESSAGE_CAP && it.hasNext()) {
                    SyncResponse response = it.next();
                    messages[0]++;
                    switch (response.getEventCase()) {
                        case CHANGE -> {
                            ConfluenceEntity entity = response.getChange().getEntity();
                            ConfluenceEntity.EntityCase kind = entity.getEntityCase();
                            counts.merge(kind.name().toLowerCase(java.util.Locale.ROOT), 1L, Long::sum);
                            List<ConfluenceValidator.Violation> v = validate(response);
                            if (!v.isEmpty()) {
                                rows.add(new Row("Sync", "Sync [validation " + entity.getEntityId() + "]",
                                        "MAPPING", clip(v.toString()), true));
                            }
                            if (SECURITY_OWNERS.contains(kind) && entity.getSecurityCompleteness()
                                    != AclCompleteness.ACL_COMPLETENESS_COMPLETE
                                    && incomplete.size() < 50) {
                                incomplete.add(kind.name().toLowerCase(java.util.Locale.ROOT) + " "
                                        + entity.getEntityId() + ": " + entity.getSecurityCompleteness().name());
                            }
                            ConfluenceEntity previous = byId.putIfAbsent(entity.getEntityId(), entity);
                            if (previous != null) {
                                boolean same = previous.toBuilder().clearIngestedAt().build()
                                        .equals(entity.toBuilder().clearIngestedAt().build());
                                duplicates.add(entity.getEntityId() + " ("
                                        + previous.getEntityCase().name().toLowerCase(java.util.Locale.ROOT)
                                        + " then " + kind.name().toLowerCase(java.util.Locale.ROOT)
                                        + (same ? ", identical payload" : ", different payload") + ")");
                            }
                        }
                        case SNAPSHOT -> response.getSnapshot().getEntityCountsMap()
                                .forEach((k, n) -> snapshotCounts.merge(k, n, Long::sum));
                        case RESUME_CURSOR -> resumed[0] = true;
                        default -> {
                        }
                    }
                }
            });
            boolean truncated = !resumed[0];
            String detail = "space " + space.getKey() + ": " + messages[0] + " messages, " + byId.size()
                    + " distinct entity ids" + (truncated ? ", TRUNCATED at the " + SYNC_MESSAGE_CAP
                    + "-message cap (no resume cursor)" : ", resume cursor received");
            if (duplicates.isEmpty()) {
                rows.add(new Row("Sync", "Sync [one space, no bodies]", "OK", detail, false));
            } else {
                rows.add(new Row("Sync", "Sync [one space, no bodies]", "DUPLICATE_IDS",
                        detail + "; " + duplicates.size() + " duplicate entity ids", true));
            }
        } catch (Throwable t) {
            error("Sync", "Sync [one space, no bodies]", t);
        } finally {
            ctx.cancel(null);
        }
        syncLines.add("Space: " + space.getKey() + " (" + space.getId() + "), " + messages[0] + " messages.");
        syncLines.add("");
        syncLines.add("Entity counts by kind (from the change stream): " + (counts.isEmpty() ? "none" : ""));
        counts.forEach((k, n) -> syncLines.add("- " + k + ": " + n));
        syncLines.add("");
        syncLines.add("Snapshot entity_counts: " + (snapshotCounts.isEmpty() ? "none" : ""));
        snapshotCounts.forEach((k, n) -> syncLines.add("- " + k + ": " + n));
        syncLines.add("");
        syncLines.add("Access-control owners whose security_completeness is not COMPLETE: "
                + (incomplete.isEmpty() ? "none" : ""));
        incomplete.forEach(line -> syncLines.add("- " + line));
        syncLines.add("");
        syncLines.add("Duplicate entity_ids (failure): " + (duplicates.isEmpty() ? "none" : duplicates.size()));
        duplicates.stream().limit(50).forEach(line -> syncLines.add("- " + line));
        if (duplicates.size() > 50) {
            syncLines.add("- ... " + (duplicates.size() - 50) + " more");
        }
    }

    /**
     * Three Extract passes over one space through the connector platform:
     * its catalog registers the connector and resolves the connection, and
     * its ledger records each pass. The first pass is full, with security:
     * every entity must be of the kind and payload type Describe declares,
     * carry its scope, and name only controls the pass sent. The second,
     * full again, must write no row and delete none. The third starts from
     * the first pass's cursors and must list no kind in full.
     */
    private void extract(Space space) {
        String full = "ConnectorService.Extract [full pass of one space with security, into the ledger]";
        String again = "ConnectorService.Extract [second full pass writes and deletes no row]";
        String since = "ConnectorService.Extract [pass from the first pass's cursors]";
        String running = full;
        try (ConfluenceConnectorGrpcService service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS);
                PlatformStack platform = PlatformStack.start(service)) {
            String connectionId = platform.connect(ConnectorSettings.newBuilder().setBaseUrl(baseUrl)
                    .setEmail(email).addSpaceKeys(space.getKey()).build(), token).getConnectionId();
            PassRecorder recorder = new PassRecorder(platform.ledgerWrite());
            ExtractRequest request = ExtractRequest.newBuilder()
                    .setConnection(platform.context(connectionId)).setIncludeSecurity(true).build();
            Map<String, EntityKind> kinds = new TreeMap<>();
            platform.connector().describe(DescribeRequest.getDefaultInstance()).getConnector().getKindsList()
                    .forEach(kind -> kinds.put(kind.getKind(), kind));

            PassRecorder.Pass first = recorder.record(connectionId, platform.connector()
                    .withDeadlineAfter(SYNC_DEADLINE_MINUTES, TimeUnit.MINUTES).extract(request));
            List<String> problems = new ArrayList<>();
            Set<EntityRef> sent = new HashSet<>();
            Map<String, Long> counts = new TreeMap<>();
            Map<String, Long> access = new TreeMap<>();
            for (Entity entity : first.entities()) {
                EntityKind kind = kinds.get(entity.getRef().getKind());
                counts.merge(entity.getRef().getKind(), 1L, Long::sum);
                if (!sent.add(entity.getRef())) {
                    problems.add("DUPLICATE_REFS");
                }
                if (kind == null || !entity.getPayload().getTypeUrl().endsWith("/" + kind.getPayloadType())) {
                    problems.add("UNDECLARED_PAYLOAD");
                } else if (kind.getScoped() != entity.hasScope()) {
                    problems.add("SCOPE");
                }
                if (!entity.hasObservedAt() || !entity.getRevisionId().isEmpty()) {
                    problems.add("ENVELOPE");
                }
                if (entity.hasAccess()) {
                    access.merge(entity.getRef().getKind() + " " + entity.getAccess().getCompleteness().name()
                            .replace("ACL_COMPLETENESS_", ""), 1L, Long::sum);
                }
            }
            for (Entity entity : first.entities()) {
                if (!sent.containsAll(entity.getAccess().getControlsList())) {
                    problems.add("UNRESOLVED_CONTROLS");
                }
            }
            List<ScopeCompleted> spaceMarkers = first.scopes().stream().filter(ScopeCompleted::hasScope).toList();
            if (first.completed() == null || !first.completed().getFull()
                    || first.completed().getCursorsCount() != 1) {
                problems.add("PASS_MARKER");
            }
            if (spaceMarkers.size() != 1 || !spaceMarkers.getFirst().getEnumeratedKindsList().contains("page")
                    || first.scopes().size() != 2 || first.scopes().getLast().hasScope()) {
                problems.add("SCOPE_MARKERS");
            }
            if (first.written() != first.entities().size() || !first.deleted().isEmpty()) {
                problems.add("LEDGER");
            }
            row("Extract", full, problems, first.entities().size() + " entities, all written");
            extractLines.add("Space: " + space.getKey() + ". First pass, entities by kind:");
            counts.forEach((kind, n) -> extractLines.add("- " + kind + ": " + n));
            extractLines.add("");
            extractLines.add("Kinds listed in full: " + spaceMarkers.stream()
                    .flatMap(marker -> marker.getEnumeratedKindsList().stream()).sorted().toList());
            extractLines.add("");
            extractLines.add("Entity.access by kind and completeness:");
            access.forEach((key, n) -> extractLines.add("- " + key + ": " + n));

            running = again;
            PassRecorder.Pass second = recorder.record(connectionId, platform.connector()
                    .withDeadlineAfter(SYNC_DEADLINE_MINUTES, TimeUnit.MINUTES).extract(request));
            row("Extract", again, ledgerProblems(second), second.replayed() + " replays, "
                    + second.written() + " written, " + second.deleted().size() + " deleted");

            running = since;
            PassRecorder.Pass third = recorder.record(connectionId, platform.connector()
                    .withDeadlineAfter(SYNC_DEADLINE_MINUTES, TimeUnit.MINUTES)
                    .extract(request.toBuilder().addAllSince(first.completed().getCursorsList()).build()));
            List<String> thirdProblems = ledgerProblems(third);
            if (third.completed() == null || third.completed().getFull()
                    || third.completed().getCursorsCount() != 1) {
                thirdProblems.add("PASS_MARKER");
            }
            if (third.scopes().stream().filter(ScopeCompleted::hasScope)
                    .anyMatch(marker -> marker.getEnumeratedKindsCount() > 0)) {
                thirdProblems.add("SCOPE_MARKERS");
            }
            row("Extract", since, thirdProblems, third.entities().size() + " entities, " + third.replayed()
                    + " replays, " + third.written() + " written");
            extractLines.add("");
            extractLines.add("Second full pass: " + second.replayed() + " replays, " + second.written()
                    + " written, " + second.deleted().size() + " deleted.");
            extractLines.add("Pass from the cursors: " + third.entities().size() + " entities, "
                    + third.replayed() + " replays, " + third.written() + " written.");
            // What the ledger holds of each entity is what the last pass to send it sent.
            Map<EntityRef, Entity> latest = new LinkedHashMap<>();
            for (PassRecorder.Pass pass : List.of(first, second, third)) {
                pass.entities().forEach(entity -> latest.put(entity.getRef(), entity));
            }
            fetch(platform, recorder, connectionId, latest.values());
        } catch (Throwable t) {
            error("Extract", running, t);
        }
    }

    /**
     * Fetch of one entity of each kind the passes sent and Fetch reads by
     * id, with security: the envelope must be the one a pass last sent (the
     * same fingerprint and access), so the ledger takes it as a replay. Then the
     * bytes of the smallest attachment: as many as its envelope declares,
     * with the digest of the chunks, and refused under a lower ceiling.
     */
    private void fetch(PlatformStack platform, PassRecorder recorder, String connectionId,
            java.util.Collection<Entity> passed) {
        Map<String, Entity> picked = new LinkedHashMap<>();
        for (String kind : List.of("space", "page", "blog_post", "footer comment", "inline comment",
                "attachment", "whiteboard", "database", "folder", "smart_link")) {
            picked.put(kind, null);
        }
        for (Entity entity : passed) {
            String kind = entity.getRef().getKind();
            if (kind.equals("comment")) {
                kind = commentLabel(entity);
            }
            if (!picked.containsKey(kind)) {
                continue;
            }
            Entity held = picked.get(kind);
            // The smallest attachment that has bytes: the content step downloads it.
            boolean smaller = kind.equals("attachment") && held != null && entity.getContent().getSizeBytes() > 0
                    && (held.getContent().getSizeBytes() == 0
                            || entity.getContent().getSizeBytes() < held.getContent().getSizeBytes());
            if (held == null || smaller) {
                picked.put(kind, entity);
            }
        }
        var connector = platform.connector().withDeadlineAfter(SYNC_DEADLINE_MINUTES, TimeUnit.MINUTES);
        fetchLines.add("One entity of each kind, by id, against what the passes sent:");
        picked.forEach((kind, sent) -> {
            String label = "ConnectorService.Fetch [" + kind + " by id is the envelope the pass sent]";
            if (sent == null) {
                skip("Fetch", label, "the pass sent no " + kind);
                fetchLines.add("- " + kind + ": none in the space");
                return;
            }
            try {
                Entity fetched = null;
                Iterator<FetchResponse> frames = connector.fetch(FetchRequest.newBuilder()
                        .setConnection(platform.context(connectionId)).setRef(sent.getRef())
                        .setIncludeSecurity(true).build());
                List<FetchFrame.FrameCase> order = new ArrayList<>();
                while (frames.hasNext()) {
                    FetchFrame frame = frames.next().getFrame();
                    order.add(frame.getFrameCase());
                    if (frame.hasEntity()) {
                        fetched = frame.getEntity();
                    }
                }
                List<String> problems = new ArrayList<>();
                if (fetched == null || !order.equals(List.of(FetchFrame.FrameCase.ENTITY,
                        FetchFrame.FrameCase.COMPLETED))) {
                    problems.add("FRAMES");
                } else {
                    if (!PassRecorder.fingerprint(fetched).equals(PassRecorder.fingerprint(sent))) {
                        problems.add("FINGERPRINT" + differing(sent, fetched));
                    }
                    if (!fetched.getAccess().equals(sent.getAccess())) {
                        problems.add("ACCESS");
                    }
                    if (recorder.recordOne(fetched).getWritten()) {
                        problems.add("REWRITE");
                    }
                }
                row("Fetch", label, problems, "a replay in the ledger");
                fetchLines.add("- " + kind + ": " + (problems.isEmpty() ? "the same envelope, a replay" : problems));
            } catch (Throwable t) {
                failed("Fetch", label, t);
            }
        });

        String bytes = "ConnectorService.Fetch [attachment bytes with their size and digest]";
        String ceiling = "ConnectorService.Fetch [attachment above max_bytes is refused as CONTENT_TOO_LARGE]";
        Entity attachment = picked.get("attachment");
        if (attachment == null || attachment.getContent().getSizeBytes() == 0) {
            skip("Fetch", bytes, "the pass sent no attachment with bytes");
            skip("Fetch", ceiling, "the pass sent no attachment with bytes");
            return;
        }
        FetchRequest content = FetchRequest.newBuilder().setConnection(platform.context(connectionId))
                .setRef(attachment.getRef()).setIncludeContent(true).build();
        try {
            java.security.MessageDigest digest = java.security.MessageDigest.getInstance("SHA-256");
            long read = 0;
            FetchCompleted completed = null;
            Iterator<FetchResponse> frames = connector.fetch(content);
            while (frames.hasNext()) {
                FetchFrame frame = frames.next().getFrame();
                if (frame.hasContentChunk()) {
                    read += frame.getContentChunk().size();
                    digest.update(frame.getContentChunk().asReadOnlyByteBuffer());
                } else if (frame.hasCompleted()) {
                    completed = frame.getCompleted();
                }
            }
            List<String> problems = new ArrayList<>();
            if (completed == null || completed.getContentBytes() != read) {
                problems.add("COUNT");
            } else if (!completed.getSha256().equals(java.util.HexFormat.of().formatHex(digest.digest()))) {
                problems.add("DIGEST");
            }
            if (read != attachment.getContent().getSizeBytes()) {
                problems.add("SIZE");
            }
            row("Fetch", bytes, problems, read + " bytes");
            fetchLines.add("");
            fetchLines.add("Attachment bytes: " + read + " streamed, " + attachment.getContent().getSizeBytes()
                    + " declared.");
        } catch (Throwable t) {
            failed("Fetch", bytes, t);
        }
        try {
            connector.fetch(content.toBuilder().setMaxBytes(attachment.getContent().getSizeBytes() - 1).build())
                    .forEachRemaining(frame -> {
                    });
            row("Fetch", ceiling, List.of("NOT_REFUSED"), "");
        } catch (StatusRuntimeException e) {
            List<String> problems = new ArrayList<>();
            if (e.getStatus().getCode() != Status.Code.FAILED_PRECONDITION) {
                problems.add(e.getStatus().getCode().name());
            }
            try {
                if (!ConnectorErrorsTest.reasons(e).equals(List.of("CONTENT_TOO_LARGE"))) {
                    problems.add("REASON");
                }
            } catch (Exception unreadable) {
                problems.add("REASON");
            }
            row("Fetch", ceiling, problems, "FAILED_PRECONDITION");
        }
    }

    /** Whether a comment entity is a footer or an inline comment, as a label. */
    private static String commentLabel(Entity entity) {
        try {
            return entity.getPayload().unpack(Comment.class).getKind() == CommentKind.COMMENT_KIND_INLINE
                    ? "inline comment" : "footer comment";
        } catch (com.google.protobuf.InvalidProtocolBufferException e) {
            return "comment";
        }
    }

    /**
     * The envelope fields and top-level payload fields in which two
     * envelopes of one entity differ, as a suffix of an outcome code. Field
     * names only: no value of the site is printed.
     */
    private static String differing(Entity sent, Entity fetched) {
        List<String> names = new ArrayList<>();
        Entity.Builder a = sent.toBuilder().clearObservedAt().clearAccess().clearPayload();
        Entity.Builder b = fetched.toBuilder().clearObservedAt().clearAccess().clearPayload();
        for (com.google.protobuf.Descriptors.FieldDescriptor field : Entity.getDescriptor().getFields()) {
            if (!a.getField(field).equals(b.getField(field))) {
                names.add(field.getName());
            }
        }
        if (!sent.getPayload().equals(fetched.getPayload())) {
            try {
                Class<? extends Message> type = sent.getPayload().is(Comment.class) ? Comment.class
                        : sent.getPayload().is(Attachment.class) ? Attachment.class
                        : sent.getPayload().is(Page.class) ? Page.class
                        : sent.getPayload().is(BlogPost.class) ? BlogPost.class
                        : sent.getPayload().is(Space.class) ? Space.class
                        : sent.getPayload().is(Whiteboard.class) ? Whiteboard.class
                        : sent.getPayload().is(Database.class) ? Database.class
                        : sent.getPayload().is(Folder.class) ? Folder.class
                        : sent.getPayload().is(SmartLink.class) ? SmartLink.class : null;
                if (type == null || !fetched.getPayload().is(type)) {
                    names.add("payload");
                } else {
                    Message one = sent.getPayload().unpack(type);
                    Message other = fetched.getPayload().unpack(type);
                    for (com.google.protobuf.Descriptors.FieldDescriptor field
                            : one.getDescriptorForType().getFields()) {
                        if (!one.getField(field).equals(other.getField(field))) {
                            names.add("payload." + field.getName());
                        }
                    }
                }
            } catch (com.google.protobuf.InvalidProtocolBufferException e) {
                names.add("payload");
            }
        }
        return names.isEmpty() ? "" : " " + names;
    }

    /** A step that must not fail failed: its status code, or the exception's class, as a failure row. */
    private void failed(String rpc, String label, Throwable t) {
        String outcome = t instanceof StatusRuntimeException e ? e.getStatus().getCode().name() : "EXCEPTION";
        rows.add(new Row(rpc, label, outcome, clip(t.getClass().getName() + ": " + t.getMessage()), true));
    }

    /** The kinds a pass that should have changed nothing wrote or deleted rows of. */
    private static List<String> ledgerProblems(PassRecorder.Pass pass) {
        List<String> problems = new ArrayList<>();
        if (!pass.wrote().isEmpty()) {
            problems.add("REWRITES " + pass.wrote().stream().map(EntityRef::getKind).distinct().sorted().toList());
        }
        if (!pass.deleted().isEmpty()) {
            problems.add("DELETES " + pass.deleted().stream().map(EntityRef::getKind).distinct().sorted().toList());
        }
        return problems;
    }

    /** One report row: OK, or the distinct problems as a failure. */
    private void row(String rpc, String label, List<String> problems, String detail) {
        if (problems.isEmpty()) {
            rows.add(new Row(rpc, label, "OK", detail, false));
        } else {
            rows.add(new Row(rpc, label, String.join(" ", new java.util.TreeSet<>(problems)), detail, true));
        }
    }

    // ======================================================================
    // CALL HELPERS AND OUTCOME CLASSIFICATION
    // ======================================================================

    private ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub() {
        return stub.withDeadlineAfter(CALL_DEADLINE_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * ListGroups, then GetGroup, ListGroupMembers and ListUserGroups from the
     * first group a space permission names.
     */
    private void groupsAndMembers(List<ListSpacePermissionAssignmentsResponse> assignments) {
        stream("ListGroups", "ListGroups", LIST_CAP,
                s -> s.listGroups(ListGroupsRequest.getDefaultInstance()), list -> list.size() + " groups");
        String groupId = assignments == null ? null : assignments.stream()
                .map(ListSpacePermissionAssignmentsResponse::getAssignment)
                .filter(a -> a.getPrincipal().getType()
                        == SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_GROUP)
                .map(a -> a.getPrincipal().getId()).findFirst().orElse(null);
        if (groupId == null) {
            skip("GetGroup", "no space permission names a group");
            skip("ListGroupMembers", "no space permission names a group");
            skip("ListUserGroups", "no space permission names a group");
            return;
        }
        unary("GetGroup", "GetGroup", s -> s.getGroup(GetGroupRequest.newBuilder().setGroupId(groupId).build()),
                r -> "\"" + r.getGroup().getName() + "\"");
        List<ListGroupMembersResponse> members = stream("ListGroupMembers", "ListGroupMembers", LIST_CAP,
                s -> s.listGroupMembers(ListGroupMembersRequest.newBuilder().setGroupId(groupId).build()),
                list -> list.size() + " members");
        if (members == null || members.isEmpty()) {
            skip("ListUserGroups", "the group has no members");
            return;
        }
        String accountId = members.get(0).getUser().getAccountId();
        stream("ListUserGroups", "ListUserGroups", LIST_CAP,
                s -> s.listUserGroups(ListUserGroupsRequest.newBuilder().setAccountId(accountId).build()),
                list -> list.size() + " groups");
    }

    /** The reads of watches, templates, relations and user properties. */
    private void watchesTemplatesRelations(String spaceKey, String pageId, String accountId) {
        unary("GetWatchStatus", "GetWatchStatus [page, the caller]",
                s -> s.getWatchStatus(GetWatchStatusRequest.newBuilder()
                        .setTarget(WatchTarget.newBuilder().setContentId(pageId)).build()),
                r -> "watching: " + r.getWatching());
        stream("ListContentWatches", "ListContentWatches", LIST_CAP,
                s -> s.listContentWatches(ListContentWatchesRequest.newBuilder().setContentId(pageId)
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getWatch().getType()));
        stream("ListSpaceWatches", "ListSpaceWatches [space key]", LIST_CAP,
                s -> s.listSpaceWatches(ListSpaceWatchesRequest.newBuilder().setSpaceKey(spaceKey)
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getWatch().getType()));
        stream("ListSpaceWatches", "ListSpaceWatches [content id]", LIST_CAP,
                s -> s.listSpaceWatches(ListSpaceWatchesRequest.newBuilder().setContentId(pageId)
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getWatch().getType()));
        List<ListContentTemplatesResponse> templates = stream("ListContentTemplates",
                "ListContentTemplates [global, with bodies]", LIST_CAP,
                s -> s.listContentTemplates(ListContentTemplatesRequest.newBuilder()
                        .setIncludeBody(true).setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getTemplate().getTemplateId()));
        stream("ListContentTemplates", "ListContentTemplates [the space]", LIST_CAP,
                s -> s.listContentTemplates(ListContentTemplatesRequest.newBuilder()
                        .setSpaceKey(spaceKey).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getTemplate().getTemplateId()));
        List<ListBlueprintTemplatesResponse> blueprints = stream("ListBlueprintTemplates",
                "ListBlueprintTemplates [global, with bodies]", LIST_CAP,
                s -> s.listBlueprintTemplates(ListBlueprintTemplatesRequest.newBuilder()
                        .setIncludeBody(true).setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getTemplate().getTemplateId()));
        String templateId = templates != null && !templates.isEmpty()
                ? templates.get(0).getTemplate().getTemplateId()
                : blueprints != null && !blueprints.isEmpty()
                        ? blueprints.get(0).getTemplate().getTemplateId() : null;
        if (templateId == null) {
            skip("GetContentTemplate", "no template listed");
        } else {
            unary("GetContentTemplate", "GetContentTemplate [first listed, with its body]",
                    s -> s.getContentTemplate(GetContentTemplateRequest.newBuilder()
                            .setTemplateId(templateId).setIncludeBody(true).build()),
                    r -> "\"" + r.getTemplate().getName() + "\", " + r.getTemplate().getTemplateType());
        }
        RelationEntity caller = RelationEntity.newBuilder()
                .setType(RelationEntityType.RELATION_ENTITY_TYPE_USER).setKey("current").build();
        RelationEntity page = RelationEntity.newBuilder()
                .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT).setKey(pageId).build();
        List<ListRelationTargetsResponse> favourites = stream("ListRelationTargets",
                "ListRelationTargets [favourite, the caller to content]", LIST_CAP,
                s -> s.listRelationTargets(ListRelationTargetsRequest.newBuilder()
                        .setRelationName("favourite").setSource(caller)
                        .setTargetType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT)
                        .addExpand(RelationExpansion.RELATION_EXPANSION_RELATION_DATA)
                        .addExpand(RelationExpansion.RELATION_EXPANSION_TARGET)
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getRelation().getTarget().getContent().getId()));
        stream("ListRelationSources", "ListRelationSources [favourite, users to the page]", LIST_CAP,
                s -> s.listRelationSources(ListRelationSourcesRequest.newBuilder()
                        .setRelationName("favourite").setTarget(page)
                        .setSourceType(RelationEntityType.RELATION_ENTITY_TYPE_USER)
                        .addExpand(RelationExpansion.RELATION_EXPANSION_SOURCE)
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> list.size() + " source(s)");
        if (favourites == null || favourites.isEmpty()) {
            skip("GetRelation", "the caller has no favourite content; read in the write suite");
        } else {
            String favourite = favourites.get(0).getRelation().getTarget().getContent().getId();
            unary("GetRelation", "GetRelation [favourite, the caller to its first favourite]",
                    s -> s.getRelation(GetRelationRequest.newBuilder().setRelationName("favourite")
                            .setSource(caller)
                            .setTarget(page.toBuilder().setKey(favourite))
                            .addExpand(RelationExpansion.RELATION_EXPANSION_RELATION_DATA).build()),
                    r -> r.getRelation().getName());
        }
        if (accountId.isBlank()) {
            skip("ListUserPropertyKeys", "no account id discovered");
            skip("GetUserProperty", "no account id discovered");
            return;
        }
        List<ListUserPropertyKeysResponse> keys = stream("ListUserPropertyKeys",
                "ListUserPropertyKeys [page author]", LIST_CAP,
                s -> s.listUserPropertyKeys(ListUserPropertyKeysRequest.newBuilder()
                        .setUserId(accountId).setMaxResults(LIST_CAP).build()),
                list -> list.size() + " key(s)");
        if (keys == null || keys.isEmpty()) {
            skip("GetUserProperty", "the user has no property; read in the write suite");
        } else {
            String key = keys.get(0).getKey();
            unary("GetUserProperty", "GetUserProperty [first key]",
                    s -> s.getUserProperty(GetUserPropertyRequest.newBuilder().setUserId(accountId)
                            .setKey(key).build()),
                    r -> r.getProperty().getValue().getValueCase().name());
        }
    }

    private void siteSettingsAndConversions(String spaceKey, String pageId) {
        com.google.protobuf.Timestamp weekAgo = com.google.protobuf.Timestamp.newBuilder()
                .setSeconds(Instant.now().minusSeconds(7 * 86_400L).getEpochSecond()).build();
        com.google.protobuf.Timestamp dayAgo = com.google.protobuf.Timestamp.newBuilder()
                .setSeconds(Instant.now().minusSeconds(86_400L).getEpochSecond()).build();
        stream("ListAuditRecords", "ListAuditRecords [the last week]", LIST_CAP,
                s -> s.listAuditRecords(ListAuditRecordsRequest.newBuilder().setStartDate(weekAgo)
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getRecord().getCategory()));
        stream("ListRecentAuditRecords", "ListRecentAuditRecords [1 day]", LIST_CAP,
                s -> s.listRecentAuditRecords(ListRecentAuditRecordsRequest.newBuilder().setNumber(1)
                        .setUnits(AuditTimeUnit.AUDIT_TIME_UNIT_DAYS).setPageSize(2)
                        .setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getRecord().getCategory()));
        stream("ExportAuditRecords", "ExportAuditRecords [csv, the last day]", Integer.MAX_VALUE,
                s -> s.exportAuditRecords(ExportAuditRecordsRequest.newBuilder().setStartDate(dayAgo)
                        .setFormat(AuditExportFormat.AUDIT_EXPORT_FORMAT_CSV).build()),
                list -> (list.isEmpty() ? "no head" : list.get(0).getMediaType()) + ", "
                        + list.stream().mapToLong(r -> r.getData().size()).sum() + " bytes");
        unary("GetAuditRetentionPeriod", "GetAuditRetentionPeriod",
                s -> s.getAuditRetentionPeriod(GetAuditRetentionPeriodRequest.getDefaultInstance()),
                r -> r.getPeriod().getNumber() + " " + r.getPeriod().getUnits());
        List<ListThemesResponse> themes = stream("ListThemes", "ListThemes", LIST_CAP,
                s -> s.listThemes(ListThemesRequest.newBuilder().setPageSize(2)
                        .setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getTheme().getThemeKey()));
        unary("GetGlobalTheme", "GetGlobalTheme",
                s -> s.getGlobalTheme(GetGlobalThemeRequest.getDefaultInstance()),
                r -> r.getTheme().getThemeKey());
        if (themes == null || themes.isEmpty()) {
            skip("GetTheme", "the site lists no theme");
        } else {
            String themeKey = themes.get(0).getTheme().getThemeKey();
            unary("GetTheme", "GetTheme [first listed]",
                    s -> s.getTheme(GetThemeRequest.newBuilder().setThemeKey(themeKey).build()),
                    r -> "\"" + r.getTheme().getName() + "\"");
        }
        unary("GetSpaceTheme", "GetSpaceTheme",
                s -> s.getSpaceTheme(GetSpaceThemeRequest.newBuilder().setSpaceKey(spaceKey).build()),
                r -> r.getTheme().getThemeKey());
        unary("GetLookAndFeelSettings", "GetLookAndFeelSettings [site]",
                s -> s.getLookAndFeelSettings(GetLookAndFeelSettingsRequest.getDefaultInstance()),
                r -> "selected: " + r.getSettings().getSelected());
        unary("GetLookAndFeelSettings", "GetLookAndFeelSettings [the space]",
                s -> s.getLookAndFeelSettings(GetLookAndFeelSettingsRequest.newBuilder()
                        .setSpaceKey(spaceKey).build()),
                r -> "selected: " + r.getSettings().getSelected());
        unary("GetSystemInfo", "GetSystemInfo",
                s -> s.getSystemInfo(GetSystemInfoRequest.getDefaultInstance()),
                r -> "edition " + r.getInfo().getEdition() + ", cloud id "
                        + (r.getInfo().getCloudId().isEmpty() ? "missing" : "present"));
        BodyConversionInput input = BodyConversionInput.newBuilder()
                .setBody(ContentBody.newBuilder().setStorage(StorageBody.newBuilder()
                        .setValue("<p>coverage <strong>conversion</strong></p>")))
                .setTo(BodyFormat.BODY_FORMAT_EXPORT_XHTML).setContentIdContext(pageId)
                .addExpand(ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_URIS_CSS)
                .addExpand(ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_MEDIA_TOKEN).build();
        StartBodyConversionResponse started = unary("StartBodyConversion",
                "StartBodyConversion [storage to export_view]",
                s -> s.startBodyConversion(StartBodyConversionRequest.newBuilder().setInput(input)
                        .build()),
                r -> r.getAsyncId().isEmpty() ? "no id" : "task started").response();
        if (started == null) {
            skip("GetBodyConversion", "no conversion started");
        } else {
            awaitConversion(started.getAsyncId());
            mediaTokenExpiry(started.getAsyncId());
            unary("GetBodyConversion", "GetBodyConversion [the task started]",
                    s -> s.getBodyConversion(GetBodyConversionRequest.newBuilder()
                            .setAsyncId(started.getAsyncId()).build()),
                    r -> r.getConversion().getStatus() + ", "
                            + r.getConversion().getBody().getBody().getValue().length() + " chars, "
                            + r.getConversion().getBody().getWebResources().getUris().getCssCount()
                            + " css uri(s), media token "
                            + (r.getConversion().getBody().getMediaToken().getToken().isEmpty()
                                    ? "absent" : "present, "
                                    + (r.getConversion().getBody().getMediaToken().hasExpiresAt()
                                            ? "with" : "without") + " an expiry time"));
        }
        BodyConversionInput plain = input.toBuilder().clearExpand().build();
        StartBodyConversionsResponse bulk = unary("StartBodyConversions",
                "StartBodyConversions [2 bodies]",
                s -> s.startBodyConversions(StartBodyConversionsRequest.newBuilder().addInputs(plain)
                        .addInputs(plain.toBuilder().setTo(BodyFormat.BODY_FORMAT_RENDERED_XHTML))
                        .build()),
                r -> r.getAsyncIdsCount() + " task(s)").response();
        if (bulk == null || bulk.getAsyncIdsCount() == 0) {
            skip("BatchGetBodyConversions", "no conversions started");
        } else {
            awaitConversion(bulk.getAsyncIds(bulk.getAsyncIdsCount() - 1));
            unary("BatchGetBodyConversions", "BatchGetBodyConversions [the tasks started]",
                    s -> s.batchGetBodyConversions(BatchGetBodyConversionsRequest.newBuilder()
                            .addAllAsyncIds(bulk.getAsyncIdsList()).build()),
                    r -> r.getConversionsList().stream()
                            .map(c -> c.getStatus().name()
                                    .substring("BODY_CONVERSION_STATUS_".length()))
                            .collect(java.util.stream.Collectors.joining(", ")));
        }
        for (ConvertedBodyExpansion expansion : List.of(
                ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_EMBEDDED_CONTENT,
                ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_URIS_CSS,
                ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_MEDIA_TOKEN)) {
            unary("StartBodyConversions", "StartBodyConversions [expand "
                            + expansion.name().substring("CONVERTED_BODY_EXPANSION_".length()) + "]",
                    s -> s.startBodyConversions(StartBodyConversionsRequest.newBuilder()
                            .addInputs(plain.toBuilder().addExpand(expansion)).build()),
                    r -> r.getAsyncIdsCount() + " task(s)");
        }
        skip("GetMacroBody", "needs a page with a known macro id; read in the write suite");
        skip("ConvertMacroBody", "needs a page with a known macro id; read in the write suite");
        skip("StartMacroBodyConversion",
                "needs a page with a known macro id; read in the write suite");
        unary("GetContentViews", "GetContentViews [all time]",
                s -> s.getContentViews(GetContentViewsRequest.newBuilder().setContentId(pageId).build()),
                r -> r.getCount() + " view(s)");
        unary("GetContentViews", "GetContentViews [the last week]",
                s -> s.getContentViews(GetContentViewsRequest.newBuilder().setContentId(pageId)
                        .setFromDate(weekAgo).build()),
                r -> r.getCount() + " view(s)");
        unary("GetContentViewers", "GetContentViewers [the last week]",
                s -> s.getContentViewers(GetContentViewersRequest.newBuilder().setContentId(pageId)
                        .setFromDate(weekAgo).build()),
                r -> r.getCount() + " viewer(s)");
    }

    /** A row that says whether a media token came with a time it expires at. */
    private void mediaTokenExpiry(String asyncId) {
        try {
            MediaToken token = stub().getBodyConversion(GetBodyConversionRequest.newBuilder()
                    .setAsyncId(asyncId).build()).getConversion().getBody().getMediaToken();
            if (token.getToken().isEmpty()) {
                skip("GetBodyConversion", "GetBodyConversion [media token expiry]",
                        "the conversion answered no media token");
            } else {
                rows.add(new Row("GetBodyConversion", "GetBodyConversion [media token expiry]",
                        token.hasExpiresAt() ? "OK" : "MAPPING",
                        token.hasExpiresAt() ? "read as a time" : "not read as a time",
                        !token.hasExpiresAt()));
            }
        } catch (StatusRuntimeException e) {
            error("GetBodyConversion", "GetBodyConversion [media token expiry]", e);
        }
    }

    /** Waits, for at most 20 seconds, until a conversion task is no longer queued or working. */
    private void awaitConversion(String asyncId) {
        for (int attempt = 0; attempt < 20; attempt++) {
            try {
                BodyConversionStatus status = stub().getBodyConversion(GetBodyConversionRequest
                        .newBuilder().setAsyncId(asyncId).build()).getConversion().getStatus();
                if (status != BodyConversionStatus.BODY_CONVERSION_STATUS_WORKING
                        && status != BodyConversionStatus.BODY_CONVERSION_STATUS_QUEUED) {
                    return;
                }
                Thread.sleep(1_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (StatusRuntimeException e) {
                return;
            }
        }
    }

    private <T extends Message> UnaryResult<T> unary(String rpc, String label,
            Function<ConfluenceServiceGrpc.ConfluenceServiceBlockingStub, T> call, Function<T, String> detail) {
        try {
            T response = call.apply(stub());
            if (!violations(rpc, label, response)) {
                return new UnaryResult<>(null);
            }
            rows.add(new Row(rpc, label, "OK", clip(detail.apply(response)), false));
            return new UnaryResult<>(response);
        } catch (Throwable t) {
            error(rpc, label, t);
            return new UnaryResult<>(null);
        }
    }

    /** A unary response, or null; field getters answer null when the call failed. */
    private static final class UnaryResult<T extends Message> {
        private final T response;

        UnaryResult(T response) {
            this.response = response;
        }

        T response() {
            return response;
        }

        Page getPage() {
            return response instanceof GetPageResponse r ? r.getPage() : null;
        }

        Attachment getAttachment() {
            return response instanceof GetAttachmentResponse r ? r.getAttachment() : null;
        }
    }

    private <T extends Message> List<T> stream(String rpc, String label, int max,
            Function<ConfluenceServiceGrpc.ConfluenceServiceBlockingStub, Iterator<T>> call,
            Function<List<T>, String> detail) {
        Context.CancellableContext ctx = Context.current().withCancellation();
        List<T> out = new ArrayList<>();
        try {
            ctx.run(() -> {
                Iterator<T> it = call.apply(stub());
                while (out.size() < max && it.hasNext()) {
                    out.add(it.next());
                }
            });
            for (T item : out) {
                if (!violations(rpc, label, item)) {
                    return null;
                }
            }
            String text = detail.apply(out);
            rows.add(new Row(rpc, label, "OK", out.size() + (out.size() >= max ? "+ (capped)" : "")
                    + " item(s)" + (text.isEmpty() ? "" : ": " + clip(text)), false));
            return out;
        } catch (Throwable t) {
            error(rpc, label, t);
            return null;
        } finally {
            ctx.cancel(null);
        }
    }

    /** Client-side re-validation of what the server sent; false (and a failure row) when invalid. */
    private boolean violations(String rpc, String label, Message message) {
        List<ConfluenceValidator.Violation> v = validate(message);
        if (v.isEmpty()) {
            return true;
        }
        rows.add(new Row(rpc, label, "MAPPING", clip(v.toString()), true));
        return false;
    }

    /**
     * The validator checks domain messages and ignores the rpc wrappers, so
     * validate the wrapper and each domain message it carries.
     */
    private static List<ConfluenceValidator.Violation> validate(Message message) {
        List<ConfluenceValidator.Violation> out = new ArrayList<>(VALIDATOR.validate(message).violations());
        message.getAllFields().forEach((field, value) -> {
            if (field.getJavaType() != com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE
                    || field.isMapField()) {
                return;
            }
            if (field.isRepeated()) {
                for (Object item : (List<?>) value) {
                    out.addAll(VALIDATOR.validate((Message) item).violations());
                }
            } else {
                out.addAll(VALIDATOR.validate((Message) value).violations());
            }
        });
        return out;
    }

    private void error(String rpc, String label, Throwable t) {
        if (!(t instanceof StatusRuntimeException e)) {
            rows.add(new Row(rpc, label, "EXCEPTION", clip(t.getClass().getName() + ": " + t.getMessage()), true));
            return;
        }
        Status status = e.getStatus();
        String description = status.getDescription() == null ? "" : status.getDescription();
        int http = httpStatus(description);
        String detail = ROUTES.getOrDefault(rpc, "?") + (http > 0 ? ", HTTP " + http : "") + ": " + description;
        String note = APP_CREDENTIAL_RPCS.contains(rpc) ? " [needs app credentials]"
                : ADMIN_RPCS.contains(rpc) ? " [needs admin]" : "";
        switch (status.getCode()) {
            case NOT_FOUND, PERMISSION_DENIED, UNAUTHENTICATED, UNIMPLEMENTED, INVALID_ARGUMENT ->
                    rows.add(new Row(rpc, label, status.getCode().name(), clip(detail) + note, false));
            case INTERNAL, UNKNOWN -> {
                if (http >= 500) {
                    rows.add(new Row(rpc, label, "UPSTREAM_" + http, clip(detail) + note, false));
                } else if (http > 0 && !note.isEmpty()) {
                    rows.add(new Row(rpc, label, status.getCode().name(), clip(detail) + note
                            + " (reported, not failed)", false));
                } else {
                    rows.add(new Row(rpc, label, status.getCode().name(), clip(detail), true));
                }
            }
            case FAILED_PRECONDITION -> {
                // The server's own validator rejected what the mapper produced.
                boolean mapping = description.startsWith("confluence validation failed");
                rows.add(new Row(rpc, label, mapping ? "MAPPING" : "FAILED_PRECONDITION", clip(detail) + note,
                        mapping));
            }
            default -> rows.add(new Row(rpc, label, status.getCode().name(), clip(detail) + note, false));
        }
    }

    /** The HTTP status in a "Confluence 403: ..." description, or 0. */
    private static int httpStatus(String description) {
        String prefix = "Confluence ";
        int at = description.indexOf(prefix);
        if (at < 0) {
            return 0;
        }
        int value = 0;
        int digits = 0;
        for (int i = at + prefix.length(); i < description.length() && digits < 3; i++) {
            char c = description.charAt(i);
            if (c < '0' || c > '9') {
                break;
            }
            value = value * 10 + (c - '0');
            digits++;
        }
        return digits == 3 ? value : 0;
    }

    private void skip(String rpc, String reason) {
        skip(rpc, rpc, reason);
    }

    private void skip(String rpc, String label, String reason) {
        rows.add(new Row(rpc, label, "SKIPPED", "no data: " + reason, false));
    }

    private void skipAll(String reason) {
        for (MethodDescriptor<?, ?> method : ConfluenceServiceGrpc.getServiceDescriptor().getMethods()) {
            String rpc = method.getBareMethodName();
            if (rows.stream().noneMatch(row -> row.rpc().equals(rpc))) {
                skip(rpc, reason);
            }
        }
    }

    private static ContentRef ref(ContentType type, String id) {
        return ContentRef.newBuilder().setType(type).setId(id).build();
    }

    private static <T> String join(List<T> list, Function<T, String> f) {
        List<String> parts = new ArrayList<>();
        list.forEach(item -> parts.add(f.apply(item)));
        return String.join(", ", parts);
    }

    private static String firstNonBlank(String... values) {
        for (String value : values) {
            if (!value.isBlank()) {
                return value;
            }
        }
        return "?";
    }

    private static String clip(String text) {
        String flat = text == null ? "" : text.replace('\n', ' ').replace('\r', ' ');
        return flat.length() <= 300 ? flat : flat.substring(0, 300) + "...";
    }

    // ======================================================================
    // REPORT
    // ======================================================================

    private String report(String host, Instant started) {
        StringBuilder md = new StringBuilder();
        md.append("# Confluence live coverage\n\n");
        md.append("- Site: ").append(host).append('\n');
        md.append("- Run: ").append(started).append(" (")
                .append(java.time.Duration.between(started, Instant.now()).toSeconds()).append(" s)\n");
        long failures = rows.stream().filter(Row::failure).count();
        Map<String, Integer> outcomes = new TreeMap<>();
        rows.forEach(row -> outcomes.merge(row.outcome(), 1, Integer::sum));
        md.append("- Calls: ").append(rows.size()).append(", outcomes ").append(outcomes)
                .append(", failures ").append(failures).append("\n\n");

        md.append("## Discovered ids\n\n| entity | id / notes |\n|---|---|\n");
        discovered.forEach((k, v) -> md.append("| ").append(cell(k)).append(" | ").append(cell(v)).append(" |\n"));

        md.append("\n## RPCs\n\n| rpc | outcome | detail |\n|---|---|---|\n");
        for (Row row : rows) {
            md.append("| ").append(cell(row.label())).append(" | ")
                    .append(row.failure() ? "**" + row.outcome() + " (FAIL)**" : row.outcome())
                    .append(" | ").append(cell(row.detail())).append(" |\n");
        }

        md.append("\n## Sync\n\n");
        syncLines.forEach(line -> md.append(cell(line)).append('\n'));

        md.append("\n## Extract\n\n");
        extractLines.forEach(line -> md.append(cell(line)).append('\n'));

        md.append("\n## Fetch\n\n");
        fetchLines.forEach(line -> md.append(cell(line)).append('\n'));

        md.append("\n## Needs other credentials\n\n");
        md.append("- App (Connect/Forge) credentials only: ").append(String.join(", ", new java.util.TreeSet<>(
                APP_CREDENTIAL_RPCS))).append(". With an API token they answer PERMISSION_DENIED / NOT_FOUND;"
                + " reported, never failed.\n");
        md.append("- Admin user (or an enabled admin key): ").append(String.join(", ",
                new java.util.TreeSet<>(ADMIN_RPCS))).append(".\n");

        md.append("\n## Failures\n\n");
        if (failures == 0) {
            md.append("none\n");
        } else {
            rows.stream().filter(Row::failure).forEach(row -> md.append("- ").append(cell(row.label()))
                    .append(": ").append(row.outcome()).append(' ').append(cell(row.detail())).append('\n'));
        }
        return scrub(md.toString());
    }

    private static String cell(String text) {
        return clip(text).replace("|", "\\|");
    }

    /** Belt and braces: the credential values never reach the report. */
    private String scrub(String text) {
        String out = text;
        if (token != null && !token.isBlank()) {
            out = out.replace(token, "***");
        }
        if (email != null && !email.isBlank()) {
            out = out.replace(email, "***");
        }
        return out;
    }
}
