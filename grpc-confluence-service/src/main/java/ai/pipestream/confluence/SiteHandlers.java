package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.InputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;

/**
 * Site reads: audit, themes, look and feel, system info, templates, long-running tasks, the admin
 * key and app properties.
 */
final class SiteHandlers extends ConfluenceHandlers {

    SiteHandlers(Shared shared) {
        super(shared);
    }

    void getLongRunningTask(GetLongRunningTaskRequest request,
            StreamObserver<GetLongRunningTaskResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/rest/api/longtask/"
                    + requireId(request.getTaskId(), "task_id"));
            reply(observer, GetLongRunningTaskResponse.newBuilder()
                    .setTask(ContentMetadataMapper.toLongRunningTask(node)).build());
        });
    }

    void listLongRunningTasks(ListLongRunningTasksRequest request,
            StreamObserver<ListLongRunningTasksResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = new Query().put("key", request.getKey().isEmpty() ? null : request.getKey());
            walkV1(session, "/rest/api/longtask", query.map(), request.getPageSize(),
                    request.getMaxResults(), 100,
                    node -> observer.onNext(ListLongRunningTasksResponse.newBuilder()
                            .setTask(ContentMetadataMapper.toLongRunningTask(node)).build()), null);
            observer.onCompleted();
        });
    }

    void listContentTemplates(ListContentTemplatesRequest request,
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

    void listBlueprintTemplates(ListBlueprintTemplatesRequest request,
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

    void getContentTemplate(GetContentTemplateRequest request,
            StreamObserver<GetContentTemplateResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/rest/api/template/"
                    + WriteRequests.pathId(request.getTemplateId(), "template_id"),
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
        return session.mapper().toContentTemplate(node);
    }

    void listAuditRecords(ListAuditRecordsRequest request,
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
                            .setRecord(ConfluenceSiteMapper.toAuditRecord(session.mapper(), node))
                            .build()), null);
            observer.onCompleted();
        });
    }

    void listRecentAuditRecords(ListRecentAuditRecordsRequest request,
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
                            .setRecord(ConfluenceSiteMapper.toAuditRecord(session.mapper(), node))
                            .build()), null);
            observer.onCompleted();
        });
    }

    void exportAuditRecords(ExportAuditRecordsRequest request,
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
            ConfluenceClient.StreamedBinary binary = session.client().openBinaryStream(
                    "/rest/api/audit/export", query.map());
            try (InputStream in = binary.body()) {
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

    void getAuditRetentionPeriod(GetAuditRetentionPeriodRequest request,
            StreamObserver<GetAuditRetentionPeriodResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetAuditRetentionPeriodResponse.newBuilder()
                    .setPeriod(ConfluenceSiteMapper.toRetentionPeriod(
                            session.client().get("/rest/api/audit/retention"))).build());
        });
    }

    void listThemes(ListThemesRequest request, StreamObserver<ListThemesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            walkV1(session, "/rest/api/settings/theme", Map.of(), request.getPageSize(),
                    request.getMaxResults(), 100,
                    node -> observer.onNext(ListThemesResponse.newBuilder()
                            .setTheme(ConfluenceSiteMapper.toTheme(node)).build()), null);
            observer.onCompleted();
        });
    }

    void getGlobalTheme(GetGlobalThemeRequest request,
            StreamObserver<GetGlobalThemeResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetGlobalThemeResponse.newBuilder()
                    .setTheme(ConfluenceSiteMapper.toTheme(
                            session.client().get("/rest/api/settings/theme/selected"))).build());
        });
    }

    void getTheme(GetThemeRequest request, StreamObserver<GetThemeResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetThemeResponse.newBuilder()
                    .setTheme(ConfluenceSiteMapper.toTheme(session.client().get(
                            "/rest/api/settings/theme/"
                                    + WriteRequests.pathId(request.getThemeKey(), "theme_key"))))
                    .build());
        });
    }

    void getSpaceTheme(GetSpaceThemeRequest request,
            StreamObserver<GetSpaceThemeResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetSpaceThemeResponse.newBuilder()
                    .setTheme(ConfluenceSiteMapper.toTheme(session.client().get(
                            WriteRequests.spacePath(request.getSpaceKey()) + "/theme"))).build());
        });
    }

    void getLookAndFeelSettings(GetLookAndFeelSettingsRequest request,
            StreamObserver<GetLookAndFeelSettingsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/rest/api/settings/lookandfeel",
                    new Query().put("spaceKey", request.getSpaceKey()).map());
            reply(observer, GetLookAndFeelSettingsResponse.newBuilder()
                    .setSettings(ConfluenceSiteMapper.toLookAndFeelSettings(node)).build());
        });
    }

    void getSystemInfo(GetSystemInfoRequest request,
            StreamObserver<GetSystemInfoResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetSystemInfoResponse.newBuilder()
                    .setInfo(ConfluenceSiteMapper.toSystemInfo(
                            session.client().get("/rest/api/settings/systemInfo"))).build());
        });
    }

    void listAppProperties(ListAppPropertiesRequest request,
            StreamObserver<ListAppPropertiesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            stream(session, "/api/v2/app/properties", limit(session), observer, node ->
                    ListAppPropertiesResponse.newBuilder()
                            .setProperty(requireValid(ContentMetadataMapper.toAppProperty(node))).build());
        });
    }

    void getAppProperty(GetAppPropertyRequest request,
            StreamObserver<GetAppPropertyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String key = URLEncoder.encode(requireId(request.getKey(), "key"),
                    StandardCharsets.UTF_8).replace("+", "%20");
            JsonNode node = session.client().get("/api/v2/app/properties/" + key);
            reply(observer, GetAppPropertyResponse.newBuilder()
                    .setProperty(requireValid(ContentMetadataMapper.toAppProperty(node))).build());
        });
    }

    void getAdminKey(GetAdminKeyRequest request, StreamObserver<GetAdminKeyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            reply(observer, GetAdminKeyResponse.newBuilder().setAdminKey(requireValid(
                    PermissionMapper.toAdminKey(session.client().get("/api/v2/admin-key")))).build());
        });
    }
}
