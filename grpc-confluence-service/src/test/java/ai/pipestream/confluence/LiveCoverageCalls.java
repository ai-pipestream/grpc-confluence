package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import com.google.protobuf.Message;
import io.grpc.Context;
import io.grpc.MethodDescriptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import com.google.protobuf.Descriptors;
import java.time.Duration;
import java.util.TreeSet;

/**
 * The state of one live coverage run, and the unary and stream calls, rows, error mapping and
 * report every part of the run uses.
 */
abstract class LiveCoverageCalls {

    static final ConfluenceValidator VALIDATOR = ConfluenceValidator.create();
    static final String TAG = "[ConfluenceLiveCoverageIT] ";

    /** Max items read from a list stream before the call is cancelled. */
    static final int LIST_CAP = 5;
    static final long CALL_DEADLINE_SECONDS = 90;
    /** REST page size of the per-rpc calls and of the connection that makes them again as actions. */
    static final int PROBE_PAGE_SIZE = 25;

    /** Served upstream to app (Connect/Forge) credentials only. */
    static final Set<String> APP_CREDENTIAL_RPCS = Set.of(
            "ListDataPolicySpaces", "GetDataPolicyMetadata", "ListAppProperties", "GetAppProperty");
    /** Need an admin user (or an enabled admin key) upstream. */
    static final Set<String> ADMIN_RPCS = Set.of(
            "GetAdminKey", "ListSpacePermissionTransitionCombinations",
            "GetSpacePermissionTransitionTask");

    /** The v2 route each rpc is served by (the main one, for the report). */
    static final Map<String, String> ROUTES = Map.ofEntries(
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

    final List<Row> rows;
    final Map<String, String> discovered;
    final List<String> syncLines;
    final List<String> extractLines;
    final List<String> fetchLines;
    String baseUrl;
    ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub;
    ConfluenceServiceGrpc.ConfluenceServiceBlockingStub syncStub;
    String email;
    String token;

    /** The state of a new run; the run sets the connection and the stubs. */
    LiveCoverageCalls() {
        this.rows = new ArrayList<>();
        this.discovered = new LinkedHashMap<>();
        this.syncLines = new ArrayList<>();
        this.extractLines = new ArrayList<>();
        this.fetchLines = new ArrayList<>();
    }

    /** Calls over the state of {@code shared}'s run, once its connection and stubs are set. */
    LiveCoverageCalls(LiveCoverageCalls shared) {
        this.rows = shared.rows;
        this.discovered = shared.discovered;
        this.syncLines = shared.syncLines;
        this.extractLines = shared.extractLines;
        this.fetchLines = shared.fetchLines;
        this.baseUrl = shared.baseUrl;
        this.stub = shared.stub;
        this.syncStub = shared.syncStub;
        this.email = shared.email;
        this.token = shared.token;
    }

    record Row(String rpc, String label, String outcome, String detail, boolean failure) {
    }

    /** A step that must not fail failed: its status code, or the exception's class, as a failure row. */
    void failed(String rpc, String label, Throwable t) {
        String outcome = t instanceof StatusRuntimeException e ? e.getStatus().getCode().name() : "EXCEPTION";
        rows.add(new Row(rpc, label, outcome, clip(t.getClass().getName() + ": " + t.getMessage()), true));
    }

    /** One report row: OK, or the distinct problems as a failure. */
    void row(String rpc, String label, List<String> problems, String detail) {
        if (problems.isEmpty()) {
            rows.add(new Row(rpc, label, "OK", detail, false));
        } else {
            rows.add(new Row(rpc, label, String.join(" ", new TreeSet<>(problems)), detail, true));
        }
    }

    ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub() {
        return stub.withDeadlineAfter(CALL_DEADLINE_SECONDS, TimeUnit.SECONDS);
    }

    <T extends Message> UnaryResult<T> unary(String rpc, String label,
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
    static final class UnaryResult<T extends Message> {
        final T response;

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

    <T extends Message> List<T> stream(String rpc, String label, int max,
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
    boolean violations(String rpc, String label, Message message) {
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
    static List<ConfluenceValidator.Violation> validate(Message message) {
        List<ConfluenceValidator.Violation> out = new ArrayList<>(VALIDATOR.validate(message).violations());
        message.getAllFields().forEach((field, value) -> {
            if (field.getJavaType() != Descriptors.FieldDescriptor.JavaType.MESSAGE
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

    void error(String rpc, String label, Throwable t) {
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
    static int httpStatus(String description) {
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

    void skip(String rpc, String reason) {
        skip(rpc, rpc, reason);
    }

    void skip(String rpc, String label, String reason) {
        rows.add(new Row(rpc, label, "SKIPPED", "no data: " + reason, false));
    }

    void skipAll(String reason) {
        for (MethodDescriptor<?, ?> method : ConfluenceServiceGrpc.getServiceDescriptor().getMethods()) {
            String rpc = method.getBareMethodName();
            if (rows.stream().noneMatch(row -> row.rpc().equals(rpc))) {
                skip(rpc, reason);
            }
        }
    }

    static ContentRef ref(ContentType type, String id) {
        return ContentRef.newBuilder().setType(type).setId(id).build();
    }

    static <T> String join(List<T> list, Function<T, String> f) {
        List<String> parts = new ArrayList<>();
        list.forEach(item -> parts.add(f.apply(item)));
        return String.join(", ", parts);
    }

    static String firstNonBlank(String... values) {
        for (String value : values) {
            if (!value.isBlank()) {
                return value;
            }
        }
        return "?";
    }

    static String clip(String text) {
        String flat = text == null ? "" : text.replace('\n', ' ').replace('\r', ' ');
        return flat.length() <= 300 ? flat : flat.substring(0, 300) + "...";
    }

    String report(String host, Instant started) {
        StringBuilder md = new StringBuilder();
        md.append("# Confluence live coverage\n\n");
        md.append("- Site: ").append(host).append('\n');
        md.append("- Run: ").append(started).append(" (")
                .append(Duration.between(started, Instant.now()).toSeconds()).append(" s)\n");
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
        md.append("- App (Connect/Forge) credentials only: ").append(String.join(", ", new TreeSet<>(
                APP_CREDENTIAL_RPCS))).append(". With an API token they answer PERMISSION_DENIED / NOT_FOUND;"
                + " reported, never failed.\n");
        md.append("- Admin user (or an enabled admin key): ").append(String.join(", ",
                new TreeSet<>(ADMIN_RPCS))).append(".\n");

        md.append("\n## Failures\n\n");
        if (failures == 0) {
            md.append("none\n");
        } else {
            rows.stream().filter(Row::failure).forEach(row -> md.append("- ").append(cell(row.label()))
                    .append(": ").append(row.outcome()).append(' ').append(cell(row.detail())).append('\n'));
        }
        return scrub(md.toString());
    }

    static String cell(String text) {
        return clip(text).replace("|", "\\|");
    }

    /** Belt and braces: the credential values never reach the report. */
    String scrub(String text) {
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
