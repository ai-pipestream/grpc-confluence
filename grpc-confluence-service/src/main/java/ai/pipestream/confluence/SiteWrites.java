package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceHandlers.Session;
import ai.pipestream.confluence.v1.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import com.google.protobuf.Timestamp;
import java.io.IOException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.time.DateTimeException;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.ConfluenceRoutes.values;
import static ai.pipestream.confluence.WriteRequests.NODES;
import static ai.pipestream.confluence.WriteRequests.NO_QUERY;
import static ai.pipestream.confluence.WriteRequests.id;
import static ai.pipestream.confluence.WriteRequests.labelPrefix;
import static ai.pipestream.confluence.WriteRequests.lower;
import static ai.pipestream.confluence.WriteRequests.put;
import static ai.pipestream.confluence.WriteRequests.putBody;
import static ai.pipestream.confluence.WriteRequests.upper;
import static ai.pipestream.confluence.WriteRequests.valid;

/** Site writes: app properties, templates, audit, look and feel and the admin key. */
final class SiteWrites {

    private SiteWrites() {
    }

    /** The one body format a template takes. */
    private static final Set<ContentBody.FormatCase> STORAGE_BODY =
            EnumSet.of(ContentBody.FormatCase.STORAGE);

    static SetAppPropertyResponse setAppProperty(Session session, SetAppPropertyRequest request)
            throws IOException, InterruptedException {
        JsonResponse response = session.client().exchange("PUT",
                appProperty(request.getKey()), NO_QUERY,
                PropertyJson.toJson(request.getValue(), "value"));
        return SetAppPropertyResponse.newBuilder().setCreated(response.status() == 201).build();
    }

    static DeleteAppPropertyResponse deleteAppProperty(Session session,
            DeleteAppPropertyRequest request) throws IOException, InterruptedException {
        session.client().delete(appProperty(request.getKey()), NO_QUERY);
        return DeleteAppPropertyResponse.getDefaultInstance();
    }

    static CreateContentTemplateResponse createContentTemplate(Session session,
            CreateContentTemplateRequest request) throws IOException, InterruptedException {
        ObjectNode body = template(request.getName(), request.getBody(), request.getDescription(),
                request.getLabelsList(), request.getSpaceKey(), "CreateContentTemplate");
        JsonNode node = session.client().post("/rest/api/template", NO_QUERY, body);
        return CreateContentTemplateResponse.newBuilder()
                .setTemplate(valid(SiteHandlers.toTemplate(session, node))).build();
    }

    static UpdateContentTemplateResponse updateContentTemplate(Session session,
            UpdateContentTemplateRequest request) throws IOException, InterruptedException {
        String templateId = requireId(request.getTemplateId(), "template_id");
        ObjectNode body = template(request.getName(), request.getBody(), request.getDescription(),
                request.getLabelsList(), request.getSpaceKey(), "UpdateContentTemplate");
        body.put("templateId", templateId);
        JsonNode node = session.client().put("/rest/api/template", NO_QUERY, body);
        return UpdateContentTemplateResponse.newBuilder()
                .setTemplate(valid(SiteHandlers.toTemplate(session, node))).build();
    }

    static DeleteContentTemplateResponse deleteContentTemplate(Session session,
            DeleteContentTemplateRequest request) throws IOException, InterruptedException {
        session.client().delete("/rest/api/template/"
                + id(request.getTemplateId(), "template_id"), NO_QUERY);
        return DeleteContentTemplateResponse.getDefaultInstance();
    }

    /** The body of a template create or update. */
    private static ObjectNode template(String name, ContentBody content, String description,
            List<LabelInput> labels, String spaceKey, String route) {
        ObjectNode body = NODES.objectNode();
        body.put("name", requireId(name, "name"));
        body.put("templateType", "page");
        if (content.getFormatCase() == ContentBody.FormatCase.FORMAT_NOT_SET) {
            throw invalid("body is required");
        }
        ObjectNode holder = NODES.objectNode();
        putBody(holder, content, STORAGE_BODY, route);
        body.putObject("body").set("storage", holder.path("body"));
        put(body, "description", description);
        if (!labels.isEmpty()) {
            ArrayNode array = body.putArray("labels");
            for (LabelInput label : labels) {
                array.addObject().put("prefix", labelPrefix(label.getPrefix()))
                        .put("name", requireId(label.getName(), "labels.name"));
            }
        }
        if (!spaceKey.isEmpty()) {
            body.putObject("space").put("key", spaceKey);
        }
        return body;
    }

    static SetAuditRetentionPeriodResponse setAuditRetentionPeriod(Session session,
            SetAuditRetentionPeriodRequest request) throws IOException, InterruptedException {
        AuditRetentionPeriod period = request.getPeriod();
        if (period.getNumber() < 0) {
            throw invalid("period.number must not be negative, got " + period.getNumber());
        }
        ObjectNode body = NODES.objectNode();
        body.put("number", period.getNumber());
        body.put("units", upper(period.getUnits(), "AUDIT_TIME_UNIT_", "period.units"));
        JsonNode node = session.client().put("/rest/api/audit/retention", NO_QUERY, body);
        return SetAuditRetentionPeriodResponse.newBuilder()
                .setPeriod(ConfluenceSiteMapper.toRetentionPeriod(node)).build();
    }

    static CreateAuditRecordResponse createAuditRecord(Session session,
            CreateAuditRecordRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        if (!request.getAuthorDisplayName().isEmpty()) {
            body.putObject("author").put("type", "user")
                    .put("displayName", request.getAuthorDisplayName());
        }
        body.put("remoteAddress", requireId(request.getRemoteAddress(), "remote_address"));
        if (request.hasCreatedAt()) {
            body.put("creationDate", epochMillis(request.getCreatedAt(), "created_at"));
        }
        put(body, "summary", request.getSummary());
        put(body, "description", request.getDescription());
        put(body, "category", request.getCategory());
        if (request.getSysAdmin()) {
            body.put("sysAdmin", true);
        }
        if (request.hasAffectedObject()) {
            body.set("affectedObject", affectedObject(request.getAffectedObject(), "affected_object"));
        }
        if (request.getChangedValuesCount() > 0) {
            ArrayNode values = body.putArray("changedValues");
            for (AuditChangedValue value : request.getChangedValuesList()) {
                ObjectNode json = values.addObject();
                json.put("name", requireId(value.getName(), "changed_values.name"));
                json.put("oldValue", value.getOldValue());
                put(json, "hiddenOldValue", value.getHiddenOldValue());
                json.put("newValue", value.getNewValue());
                put(json, "hiddenNewValue", value.getHiddenNewValue());
            }
        }
        if (request.getAssociatedObjectsCount() > 0) {
            ArrayNode objects = body.putArray("associatedObjects");
            request.getAssociatedObjectsList().forEach(object ->
                    objects.add(affectedObject(object, "associated_objects")));
        }
        JsonNode node = session.client().post("/rest/api/audit", NO_QUERY, body);
        return CreateAuditRecordResponse.newBuilder()
                .setRecord(valid(ConfluenceSiteMapper.toAuditRecord(session.mapper(), node))).build();
    }

    private static ObjectNode affectedObject(AuditAffectedObject object, String field) {
        return NODES.objectNode().put("name", requireId(object.getName(), field + ".name"))
                .put("objectType", requireId(object.getObjectType(), field + ".object_type"));
    }

    static SelectLookAndFeelResponse selectLookAndFeel(Session session,
            SelectLookAndFeelRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.put("spaceKey", requireId(request.getSpaceKey(), "space_key"));
        body.put("lookAndFeelType", lower(request.getType(), "LOOK_AND_FEEL_TYPE_", "type"));
        JsonNode node = session.client().put("/rest/api/settings/lookandfeel", NO_QUERY, body);
        return SelectLookAndFeelResponse.newBuilder().setSpaceKey(node.path("spaceKey").asString(""))
                .setType(ConfluenceSiteMapper.toLookAndFeelType(
                        node.path("lookAndFeelType").asString(""))).build();
    }

    static UpdateCustomLookAndFeelResponse updateCustomLookAndFeel(Session session,
            UpdateCustomLookAndFeelRequest request) throws IOException, InterruptedException {
        Map<String, String> query = switch (request.getScopeCase()) {
            case SPACE_KEY -> Map.of("spaceKey", requireId(request.getSpaceKey(), "space_key"));
            case SITE -> siteScope(request.getSite());
            case SCOPE_NOT_SET -> throw invalid("space_key or site is required");
        };
        if (!request.hasLookAndFeel()) {
            throw invalid("look_and_feel is required");
        }
        JsonNode node = session.client().post("/rest/api/settings/lookandfeel/custom", query,
                ConfluenceSiteMapper.lookAndFeelJson(request.getLookAndFeel()));
        return UpdateCustomLookAndFeelResponse.newBuilder()
                .setLookAndFeel(ConfluenceSiteMapper.toLookAndFeel(node)).build();
    }

    static ResetCustomLookAndFeelResponse resetCustomLookAndFeel(Session session,
            ResetCustomLookAndFeelRequest request) throws IOException, InterruptedException {
        Map<String, String> query = switch (request.getScopeCase()) {
            case SPACE_KEY -> Map.of("spaceKey", requireId(request.getSpaceKey(), "space_key"));
            case SITE -> siteScope(request.getSite());
            case SCOPE_NOT_SET -> throw invalid("space_key or site is required");
        };
        session.client().delete("/rest/api/settings/lookandfeel/custom", query);
        return ResetCustomLookAndFeelResponse.getDefaultInstance();
    }

    /** No query: the look and feel route then works on the site's own settings. */
    private static Map<String, String> siteScope(boolean site) {
        if (!site) {
            throw invalid("site must be true when set");
        }
        return NO_QUERY;
    }

    /** A request time as an instant; INVALID_ARGUMENT when it is outside what an instant holds. */
    static Instant instant(Timestamp time, String field) {
        try {
            return Instant.ofEpochSecond(time.getSeconds(), time.getNanos());
        } catch (DateTimeException | ArithmeticException e) {
            throw invalid(field + " is not a valid time");
        }
    }

    /** A request time in milliseconds since the epoch; INVALID_ARGUMENT when it has none. */
    static long epochMillis(Timestamp time, String field) {
        try {
            return instant(time, field).toEpochMilli();
        } catch (ArithmeticException e) {
            throw invalid(field + " is not a valid time");
        }
    }

    static EnableAdminKeyResponse enableAdminKey(Session session, EnableAdminKeyRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        if (request.hasDurationInMinutes()) {
            body.put("durationInMinutes", request.getDurationInMinutes());
        }
        JsonNode node = session.client().post("/api/v2/admin-key", NO_QUERY, body);
        return EnableAdminKeyResponse.newBuilder()
                .setAdminKey(valid(PermissionMapper.toAdminKey(node))).build();
    }

    static DisableAdminKeyResponse disableAdminKey(Session session, DisableAdminKeyRequest request)
            throws IOException, InterruptedException {
        session.client().delete("/api/v2/admin-key", NO_QUERY);
        return DisableAdminKeyResponse.getDefaultInstance();
    }

    private static String appProperty(String key) {
        return "/api/v2/app/properties/" + URLEncoder.encode(requireId(key, "key"),
                StandardCharsets.UTF_8).replace("+", "%20");
    }
}
