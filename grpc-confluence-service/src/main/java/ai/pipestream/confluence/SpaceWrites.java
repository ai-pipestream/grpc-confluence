package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceHandlers.Session;
import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
import java.io.IOException;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.WriteRequests.NODES;
import static ai.pipestream.confluence.WriteRequests.NO_QUERY;
import static ai.pipestream.confluence.WriteRequests.id;
import static ai.pipestream.confluence.WriteRequests.labelPrefix;
import static ai.pipestream.confluence.WriteRequests.lower;
import static ai.pipestream.confluence.WriteRequests.property;
import static ai.pipestream.confluence.WriteRequests.put;
import static ai.pipestream.confluence.WriteRequests.roleAssignments;
import static ai.pipestream.confluence.WriteRequests.spacePath;
import static ai.pipestream.confluence.WriteRequests.valid;
import static ai.pipestream.confluence.WriteRequests.version;

/** Writes to spaces: create, update, delete, settings, labels, properties and themes. */
final class SpaceWrites {

    private SpaceWrites() {
    }

    static CreateSpaceResponse createSpace(Session session, CreateSpaceRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.put("name", request.getName());
        put(body, "key", request.getKey());
        put(body, "alias", request.getAlias());
        if (!request.getDescription().isEmpty()) {
            body.putObject("description").put("value", request.getDescription())
                    .put("representation", "plain");
        }
        if (request.getRoleAssignmentsCount() > 0) {
            body.set("roleAssignments", roleAssignments(request.getRoleAssignmentsList()));
        }
        if (request.hasCopySpaceAccessConfiguration()) {
            body.put("copySpaceAccessConfiguration", request.getCopySpaceAccessConfiguration());
        }
        if (request.getCreatePrivateSpace()) {
            body.put("createPrivateSpace", true);
        }
        put(body, "templateKey", request.getTemplateKey());
        JsonNode node = session.client().post("/api/v2/spaces", NO_QUERY, body);
        return CreateSpaceResponse.newBuilder().setSpace(valid(session.mapper().toSpace(node)))
                .build();
    }

    static DeleteSpaceResponse deleteSpace(Session session, DeleteSpaceRequest request)
            throws IOException, InterruptedException {
        JsonNode node = session.client().delete("/rest/api/space/" + id(request.getKey(), "key"),
                NO_QUERY);
        return DeleteSpaceResponse.newBuilder().setTaskId(node.path("id").asString("")).build();
    }

    static CreateSpacePropertyResponse createSpaceProperty(Session session,
            CreateSpacePropertyRequest request) throws IOException, InterruptedException {
        ObjectNode body = property(request.getKey(), request.getCustomKey(), request.getValue());
        JsonNode node = session.client().post(
                "/api/v2/spaces/" + id(request.getSpaceId(), "space_id") + "/properties", NO_QUERY, body);
        return CreateSpacePropertyResponse.newBuilder()
                .setProperty(valid(ContentMetadataMapper.toSpaceProperty(node))).build();
    }

    static UpdateSpacePropertyResponse updateSpaceProperty(Session session,
            UpdateSpacePropertyRequest request) throws IOException, InterruptedException {
        ObjectNode body = property(request.getKey(), request.getCustomKey(), request.getValue());
        body.set("version", version(request.getExpectedVersion(), request.getVersionMessage()));
        JsonNode node = session.client().put(
                "/api/v2/spaces/" + id(request.getSpaceId(), "space_id") + "/properties/"
                        + id(request.getPropertyId(), "property_id"), NO_QUERY, body);
        return UpdateSpacePropertyResponse.newBuilder()
                .setProperty(valid(ContentMetadataMapper.toSpaceProperty(node))).build();
    }

    static DeleteSpacePropertyResponse deleteSpaceProperty(Session session,
            DeleteSpacePropertyRequest request) throws IOException, InterruptedException {
        session.client().delete(
                "/api/v2/spaces/" + id(request.getSpaceId(), "space_id") + "/properties/"
                        + id(request.getPropertyId(), "property_id"), NO_QUERY);
        return DeleteSpacePropertyResponse.getDefaultInstance();
    }

    static UpdateSpaceResponse updateSpace(Session session, UpdateSpaceRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        if (request.hasName()) {
            body.put("name", requireId(request.getName(), "name"));
        }
        if (request.hasDescription()) {
            body.putObject("description").putObject("plain")
                    .put("value", request.getDescription()).put("representation", "plain");
        }
        if (request.hasHomepageId() && request.getHomepageId().isEmpty()) {
            body.putNull("homepage");
        } else if (request.hasHomepageId()) {
            body.putObject("homepage").put("id", id(request.getHomepageId(), "homepage_id"));
        }
        if (request.getType() != SpaceType.SPACE_TYPE_UNSPECIFIED) {
            body.put("type", lower(request.getType(), "SPACE_TYPE_", "type"));
        }
        if (request.getStatus() != SpaceStatus.SPACE_STATUS_UNSPECIFIED) {
            body.put("status", lower(request.getStatus(), "SPACE_STATUS_", "status"));
        }
        if (body.isEmpty()) {
            throw invalid("UpdateSpace needs name, description, homepage_id, type or status");
        }
        JsonNode node = session.client().put(spacePath(request.getSpaceKey()), NO_QUERY, body);
        return UpdateSpaceResponse.newBuilder().setSpace(valid(session.mapper().toSpaceV1(node)))
                .build();
    }

    static UpdateSpaceSettingsResponse updateSpaceSettings(Session session,
            UpdateSpaceSettingsRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        if (request.hasRouteOverrideEnabled()) {
            body.put("routeOverrideEnabled", request.getRouteOverrideEnabled());
        }
        if (request.getContentMode() != SpaceContentMode.SPACE_CONTENT_MODE_UNSPECIFIED) {
            body.put("contentMode", lower(request.getContentMode(), "SPACE_CONTENT_MODE_",
                    "content_mode"));
        }
        if (body.isEmpty()) {
            throw invalid("UpdateSpaceSettings needs route_override_enabled or content_mode");
        }
        String key = request.getSpaceKey();
        JsonNode node = session.client().put(spacePath(key) + "/settings", NO_QUERY, body);
        return UpdateSpaceSettingsResponse.newBuilder()
                .setSettings(ContentMetadataMapper.toSpaceSettings(node, key)).build();
    }

    static AddSpaceLabelsResponse addSpaceLabels(Session session, AddSpaceLabelsRequest request)
            throws IOException, InterruptedException {
        if (request.getLabelsCount() == 0) {
            throw invalid("labels is required");
        }
        ArrayNode body = NODES.arrayNode();
        for (LabelInput label : request.getLabelsList()) {
            body.addObject().put("prefix", labelPrefix(label.getPrefix()))
                    .put("name", requireId(label.getName(), "name"));
        }
        JsonNode node = session.client().post(spacePath(request.getSpaceKey()) + "/label",
                NO_QUERY, body);
        AddSpaceLabelsResponse.Builder response = AddSpaceLabelsResponse.newBuilder();
        node.path("results").forEach(label ->
                response.addLabels(valid(ContentMetadataMapper.toLabel(label))));
        return response.build();
    }

    static RemoveSpaceLabelResponse removeSpaceLabel(Session session,
            RemoveSpaceLabelRequest request) throws IOException, InterruptedException {
        session.client().delete(spacePath(request.getSpaceKey()) + "/label", new Query()
                .put("name", requireId(request.getName(), "name"))
                .put("prefix", request.getPrefix() == LabelPrefix.LABEL_PREFIX_UNSPECIFIED ? null
                        : lower(request.getPrefix(), "LABEL_PREFIX_", "prefix")).map());
        return RemoveSpaceLabelResponse.getDefaultInstance();
    }

    static SetSpaceThemeResponse setSpaceTheme(Session session, SetSpaceThemeRequest request)
            throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.put("themeKey", requireId(request.getThemeKey(), "theme_key"));
        JsonNode node = session.client().put(spacePath(request.getSpaceKey()) + "/theme",
                NO_QUERY, body);
        return SetSpaceThemeResponse.newBuilder().setTheme(ConfluenceSiteMapper.toTheme(node))
                .build();
    }

    static ResetSpaceThemeResponse resetSpaceTheme(Session session, ResetSpaceThemeRequest request)
            throws IOException, InterruptedException {
        session.client().delete(spacePath(request.getSpaceKey()) + "/theme", NO_QUERY);
        return ResetSpaceThemeResponse.getDefaultInstance();
    }
}
