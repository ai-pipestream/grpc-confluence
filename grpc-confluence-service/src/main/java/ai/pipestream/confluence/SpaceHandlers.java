package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.List;
import tools.jackson.databind.JsonNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;

/** Spaces, their properties and settings. */
final class SpaceHandlers extends ConfluenceHandlers {

    SpaceHandlers(Shared shared) {
        super(shared);
    }

    void streamSpaces(StreamSpacesRequest request,
            StreamObserver<StreamSpacesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = spacesQuery(session.config().pageSize(), request.getKeysList(), request.getIdsList(),
                    request.getType(), request.getStatus(), request.getLabelsList(),
                    request.getFavoritedBy(), request.getNotFavoritedBy(), request.getSort(),
                    request.getDescriptionFormat(), request.getIncludeIcon());
            int cap = request.getLimit();
            int[] sent = {0};
            walk(session, "/api/v2/spaces", query.map(), node -> {
                if (cap <= 0 || sent[0] < cap) {
                    observer.onNext(StreamSpacesResponse.newBuilder()
                            .setSpace(requireValid(session.mapper().toSpace(node))).build());
                    sent[0]++;
                }
            }, cap > 0 ? () -> sent[0] >= cap : () -> false);
            observer.onCompleted();
        });
    }

    /** {@code GET /spaces} query shared by StreamSpaces and the connector's Discover. */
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

    void getSpace(GetSpaceRequest request, StreamObserver<GetSpaceResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String id = request.getId();
            if (id.isBlank()) {
                String key = requireId(request.getKey(), "id or key");
                JsonNode found = session.client().getList("/api/v2/spaces",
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
            JsonNode node = session.client().get("/api/v2/spaces/" + id, query.map());
            reply(observer, GetSpaceResponse.newBuilder()
                    .setSpace(requireValid(session.mapper().toSpace(node))).build());
        });
    }

    void listSpaceProperties(ListSpacePropertiesRequest request,
            StreamObserver<ListSpacePropertiesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session).put("key", request.getKey());
            stream(session, "/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                    + "/properties", query, observer, node -> ListSpacePropertiesResponse.newBuilder()
                    .setProperty(requireValid(ContentMetadataMapper.toSpaceProperty(node))).build());
        });
    }

    void getSpaceSettings(GetSpaceSettingsRequest request,
            StreamObserver<GetSpaceSettingsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String key = request.getSpaceKey();
            JsonNode node = session.client().get(WriteRequests.spacePath(key) + "/settings");
            reply(observer, GetSpaceSettingsResponse.newBuilder()
                    .setSettings(ContentMetadataMapper.toSpaceSettings(node, key)).build());
        });
    }

    void getSpaceProperty(GetSpacePropertyRequest request,
            StreamObserver<GetSpacePropertyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/api/v2/spaces/" + requireId(request.getSpaceId(), "space_id")
                    + "/properties/" + requireId(request.getPropertyId(), "property_id"));
            reply(observer, GetSpacePropertyResponse.newBuilder()
                    .setProperty(requireValid(ContentMetadataMapper.toSpaceProperty(node))).build());
        });
    }
}
