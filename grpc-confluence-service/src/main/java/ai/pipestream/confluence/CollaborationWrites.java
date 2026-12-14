package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceHandlers.Session;
import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.util.Map;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.WriteRequests.NODES;
import static ai.pipestream.confluence.WriteRequests.id;
import static ai.pipestream.confluence.WriteRequests.lower;
import static ai.pipestream.confluence.WriteRequests.valid;

/** Writes to content states, watches and relations. */
final class CollaborationWrites {

    private CollaborationWrites() {
    }

    static SetContentStateResponse setContentState(Session session, SetContentStateRequest request)
            throws IOException, InterruptedException {
        String target = switch (request.getTarget()) {
            case CONTENT_STATE_TARGET_CURRENT -> "current";
            case CONTENT_STATE_TARGET_DRAFT -> "draft";
            default -> throw invalid("target must be CURRENT or DRAFT");
        };
        ObjectNode body = NODES.objectNode();
        switch (request.getStateCase()) {
            case STATE_ID -> body.put("id", request.getStateId());
            case NEW_STATE -> {
                body.put("name", requireId(request.getNewState().getName(), "new_state.name"));
                body.put("color", requireId(request.getNewState().getColor(), "new_state.color"));
            }
            case STATE_NOT_SET -> throw invalid("state_id or new_state is required");
        }
        JsonNode node = session.client().put(statePath(request.getContentId()),
                Map.of("status", target), body);
        return SetContentStateResponse.newBuilder()
                .setAssignment(CollaborationMapper.toContentStateAssignment(node)).build();
    }

    static RemoveContentStateResponse removeContentState(Session session,
            RemoveContentStateRequest request) throws IOException, InterruptedException {
        String target = switch (request.getTarget()) {
            case CONTENT_STATE_TARGET_CURRENT -> "current";
            case CONTENT_STATE_TARGET_DRAFT -> "draft";
            default -> throw invalid("target must be CURRENT or DRAFT");
        };
        JsonNode node = session.client().delete(statePath(request.getContentId()),
                Map.of("status", target));
        return RemoveContentStateResponse.newBuilder()
                .setAssignment(CollaborationMapper.toContentStateAssignment(node)).build();
    }

    /** The v1 content state route of a piece of content. */
    static String statePath(String contentId) {
        return "/rest/api/content/" + id(contentId, "content_id") + "/state";
    }

    static AddWatcherResponse addWatcher(Session session, AddWatcherRequest request)
            throws IOException, InterruptedException {
        session.client().sendUnchecked("POST", watchPath(request.getTarget()),
                watcher(request.getAccountId()));
        return AddWatcherResponse.getDefaultInstance();
    }

    static RemoveWatcherResponse removeWatcher(Session session, RemoveWatcherRequest request)
            throws IOException, InterruptedException {
        session.client().sendUnchecked("DELETE", watchPath(request.getTarget()),
                watcher(request.getAccountId()));
        return RemoveWatcherResponse.getDefaultInstance();
    }

    /** The v1 route of one user's watch on a piece of content, a label or a space. */
    static String watchPath(WatchTarget target) {
        return "/rest/api/user/watch/" + switch (target.getTargetCase()) {
            case CONTENT_ID -> "content/" + id(target.getContentId(), "target.content_id");
            case LABEL_NAME -> "label/" + id(target.getLabelName(), "target.label_name");
            case SPACE_KEY -> "space/" + id(target.getSpaceKey(), "target.space_key");
            case TARGET_NOT_SET -> throw invalid("target is required");
        };
    }

    /** The query that names the watching user; none for the caller. */
    static Map<String, String> watcher(String accountId) {
        return new Query().put("accountId", accountId).map();
    }

    static CreateRelationResponse createRelation(Session session, CreateRelationRequest request)
            throws IOException, InterruptedException {
        RelationEntity source = request.getSource();
        RelationEntity target = request.getTarget();
        JsonNode node = session.client().put(
                relationPath(request.getRelationName(), source, target),
                relationQuery(source, target).map(), null);
        return CreateRelationResponse.newBuilder().setRelation(valid(
                CollaborationHandlers.toRelation(session, node, source.getType(), target.getType())))
                .build();
    }

    static DeleteRelationResponse deleteRelation(Session session, DeleteRelationRequest request)
            throws IOException, InterruptedException {
        session.client().delete(relationPath(request.getRelationName(), request.getSource(),
                request.getTarget()), relationQuery(request.getSource(), request.getTarget()).map());
        return DeleteRelationResponse.getDefaultInstance();
    }

    /** The v1 route of one relation between a source and a target. */
    static String relationPath(String name, RelationEntity source, RelationEntity target) {
        return "/rest/api/relation/" + id(name, "relation_name")
                + "/from/" + relationType(source.getType(), "source.type")
                + "/" + id(source.getKey(), "source.key")
                + "/to/" + relationType(target.getType(), "target.type")
                + "/" + id(target.getKey(), "target.key");
    }

    /** The status and version query of a relation's two ends. */
    static Query relationQuery(RelationEntity source, RelationEntity target) {
        return new Query()
                .put("sourceStatus", relationStatus(source.getStatus(), "source.status"))
                .put("targetStatus", relationStatus(target.getStatus(), "target.status"))
                .put("sourceVersion", source.hasVersion() ? String.valueOf(source.getVersion()) : null)
                .put("targetVersion", target.hasVersion() ? String.valueOf(target.getVersion()) : null);
    }

    /** The content status of a relation's end as Confluence names it; {@code null} when unset. */
    static String relationStatus(ContentStatus status, String field) {
        return status == ContentStatus.CONTENT_STATUS_UNSPECIFIED ? null
                : lower(status, "CONTENT_STATUS_", field);
    }

    /** The entity type of a relation's end as Confluence names it. */
    static String relationType(RelationEntityType type, String field) {
        return lower(type, "RELATION_ENTITY_TYPE_", field);
    }
}
