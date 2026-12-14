package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;

/** Content states, watches, relations, likes, views and viewers. */
final class CollaborationHandlers extends ConfluenceHandlers {

    CollaborationHandlers(Shared shared) {
        super(shared);
    }

    void getContentState(GetContentStateRequest request,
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
            JsonNode node = session.client().get(CollaborationWrites.statePath(request.getContentId()),
                    new Query().put("status", status).map());
            reply(observer, GetContentStateResponse.newBuilder()
                    .setAssignment(CollaborationMapper.toContentStateAssignment(node)).build());
        });
    }

    void getAvailableContentStates(GetAvailableContentStatesRequest request,
            StreamObserver<GetAvailableContentStatesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get(
                    CollaborationWrites.statePath(request.getContentId()) + "/available");
            GetAvailableContentStatesResponse.Builder response =
                    GetAvailableContentStatesResponse.newBuilder();
            node.path("spaceContentStates").forEach(state ->
                    response.addSpaceContentStates(CollaborationMapper.toContentState(state)));
            node.path("customContentStates").forEach(state ->
                    response.addCustomContentStates(CollaborationMapper.toContentState(state)));
            reply(observer, response.build());
        });
    }

    void listCustomContentStates(ListCustomContentStatesRequest request,
            StreamObserver<ListCustomContentStatesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            for (JsonNode state : requireArray(session.client().get("/rest/api/content-states"),
                    "/rest/api/content-states")) {
                observer.onNext(ListCustomContentStatesResponse.newBuilder()
                        .setState(CollaborationMapper.toContentState(state)).build());
            }
            observer.onCompleted();
        });
    }

    void listSpaceContentStates(ListSpaceContentStatesRequest request,
            StreamObserver<ListSpaceContentStatesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = WriteRequests.spacePath(request.getSpaceKey()) + "/state";
            for (JsonNode state : requireArray(session.client().get(path), path)) {
                observer.onNext(ListSpaceContentStatesResponse.newBuilder()
                        .setState(CollaborationMapper.toContentState(state)).build());
            }
            observer.onCompleted();
        });
    }

    void getContentStateSettings(GetContentStateSettingsRequest request,
            StreamObserver<GetContentStateSettingsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get(
                    WriteRequests.spacePath(request.getSpaceKey()) + "/state/settings");
            reply(observer, GetContentStateSettingsResponse.newBuilder()
                    .setSettings(CollaborationMapper.toContentStateSettings(node)).build());
        });
    }

    void listContentWithState(ListContentWithStateRequest request,
            StreamObserver<ListContentWithStateResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            if (request.getStateId() < 0) {
                throw invalid("state_id must not be negative, got " + request.getStateId());
            }
            Query query = new Query().put("state-id", String.valueOf(request.getStateId()))
                    .put("expand", CqlSearch.contentExpand(request.getExpandList(),
                            request.getPageSize()));
            CqlSearch search = new CqlSearch(session.client(), session.mapper());
            walkV1(session, WriteRequests.spacePath(request.getSpaceKey()) + "/state/content",
                    query.map(), request.getPageSize(), request.getMaxResults(), 25,
                    node -> observer.onNext(ListContentWithStateResponse.newBuilder()
                            .setContent(search.toContent(node)).build()), null);
            observer.onCompleted();
        });
    }

    void getWatchStatus(GetWatchStatusRequest request,
            StreamObserver<GetWatchStatusResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = CollaborationWrites.watchPath(request.getTarget());
            JsonNode node = session.client().get(path,
                    CollaborationWrites.watcher(request.getAccountId()));
            if (!node.path("watching").isBoolean()) {
                throw ConfluenceClient.MalformedResponseException.missing(path, "watching", node);
            }
            reply(observer, GetWatchStatusResponse.newBuilder()
                    .setWatching(node.path("watching").booleanValue()).build());
        });
    }

    void listContentWatches(ListContentWatchesRequest request,
            StreamObserver<ListContentWatchesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            walkV1(session, "/rest/api/content/"
                    + WriteRequests.pathId(request.getContentId(), "content_id")
                    + "/notification/child-created", Map.of(), request.getPageSize(),
                    request.getMaxResults(), 200,
                    node -> observer.onNext(ListContentWatchesResponse.newBuilder()
                            .setWatch(CollaborationMapper.toContentWatch(node)).build()), null);
            observer.onCompleted();
        });
    }

    void listSpaceWatches(ListSpaceWatchesRequest request,
            StreamObserver<ListSpaceWatchesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = switch (request.getSpaceCase()) {
                case SPACE_KEY -> WriteRequests.spacePath(request.getSpaceKey()) + "/watch";
                case CONTENT_ID -> "/rest/api/content/"
                        + WriteRequests.pathId(request.getContentId(), "content_id")
                        + "/notification/created";
                case SPACE_NOT_SET -> throw invalid("space_key or content_id is required");
            };
            walkV1(session, path, Map.of(), request.getPageSize(), request.getMaxResults(), 200,
                    node -> observer.onNext(ListSpaceWatchesResponse.newBuilder()
                            .setWatch(CollaborationMapper.toSpaceWatch(node)).build()), null);
            observer.onCompleted();
        });
    }

    void listRelationTargets(ListRelationTargetsRequest request,
            StreamObserver<ListRelationTargetsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            RelationEntity source = request.getSource();
            String targetType = CollaborationWrites.relationType(request.getTargetType(), "target_type");
            String path = "/rest/api/relation/"
                    + WriteRequests.pathId(request.getRelationName(), "relation_name")
                    + "/from/" + CollaborationWrites.relationType(source.getType(), "source.type")
                    + "/" + WriteRequests.pathId(source.getKey(), "source.key")
                    + "/to/" + targetType;
            Query query = new Query()
                    .put("sourceStatus", CollaborationWrites.relationStatus(source.getStatus(),
                            "source.status"))
                    .put("sourceVersion", source.hasVersion() ? String.valueOf(source.getVersion()) : null)
                    .put("targetStatus", CollaborationWrites.relationStatus(request.getTargetStatus(),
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

    void listRelationSources(ListRelationSourcesRequest request,
            StreamObserver<ListRelationSourcesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            RelationEntity target = request.getTarget();
            String sourceType = CollaborationWrites.relationType(request.getSourceType(), "source_type");
            String path = "/rest/api/relation/"
                    + WriteRequests.pathId(request.getRelationName(), "relation_name")
                    + "/to/" + CollaborationWrites.relationType(target.getType(), "target.type")
                    + "/" + WriteRequests.pathId(target.getKey(), "target.key")
                    + "/from/" + sourceType;
            Query query = new Query()
                    .put("targetStatus", CollaborationWrites.relationStatus(target.getStatus(),
                            "target.status"))
                    .put("targetVersion", target.hasVersion() ? String.valueOf(target.getVersion()) : null)
                    .put("sourceStatus", CollaborationWrites.relationStatus(request.getSourceStatus(),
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

    void getRelation(GetRelationRequest request,
            StreamObserver<GetRelationResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            RelationEntity source = request.getSource();
            RelationEntity target = request.getTarget();
            JsonNode node = session.client().get(
                    CollaborationWrites.relationPath(request.getRelationName(), source, target),
                    CollaborationWrites.relationQuery(source, target)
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
            relation.setData(CollaborationMapper.toRelationData(node.path("relationData")));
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
            case RELATION_ENTITY_TYPE_USER -> party.setUser(PeopleMapper.toV1User(node));
            case RELATION_ENTITY_TYPE_CONTENT -> party.setContent(
                    new CqlSearch(session.client(), session.mapper()).toContent(node));
            case RELATION_ENTITY_TYPE_SPACE -> party.setSpace(session.mapper().toSpaceV1(node));
            case RELATION_ENTITY_TYPE_UNSPECIFIED, UNRECOGNIZED ->
                    throw invalid("the type of a relation's end is required");
        }
        return party.build();
    }

    void getContentViews(GetContentViewsRequest request,
            StreamObserver<GetContentViewsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = analytics(session, request.getContentId(), "views",
                    request.hasFromDate() ? request.getFromDate() : null);
            reply(observer, GetContentViewsResponse.newBuilder()
                    .setContentId(MapperSupport.scalar(node.path("id")))
                    .setCount(node.path("count").asLong(0L)).build());
        });
    }

    void getContentViewers(GetContentViewersRequest request,
            StreamObserver<GetContentViewersResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = analytics(session, request.getContentId(), "viewers",
                    request.hasFromDate() ? request.getFromDate() : null);
            reply(observer, GetContentViewersResponse.newBuilder()
                    .setContentId(MapperSupport.scalar(node.path("id")))
                    .setCount(node.path("count").asLong(0L)).build());
        });
    }

    /** One count of the analytics routes; a count that is no number fails the read. */
    private static JsonNode analytics(Session session, String contentId, String what,
            Timestamp from) throws IOException, InterruptedException {
        String path = "/rest/api/analytics/content/"
                + WriteRequests.pathId(contentId, "content_id") + "/" + what;
        JsonNode node = session.client().get(path, new Query().put("fromDate", from == null ? null
                : SiteWrites.instant(from, "from_date").toString()).map());
        if (!node.path("count").isNumber()) {
            throw ConfluenceClient.MalformedResponseException.missing(path, "count", node);
        }
        return node;
    }
    /** Content kinds with {@code /likes/users} and {@code /likes/count} routes. */
    private static final Set<ContentType> LIKEABLE = EnumSet.of(
            ContentType.CONTENT_TYPE_PAGE, ContentType.CONTENT_TYPE_BLOG_POST,
            ContentType.CONTENT_TYPE_FOOTER_COMMENT, ContentType.CONTENT_TYPE_INLINE_COMMENT);

    void listLikes(ListLikesRequest request, StreamObserver<ListLikesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceRoutes.contentPath(request.getContent(), LIKEABLE, "ListLikes")
                    + "/likes/users";
            stream(session, path, limit(session), observer, node -> ListLikesResponse.newBuilder()
                    .setLike(requireValid(CollaborationMapper.toLike(node))).build());
        });
    }

    void getLikeCount(GetLikeCountRequest request,
            StreamObserver<GetLikeCountResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceRoutes.contentPath(request.getContent(), LIKEABLE, "GetLikeCount")
                    + "/likes/count";
            JsonNode count = session.client().get(path).path("count");
            if (!count.isIntegralNumber()) {
                throw Status.INTERNAL.withDescription("GET " + path + " answered without an integer count")
                        .asRuntimeException();
            }
            reply(observer, GetLikeCountResponse.newBuilder().setCount(count.longValue()).build());
        });
    }
}
