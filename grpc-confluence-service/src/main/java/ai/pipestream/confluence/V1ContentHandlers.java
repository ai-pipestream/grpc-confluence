package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import tools.jackson.databind.JsonNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;

/** REST v1 routes on content and spaces: content states, space settings, the group picker, tasks, watches, templates, relations and user properties. */
final class V1ContentHandlers extends ConfluenceHandlers {

    V1ContentHandlers(Shared shared) {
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
            JsonNode node = session.client().get(ConfluenceWriter.statePath(request.getContentId()),
                    new Query().put("status", status).map());
            reply(observer, GetContentStateResponse.newBuilder()
                    .setAssignment(ConfluenceMapper.toContentStateAssignment(node)).build());
        });
    }

    void getAvailableContentStates(GetAvailableContentStatesRequest request,
            StreamObserver<GetAvailableContentStatesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get(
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

    void listCustomContentStates(ListCustomContentStatesRequest request,
            StreamObserver<ListCustomContentStatesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            for (JsonNode state : requireArray(session.client().get("/rest/api/content-states"),
                    "/rest/api/content-states")) {
                observer.onNext(ListCustomContentStatesResponse.newBuilder()
                        .setState(ConfluenceMapper.toContentState(state)).build());
            }
            observer.onCompleted();
        });
    }

    void listSpaceContentStates(ListSpaceContentStatesRequest request,
            StreamObserver<ListSpaceContentStatesResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceWriter.spacePath(request.getSpaceKey()) + "/state";
            for (JsonNode state : requireArray(session.client().get(path), path)) {
                observer.onNext(ListSpaceContentStatesResponse.newBuilder()
                        .setState(ConfluenceMapper.toContentState(state)).build());
            }
            observer.onCompleted();
        });
    }

    void getContentStateSettings(GetContentStateSettingsRequest request,
            StreamObserver<GetContentStateSettingsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get(
                    ConfluenceWriter.spacePath(request.getSpaceKey()) + "/state/settings");
            reply(observer, GetContentStateSettingsResponse.newBuilder()
                    .setSettings(ConfluenceMapper.toContentStateSettings(node)).build());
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
            walkV1(session, ConfluenceWriter.spacePath(request.getSpaceKey()) + "/state/content",
                    query.map(), request.getPageSize(), request.getMaxResults(), 25,
                    node -> observer.onNext(ListContentWithStateResponse.newBuilder()
                            .setContent(search.toContent(node)).build()), null);
            observer.onCompleted();
        });
    }

    void getSpaceSettings(GetSpaceSettingsRequest request,
            StreamObserver<GetSpaceSettingsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String key = request.getSpaceKey();
            JsonNode node = session.client().get(ConfluenceWriter.spacePath(key) + "/settings");
            reply(observer, GetSpaceSettingsResponse.newBuilder()
                    .setSettings(ConfluenceMapper.toSpaceSettings(node, key)).build());
        });
    }

    void searchGroups(SearchGroupsRequest request,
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

    void listLongRunningTasks(ListLongRunningTasksRequest request,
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

    void getAnonymousUser(GetAnonymousUserRequest request,
            StreamObserver<GetAnonymousUserResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/rest/api/user/anonymous", new Query()
                    .put("expand", request.getIncludeOperations() ? "operations" : null).map());
            reply(observer, GetAnonymousUserResponse.newBuilder()
                    .setUser(ConfluenceMapper.toAnonymousUser(node)).build());
        });
    }

    void getWatchStatus(GetWatchStatusRequest request,
            StreamObserver<GetWatchStatusResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = ConfluenceWriter.watchPath(request.getTarget());
            JsonNode node = session.client().get(path,
                    ConfluenceWriter.watcher(request.getAccountId()));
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
                    + ConfluenceWriter.pathId(request.getContentId(), "content_id")
                    + "/notification/child-created", Map.of(), request.getPageSize(),
                    request.getMaxResults(), 200,
                    node -> observer.onNext(ListContentWatchesResponse.newBuilder()
                            .setWatch(session.mapper().toContentWatch(node)).build()), null);
            observer.onCompleted();
        });
    }

    void listSpaceWatches(ListSpaceWatchesRequest request,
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
                            .setWatch(session.mapper().toSpaceWatch(node)).build()), null);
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
        return session.mapper().toContentTemplate(node);
    }

    void listRelationTargets(ListRelationTargetsRequest request,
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

    void listRelationSources(ListRelationSourcesRequest request,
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

    void getRelation(GetRelationRequest request,
            StreamObserver<GetRelationResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            RelationEntity source = request.getSource();
            RelationEntity target = request.getTarget();
            JsonNode node = session.client().get(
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
            relation.setData(session.mapper().toRelationData(node.path("relationData")));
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
            case RELATION_ENTITY_TYPE_USER -> party.setUser(session.mapper().toV1User(node));
            case RELATION_ENTITY_TYPE_CONTENT -> party.setContent(
                    new CqlSearch(session.client(), session.mapper()).toContent(node));
            case RELATION_ENTITY_TYPE_SPACE -> party.setSpace(session.mapper().toSpaceV1(node));
            case RELATION_ENTITY_TYPE_UNSPECIFIED, UNRECOGNIZED ->
                    throw invalid("the type of a relation's end is required");
        }
        return party.build();
    }

    void listUserPropertyKeys(ListUserPropertyKeysRequest request,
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

    void getUserProperty(GetUserPropertyRequest request,
            StreamObserver<GetUserPropertyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get(ConfluenceWriter.userPropertyPath(
                    request.getUserId(), request.getKey()));
            reply(observer, GetUserPropertyResponse.newBuilder()
                    .setProperty(ConfluenceMapper.toUserProperty(node)).build());
        });
    }
}
