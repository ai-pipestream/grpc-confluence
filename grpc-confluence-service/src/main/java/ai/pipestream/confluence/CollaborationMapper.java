package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ContentState;
import ai.pipestream.confluence.v1.ContentStateAssignment;
import ai.pipestream.confluence.v1.ContentStateSettings;
import ai.pipestream.confluence.v1.ContentWatch;
import ai.pipestream.confluence.v1.RelationData;
import ai.pipestream.confluence.v1.SpaceWatch;
import ai.pipestream.confluence.v1.Like;
import tools.jackson.databind.JsonNode;

import static ai.pipestream.confluence.MapperSupport.hasText;
import static ai.pipestream.confluence.MapperSupport.scalar;
import static ai.pipestream.confluence.MapperSupport.text;
import static ai.pipestream.confluence.MapperSupport.timestamp;
import static ai.pipestream.confluence.PeopleMapper.toV1User;

/** Maps content states, watches, relations and likes. */
final class CollaborationMapper {

    private CollaborationMapper() {
    }

    /**
     * Maps one {@code Like} ({@code /{content-type}/{id}/likes/users} item).
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static Like toLike(JsonNode node) {
        return Like.newBuilder().setAccountId(text(node, "accountId")).build();
    }

    /**
     * Maps a v1 {@code ContentState}.
     *
     * @param node the API object
     * @return the content state
     */
    static ContentState toContentState(JsonNode node) {
        return ContentState.newBuilder().setId(node.path("id").asLong(0))
                .setName(text(node, "name")).setColor(text(node, "color")).build();
    }

    /**
     * Maps a v1 {@code ContentStateResponse}.
     *
     * @param node the API object
     * @return the state, unset when the content has none, and when it changed
     */
    static ContentStateAssignment toContentStateAssignment(JsonNode node) {
        ContentStateAssignment.Builder assignment = ContentStateAssignment.newBuilder()
                .setLastUpdated(scalar(node.path("lastUpdated")));
        if (node.path("contentState").isObject()) {
            assignment.setState(toContentState(node.path("contentState")));
        }
        return assignment.build();
    }

    /**
     * Maps a v1 {@code ContentStateSettings}.
     *
     * @param node the API object
     * @return the settings
     */
    static ContentStateSettings toContentStateSettings(JsonNode node) {
        ContentStateSettings.Builder settings = ContentStateSettings.newBuilder()
                .setContentStatesAllowed(node.path("contentStatesAllowed").asBoolean(false))
                .setCustomContentStatesAllowed(node.path("customContentStatesAllowed").asBoolean(false))
                .setSpaceContentStatesAllowed(node.path("spaceContentStatesAllowed").asBoolean(false));
        node.path("spaceContentStates").forEach(state ->
                settings.addSpaceContentStates(toContentState(state)));
        return settings.build();
    }

    /**
     * Maps a v1 {@code Watch}.
     *
     * @param node the API object
     * @return the watch on a piece of content
     */
    static ContentWatch toContentWatch(JsonNode node) {
        ContentWatch.Builder watch = ContentWatch.newBuilder().setType(text(node, "type"))
                .setContentId(scalar(node.path("contentId")));
        if (node.path("watcher").isObject()) {
            watch.setWatcher(toV1User(node.path("watcher")));
        }
        return watch.build();
    }

    /**
     * Maps a v1 {@code SpaceWatch}.
     *
     * @param node the API object
     * @return the watch on a space
     */
    static SpaceWatch toSpaceWatch(JsonNode node) {
        SpaceWatch.Builder watch = SpaceWatch.newBuilder().setType(text(node, "type"))
                .setSpaceKey(text(node, "spaceKey")).setLabelName(text(node, "labelName"))
                .setPrefix(text(node, "prefix"));
        if (node.path("watcher").isObject()) {
            watch.setWatcher(toV1User(node.path("watcher")));
        }
        return watch.build();
    }

    /**
     * Maps a v1 {@code RelationData}.
     *
     * @param node the API object
     * @return who made the relation and when
     */
    static RelationData toRelationData(JsonNode node) {
        RelationData.Builder data = RelationData.newBuilder();
        if (node.path("createdBy").isObject()) {
            data.setCreatedBy(toV1User(node.path("createdBy")));
        }
        if (hasText(node, "createdDate")) {
            data.setCreatedAt(timestamp(text(node, "createdDate")));
        }
        return data.build();
    }
}
