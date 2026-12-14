package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.SpaceSettings;
import ai.pipestream.confluence.v1.SpaceContentMode;
import ai.pipestream.confluence.v1.SpaceEditorSettings;
import ai.pipestream.confluence.v1.DetailedVersion;
import ai.pipestream.confluence.v1.AppProperty;
import ai.pipestream.confluence.v1.Ancestor;
import ai.pipestream.confluence.v1.AncestorType;
import ai.pipestream.confluence.v1.Body;
import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.ContentProperty;
import ai.pipestream.confluence.v1.ContentTreeEntry;
import ai.pipestream.confluence.v1.ContentType;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.OnlyArchivedAndCurrentContentStatus;
import ai.pipestream.confluence.v1.Operation;
import ai.pipestream.confluence.v1.PropertyKey;
import ai.pipestream.confluence.v1.PropertyValue;
import ai.pipestream.confluence.v1.ResolvedContentType;
import ai.pipestream.confluence.v1.SpaceProperty;
import ai.pipestream.confluence.v1.SpacePropertyVersion;
import ai.pipestream.confluence.v1.LongRunningTask;
import ai.pipestream.confluence.v1.LongRunningTaskDetails;
import ai.pipestream.confluence.v1.LongRunningTaskMessage;
import ai.pipestream.confluence.v1.Task;
import ai.pipestream.confluence.v1.TaskStatus;
import ai.pipestream.confluence.v1.Version;
import ai.pipestream.confluence.v1.VersionedEntity;
import tools.jackson.databind.JsonNode;
import com.google.protobuf.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static ai.pipestream.confluence.MapperSupport.setBody;
import static ai.pipestream.confluence.MapperSupport.setTimestamp;
import static ai.pipestream.confluence.MapperSupport.setVersion;
import static ai.pipestream.confluence.MapperSupport.text;
import static ai.pipestream.confluence.MapperSupport.timestamp;
import static ai.pipestream.confluence.MapperSupport.toBodyType;
import static ai.pipestream.confluence.MapperSupport.toOperation;
import static ai.pipestream.confluence.MapperSupport.toPropertyValue;
import static ai.pipestream.confluence.MapperSupport.wireEnum;

/**
 * Maps what hangs on content and spaces: labels, inline tasks, properties, versions, operations,
 * tree entries and ancestors, resolved content types, long-running tasks, app properties and space
 * settings.
 */
final class ContentMetadataMapper {

    private ContentMetadataMapper() {
    }

    /**
     * Maps a REST v2 {@code Label} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static Label toLabel(JsonNode node) {
        return Label.newBuilder()
                .setId(text(node, "id"))
                .setName(text(node, "name"))
                .setPrefix(text(node, "prefix"))
                .build();
    }

    /**
     * Maps a REST v2 {@code Task} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static Task toTask(JsonNode node) {
        Task.Builder b = Task.newBuilder()
                .setId(text(node, "id"))
                .setLocalId(text(node, "localId"))
                .setSpaceId(text(node, "spaceId"))
                .setPageId(text(node, "pageId"))
                .setBlogPostId(text(node, "blogPostId"))
                .setStatus(wireEnum(TaskStatus.class, "TASK_STATUS_", text(node, "status"),
                        TaskStatus.TASK_STATUS_UNSPECIFIED))
                .setCreatedBy(text(node, "createdBy"))
                .setAssignedTo(text(node, "assignedTo"))
                .setCompletedBy(text(node, "completedBy"));
        JsonNode body = node.path("body");
        if (body.isObject()) {
            Body.Builder bb = Body.newBuilder();
            JsonNode view = body.path("view");
            if (view.isObject()) {
                bb.setView(toBodyType(view, BodyFormat.BODY_FORMAT_RENDERED_XHTML));
            }
            JsonNode storage = body.path("storage");
            if (storage.isObject()) {
                bb.setStorage(toBodyType(storage, BodyFormat.BODY_FORMAT_STORAGE_XHTML));
            }
            JsonNode adf = body.path("atlas_doc_format");
            if (adf.isObject()) {
                bb.setAtlasDocFormat(toBodyType(adf, BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT));
            }
            b.setBody(bb.build());
        }
        setTimestamp(node, "createdAt", b::setCreatedAt);
        setTimestamp(node, "updatedAt", b::setUpdatedAt);
        setTimestamp(node, "dueAt", b::setDueAt);
        setTimestamp(node, "completedAt", b::setCompletedAt);
        return b.build();
    }

    /**
     * Maps a REST v2 {@code ContentProperty} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static ContentProperty toContentProperty(JsonNode node) {
        ContentProperty.Builder b = ContentProperty.newBuilder()
                .setId(text(node, "id"));
        applyPropertyKey(node, b::setKey, b::setCustomKey);
        setPropertyValue(node, b::setValue);
        setVersion(node, b::setVersion);
        return b.build();
    }

    /**
     * Maps a REST v2 {@code SpaceProperty} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static SpaceProperty toSpaceProperty(JsonNode node) {
        SpaceProperty.Builder b = SpaceProperty.newBuilder()
                .setId(text(node, "id"))
                .setCreatedBy(text(node, "createdBy"));
        applyPropertyKey(node, b::setKey, b::setCustomKey);
        setPropertyValue(node, b::setValue);
        setTimestamp(node, "createdAt", b::setCreatedAt);
        JsonNode version = node.path("version");
        if (version.isObject()) {
            SpacePropertyVersion.Builder vb = SpacePropertyVersion.newBuilder()
                    .setCreatedBy(text(version, "createdBy"))
                    .setMessage(text(version, "message"))
                    .setNumber(version.path("number").isIntegralNumber()
                            ? version.path("number").intValue() : 0);
            Timestamp at = timestamp(text(version, "createdAt"));
            if (at != null) {
                vb.setCreatedAt(at);
            }
            b.setVersion(vb.build());
        }
        return b.build();
    }

    /** The well-known keys map by name; anything else is CUSTOM plus the raw key. */
    static void applyPropertyKey(JsonNode node,
            java.util.function.Consumer<PropertyKey> keySetter,
            java.util.function.Consumer<String> customKeySetter) {
        String key = text(node, "key");
        switch (key) {
            case "editor" -> keySetter.accept(PropertyKey.PROPERTY_KEY_EDITOR);
            case "content-appearance-published" ->
                    keySetter.accept(PropertyKey.PROPERTY_KEY_CONTENT_APPEARANCE_PUBLISHED);
            case "content-appearance-draft" ->
                    keySetter.accept(PropertyKey.PROPERTY_KEY_CONTENT_APPEARANCE_DRAFT);
            case "" -> keySetter.accept(PropertyKey.PROPERTY_KEY_UNSPECIFIED);
            default -> {
                keySetter.accept(PropertyKey.PROPERTY_KEY_CUSTOM);
                customKeySetter.accept(key);
            }
        }
    }

    /**
     * Sets the property's {@code value} member as a typed {@link PropertyValue}
     * tree (see {@link #toPropertyValue(JsonNode)}). A missing member leaves
     * the value unset; an explicit JSON {@code null} becomes
     * {@code null_value}.
     *
     * @param node the property object
     * @param valueSetter receives the mapped value
     */
    static void setPropertyValue(JsonNode node,
            java.util.function.Consumer<PropertyValue> valueSetter) {
        JsonNode value = node.path("value");
        if (value.isMissingNode()) {
            return;
        }
        valueSetter.accept(toPropertyValue(value));
    }

    /**
     * Maps a REST v2 {@code Version} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static Version toVersion(JsonNode node) {
        Version.Builder b = Version.newBuilder()
                .setMessage(text(node, "message"))
                .setNumber(node.path("number").isIntegralNumber()
                        ? node.path("number").intValue() : 0)
                .setMinorEdit(node.path("minorEdit").asBoolean(false))
                .setAuthorId(text(node, "authorId"));
        setTimestamp(node, "createdAt", b::setCreatedAt);
        // Version-history entries name their snapshot after the content kind.
        for (String kind : VERSIONED_ENTITY_KEYS) {
            JsonNode entity = node.path(kind);
            if (entity.isObject()) {
                VersionedEntity.Builder eb = VersionedEntity.newBuilder()
                        .setTitle(text(entity, "title"))
                        .setId(text(entity, "id"));
                setBody(entity, eb::setBody);
                b.setEntity(eb);
                break;
            }
        }
        return b.build();
    }

    /** The snapshot key of each version-history shape (PageVersion, BlogPostVersion, ...). */
    private static final List<String> VERSIONED_ENTITY_KEYS =
            List.of("page", "blogpost", "attachment", "custom", "comment");

    /**
     * Maps a direct-children, descendants or custom-content child entry.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static ContentTreeEntry toTreeEntry(JsonNode node) {
        ContentTreeEntry.Builder b = ContentTreeEntry.newBuilder()
                .setId(text(node, "id"))
                .setStatus(wireEnum(OnlyArchivedAndCurrentContentStatus.class,
                        "ONLY_ARCHIVED_AND_CURRENT_CONTENT_STATUS_", text(node, "status"),
                        OnlyArchivedAndCurrentContentStatus.ONLY_ARCHIVED_AND_CURRENT_CONTENT_STATUS_UNSPECIFIED))
                .setTitle(text(node, "title"))
                .setType(text(node, "type"))
                .setSpaceId(text(node, "spaceId"))
                .setParentId(text(node, "parentId"));
        if (node.path("depth").isIntegralNumber()) {
            b.setDepth(node.path("depth").intValue());
        }
        if (node.path("childPosition").isIntegralNumber()) {
            b.setChildPosition(node.path("childPosition").intValue());
        }
        return b.build();
    }

    /**
     * Maps an ancestor entry.
     *
     * @param node the API object
     * @return the proto
     */
    static Ancestor toAncestor(JsonNode node) {
        return Ancestor.newBuilder()
                .setId(text(node, "id"))
                .setType(wireEnum(AncestorType.class, "ANCESTOR_TYPE_", text(node, "type"),
                        AncestorType.ANCESTOR_TYPE_UNSPECIFIED))
                .build();
    }

    /**
     * Maps a v1 long task status.
     *
     * @param node the long task JSON
     * @return the task
     */
    static LongRunningTask toLongRunningTask(JsonNode node) {
        LongRunningTask.Builder task = LongRunningTask.newBuilder()
                .setId(text(node, "id"))
                .setNameKey(text(node.path("name"), "key"))
                .setElapsedTimeMs(node.path("elapsedTime").asLong(0))
                .setPercentageComplete(node.path("percentageComplete").asInt(0))
                .setFinished(node.path("finished").asBoolean(false))
                .setSuccessful(node.path("successful").asBoolean(false))
                .setStatus(text(node, "status"))
                .setAri(text(node, "ari"));
        textArgs(node.path("name").path("args")).forEach(task::addNameArgs);
        node.path("messages").forEach(message -> {
            task.addMessages(taskMessage(message));
            task.addMessageDetails(taskMessageDetails(message));
        });
        node.path("errors").forEach(error -> {
            task.addErrors(taskMessage(error));
            task.addErrorDetails(taskMessageDetails(error));
        });
        JsonNode details = node.path("additionalDetails");
        if (details.isObject()) {
            task.setAdditionalDetails(LongRunningTaskDetails.newBuilder()
                    .setDestinationId(text(details, "destinationId"))
                    .setDestinationUrl(text(details, "destinationUrl"))
                    .setTotalPageNeedToCopy(details.path("totalPageNeedToCopy").asInt(0)));
        }
        return task.build();
    }

    private static String taskMessage(JsonNode message) {
        return message.isString() ? message.asString() : text(message, "translation");
    }

    private static LongRunningTaskMessage taskMessageDetails(JsonNode message) {
        return LongRunningTaskMessage.newBuilder().setTranslation(taskMessage(message))
                .addAllArgs(textArgs(message.path("args"))).build();
    }

    /** The string items of a message argument list. */
    private static List<String> textArgs(JsonNode args) {
        List<String> texts = new ArrayList<>();
        args.forEach(arg -> {
            if (arg.isString()) {
                texts.add(arg.asString());
            }
        });
        return texts;
    }

    /**
     * Maps the {@code POST /content/convert-ids-to-types} response: one entry
     * per key of {@code results}. Built-in kinds become {@link ContentType};
     * any other value is a custom content type and lands in
     * {@code custom_type} verbatim.
     *
     * @param node the API object
     * @return the entries, in API order
     */
    static List<ResolvedContentType> toResolvedContentTypes(JsonNode node) {
        List<ResolvedContentType> out = new ArrayList<>();
        for (Map.Entry<String, JsonNode> entry : node.path("results").properties()) {
            String wire = entry.getValue().asString("");
            if (wire.isEmpty()) {
                continue;
            }
            ContentType type = contentType(wire);
            ResolvedContentType.Builder b = ResolvedContentType.newBuilder()
                    .setId(entry.getKey())
                    .setType(type);
            if (type == ContentType.CONTENT_TYPE_UNSPECIFIED) {
                b.setCustomType(wire);
            }
            out.add(b.build());
        }
        return out;
    }

    /**
     * The built-in content-type strings of the v2 API (singular, as
     * {@code convert-ids-to-types} returns them) to {@link ContentType};
     * anything else is {@code UNSPECIFIED}.
     *
     * @param wire the API string, or {@code null}
     * @return the matching kind, {@code UNSPECIFIED} for custom content types
     */
    static ContentType contentType(String wire) {
        return ContentKind.ofWire(wire).map(ContentKind::type).orElse(ContentType.CONTENT_TYPE_UNSPECIFIED);
    }

    /**
     * Maps a {@code DetailedVersion} ({@code /{content-type}/{id}/versions/{n}}).
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static DetailedVersion toDetailedVersion(JsonNode node) {
        DetailedVersion.Builder b = DetailedVersion.newBuilder()
                .setNumber(node.path("number").isIntegralNumber() ? node.path("number").intValue() : 0)
                .setAuthorId(text(node, "authorId"))
                .setMessage(text(node, "message"))
                .setMinorEdit(node.path("minorEdit").asBoolean(false))
                .setContentTypeModified(node.path("contentTypeModified").asBoolean(false));
        setTimestamp(node, "createdAt", b::setCreatedAt);
        node.path("collaborators").forEach(collaborator -> {
            if (collaborator.isString()) {
                b.addCollaborators(collaborator.asString());
            }
        });
        if (node.path("prevVersion").isIntegralNumber()) {
            b.setPrevVersion(node.path("prevVersion").intValue());
        }
        if (node.path("nextVersion").isIntegralNumber()) {
            b.setNextVersion(node.path("nextVersion").intValue());
        }
        return b.build();
    }

    /**
     * Maps the operations of a {@code PermittedOperationsResponse}
     * ({@code /{content-type}/{id}/operations}).
     *
     * @param node the API object
     * @return the operations, in API order
     */
    static List<Operation> toOperations(JsonNode node) {
        List<Operation> operations = new java.util.ArrayList<>();
        node.path("operations").forEach(operation -> operations.add(toOperation(operation)));
        return operations;
    }

    /**
     * Maps one Forge app property ({@code /app/properties} item or single read).
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static AppProperty toAppProperty(JsonNode node) {
        AppProperty.Builder b = AppProperty.newBuilder();
        applyPropertyKey(node, b::setKey, b::setCustomKey);
        setPropertyValue(node, b::setValue);
        return b.build();
    }

    /**
     * Maps one {@code /{content-type}/{id}/versions} entry: the version
     * fields plus its entity snapshot, which the API nests under the
     * content kind's key ({@code page}, {@code blogpost}, {@code attachment},
     * {@code comment} or {@code custom}).
     *
     * @param node the API object
     * @return the proto with {@code entity} set when the API sent a snapshot
     */
    static Version toVersionEntry(JsonNode node) {
        Version.Builder b = toVersion(node).toBuilder();
        for (String key : List.of("page", "blogpost", "attachment", "comment", "custom")) {
            JsonNode snapshot = node.path(key);
            if (snapshot.isObject()) {
                ai.pipestream.confluence.v1.VersionedEntity.Builder entity =
                        ai.pipestream.confluence.v1.VersionedEntity.newBuilder()
                                .setId(text(snapshot, "id"))
                                .setTitle(text(snapshot, "title"));
                setBody(snapshot, entity::setBody);
                b.setEntity(entity.build());
                break;
            }
        }
        return b.build();
    }

    /**
     * Maps a v1 {@code SpaceSettings}.
     *
     * @param node the API object
     * @param spaceKey the key the settings were asked for, used when the answer names none
     * @return the settings
     */
    static SpaceSettings toSpaceSettings(JsonNode node, String spaceKey) {
        SpaceSettings.Builder settings = SpaceSettings.newBuilder()
                .setSpaceKey(text(node, "spaceKey").isEmpty() ? spaceKey : text(node, "spaceKey"))
                .setRouteOverrideEnabled(node.path("routeOverrideEnabled").asBoolean(false))
                .setContentMode(wireEnum(SpaceContentMode.class, "SPACE_CONTENT_MODE_",
                        text(node, "contentMode"), SpaceContentMode.SPACE_CONTENT_MODE_UNSPECIFIED));
        JsonNode editor = node.path("editor");
        if (editor.isObject()) {
            settings.setEditor(SpaceEditorSettings.newBuilder().setPage(text(editor, "page"))
                    .setBlogPost(text(editor, "blogpost"))
                    .setDefaultEditor(text(editor, "default")));
        }
        return settings.build();
    }

    /**
     * Maps a v1 {@code Version}.
     *
     * @param node the API object
     * @return the version; the neighbouring version numbers stay unset
     */
    static DetailedVersion toV1Version(JsonNode node) {
        DetailedVersion.Builder version = DetailedVersion.newBuilder()
                .setNumber(node.path("number").asInt(0))
                .setAuthorId(text(node.path("by"), "accountId"))
                .setMessage(text(node, "message"))
                .setMinorEdit(node.path("minorEdit").asBoolean(false))
                .setContentTypeModified(node.path("contentTypeModified").asBoolean(false));
        Timestamp when = timestamp(text(node, "when"));
        if (when != null) {
            version.setCreatedAt(when);
        }
        node.path("collaborators").path("users").forEach(user -> {
            if (!text(user, "accountId").isEmpty()) {
                version.addCollaborators(text(user, "accountId"));
            }
        });
        return version.build();
    }
}
