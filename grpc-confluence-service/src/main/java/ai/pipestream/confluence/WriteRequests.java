package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;
import com.google.protobuf.Message;
import com.google.protobuf.ProtocolMessageEnum;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.ConfluenceRoutes.values;

/** Request JSON, paths and wire values shared by the write classes. */
final class WriteRequests {

    private WriteRequests() {
    }

    static final JsonNodeFactory NODES = JsonNodeFactory.instance;
    static final ConfluenceValidator VALIDATOR = ConfluenceValidator.create();
    static final Map<String, String> NO_QUERY = Map.of();

    static final Set<String> CURRENT_OR_DRAFT = values("current", "draft");
    static final Set<String> CURRENT = values("current");
    /** Body formats pages, blog posts and comments accept. */
    static final Set<ContentBody.FormatCase> TEXT_BODY = EnumSet.of(
            ContentBody.FormatCase.ADF, ContentBody.FormatCase.STORAGE, ContentBody.FormatCase.WIKI);

    /** The prefix of a label to add as Confluence names it; unset is global. */
    static String labelPrefix(LabelPrefix prefix) {
        return prefix == LabelPrefix.LABEL_PREFIX_UNSPECIFIED ? "global"
                : lower(prefix, "LABEL_PREFIX_", "prefix");
    }

    /** The v1 attachment upload route of a piece of content. */
    static String attachmentUploadPath(String contentId) {
        return "/rest/api/content/" + id(contentId, "content_id") + "/child/attachment";
    }

    /** The {@code value} and {@code representation} of a body a conversion takes. */
    static ObjectNode conversionSource(BodyConversionInput input, String field) {
        return switch (input.getSourceCase()) {
            case BODY -> {
                ObjectNode holder = NODES.objectNode();
                putBody(holder, input.getBody(),
                        EnumSet.of(ContentBody.FormatCase.ADF, ContentBody.FormatCase.STORAGE),
                        "a body conversion");
                if (!holder.has("body")) {
                    throw invalid(field + ".body is required");
                }
                yield (ObjectNode) holder.get("body");
            }
            case EDITOR -> NODES.objectNode().put("representation", "editor")
                    .put("value", input.getEditor());
            case SOURCE_NOT_SET -> throw invalid(field + " needs body or editor");
        };
    }

    /** The v1 route of a space. */
    static String spacePath(String spaceKey) {
        return "/rest/api/space/" + id(spaceKey, "space_key");
    }

    /** A path id: required, and a single path segment. */
    static String pathId(String id, String field) {
        return id(id, field);
    }

    /** A path id: required, and a single path segment. */
    static String id(String id, String field) {
        if (requireId(id, field).indexOf('/') >= 0) {
            throw invalid(field + " must not contain '/'");
        }
        return id;
    }

    /** Sets a string member unless the value is empty. */
    static void put(ObjectNode object, String name, String value) {
        if (value != null && !value.isEmpty()) {
            object.put(name, value);
        }
    }

    /** Sets the {@code body} member when the request carries a body. */
    static void putBody(ObjectNode object, ContentBody body,
            Set<ContentBody.FormatCase> accepted, String route) {
        ContentBody.FormatCase format = body.getFormatCase();
        if (format == ContentBody.FormatCase.FORMAT_NOT_SET) {
            return;
        }
        if (!accepted.contains(format)) {
            throw invalid(route + " does not accept a " + format + " body; accepted: " + accepted);
        }
        ObjectNode json = object.putObject("body");
        switch (format) {
            case ADF -> json.put("representation", "atlas_doc_format")
                    .put("value", ConfluenceClient.writeJson(AdfCodec.toJson(body.getAdf())));
            case STORAGE -> json.put("representation", "storage")
                    .put("value", body.getStorage().getValue());
            case WIKI -> json.put("representation", "wiki").put("value", body.getWiki().getValue());
            case RAW -> json.put("representation", "raw").put("value", body.getRaw().getValue());
            case FORMAT_NOT_SET -> throw invalid("body is required");
        }
    }

    /** The {@code version} member of an update: the expected version plus one. */
    static ObjectNode version(int expectedVersion, String message) {
        if (expectedVersion < 0) {
            throw invalid("expected_version must not be negative");
        }
        ObjectNode version = NODES.objectNode();
        version.put("number", Math.addExact(expectedVersion, 1));
        put(version, "message", message);
        return version;
    }

    /** A status wire value, defaulting to {@code current}. */
    static String status(ContentStatus status, Set<String> allowed, String route) {
        String wire = optionalStatus(status, allowed, route);
        return wire == null ? "current" : wire;
    }

    /** A status wire value, or {@code null} when the request names none. */
    static String optionalStatus(ContentStatus status, Set<String> allowed, String route) {
        if (status == ContentStatus.CONTENT_STATUS_UNSPECIFIED) {
            return null;
        }
        if (status == ContentStatus.UNRECOGNIZED) {
            throw invalid("unknown status");
        }
        return ConfluenceRoutes.status(status.getValueDescriptor().getName(), "CONTENT_STATUS_",
                allowed, route);
    }

    static ObjectNode property(PropertyKey key, String customKey, PropertyValue value) {
        ObjectNode body = NODES.objectNode();
        body.put("key", propertyKey(key, customKey));
        body.set("value", PropertyJson.toJson(value, "value"));
        return body;
    }

    /** The API key string of a typed property key. */
    static String propertyKey(PropertyKey key, String customKey) {
        return switch (key) {
            case PROPERTY_KEY_EDITOR -> "editor";
            case PROPERTY_KEY_CONTENT_APPEARANCE_PUBLISHED -> "content-appearance-published";
            case PROPERTY_KEY_CONTENT_APPEARANCE_DRAFT -> "content-appearance-draft";
            case PROPERTY_KEY_CUSTOM -> requireId(customKey, "custom_key");
            case PROPERTY_KEY_UNSPECIFIED, UNRECOGNIZED -> throw invalid("key is required");
        };
    }

    static ArrayNode roleAssignments(List<SpaceRoleAssignment> assignments) {
        ArrayNode array = NODES.arrayNode();
        for (SpaceRoleAssignment assignment : assignments) {
            ObjectNode entry = array.addObject();
            entry.putObject("principal")
                    .put("principalType", upper(assignment.getPrincipal().getPrincipalType(),
                            "PRINCIPAL_TYPE_", "principal.principal_type"))
                    .put("principalId", requireId(assignment.getPrincipal().getPrincipalId(),
                            "principal.principal_id"));
            put(entry, "roleId", assignment.getRoleId());
        }
        return array;
    }

    static <T extends Message> T valid(T message) {
        VALIDATOR.requireValid(message);
        return message;
    }

    /** The enum name without its prefix; INVALID_ARGUMENT when the value is unset or unknown. */
    static String upper(ProtocolMessageEnum value, String prefix, String field) {
        if (value.toString().equals("UNRECOGNIZED") || value.getNumber() == 0) {
            throw invalid(field + " is required");
        }
        return value.getValueDescriptor().getName().substring(prefix.length());
    }

    static String lower(ProtocolMessageEnum value, String prefix, String field) {
        return upper(value, prefix, field).toLowerCase(Locale.ROOT);
    }
}
