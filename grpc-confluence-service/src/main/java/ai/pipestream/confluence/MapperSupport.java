package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AdfDocument;
import ai.pipestream.confluence.v1.Body;
import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.BodyType;
import ai.pipestream.confluence.v1.Operation;
import ai.pipestream.confluence.v1.PropertyEntry;
import ai.pipestream.confluence.v1.PropertyList;
import ai.pipestream.confluence.v1.PropertyNull;
import ai.pipestream.confluence.v1.PropertyObject;
import ai.pipestream.confluence.v1.PropertyValue;
import ai.pipestream.confluence.v1.Version;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import com.google.protobuf.Timestamp;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import static ai.pipestream.confluence.ContentMetadataMapper.toVersion;

/**
 * JSON field readers, timestamps, bodies, wire enums and property values shared by the mappers.
 */
final class MapperSupport {

    private MapperSupport() {
    }

    static Operation toOperation(JsonNode node) {
        return Operation.newBuilder()
                .setOperation(text(node, "operation"))
                .setTargetType(text(node, "targetType"))
                .build();
    }

    /** camelCase wire values ({@code aiSummary}, {@code userProfile}) to snake_case. */
    static String snake(String wire) {
        if (wire == null) {
            return "";
        }
        StringBuilder out = new StringBuilder(wire.length() + 4);
        for (int i = 0; i < wire.length(); i++) {
            char c = wire.charAt(i);
            if (Character.isUpperCase(c) && i > 0) {
                out.append('_');
            }
            out.append(Character.toLowerCase(c));
        }
        return out.toString();
    }

    /** The members of a REST {@code body} object that {@link Body} has a slot for. */
    static final Set<String> BODY_SLOTS = Set.of("storage",
            "atlas_doc_format", "view", "raw", "export_view", "anonymous_export_view",
            "styled_view", "editor");

    /**
     * The members of {@code node.body} that hold a body and have no slot in
     * {@link Body}: what {@link #setBody} would leave out of the mapped
     * entity. A read that returns one entity checks this and fails rather
     * than answer with part of the body missing.
     *
     * @param node a REST entity
     * @return the member names, in answer order; empty when every body lands in a slot
     */
    static List<String> bodyKeysWithoutSlot(JsonNode node) {
        List<String> unknown = new ArrayList<>();
        for (Map.Entry<String, JsonNode> member : node.path("body").properties()) {
            if (!member.getValue().isNull() && !BODY_SLOTS.contains(member.getKey())) {
                unknown.add(member.getKey());
            }
        }
        return unknown;
    }

    /**
     * Body slots: one per member of the REST {@code body} object (see
     * {@link #BODY_SLOTS}). Representation string wins over the slot default.
     */
    static void setBody(JsonNode node, Consumer<Body> bodySetter) {
        JsonNode body = node.path("body");
        if (!body.isObject()) {
            return;
        }
        Body.Builder b = Body.newBuilder();
        JsonNode storage = body.path("storage");
        if (storage.isObject()) {
            b.setStorage(toBodyType(storage, BodyFormat.BODY_FORMAT_STORAGE_XHTML));
        }
        JsonNode adf = body.path("atlas_doc_format");
        if (adf.isObject()) {
            b.setAtlasDocFormat(adfDocument(adf.path("value")));
        }
        JsonNode view = body.path("view");
        if (view.isObject()) {
            b.setView(toBodyType(view, BodyFormat.BODY_FORMAT_RENDERED_XHTML));
        }
        JsonNode raw = body.path("raw");
        if (raw.isObject()) {
            b.setRaw(toBodyType(raw, BodyFormat.BODY_FORMAT_RAW));
        }
        JsonNode export = body.path("export_view");
        if (export.isObject()) {
            b.setExportView(toBodyType(export, BodyFormat.BODY_FORMAT_EXPORT_XHTML));
        }
        JsonNode anonymousExport = body.path("anonymous_export_view");
        if (anonymousExport.isObject()) {
            b.setAnonymousExportView(toBodyType(anonymousExport,
                    BodyFormat.BODY_FORMAT_ANONYMOUS_EXPORT_XHTML));
        }
        JsonNode styled = body.path("styled_view");
        if (styled.isObject()) {
            b.setStyledView(toBodyType(styled, BodyFormat.BODY_FORMAT_STYLED_XHTML));
        }
        JsonNode editor = body.path("editor");
        if (editor.isObject()) {
            b.setEditor(toBodyType(editor, BodyFormat.BODY_FORMAT_EDITOR));
        }
        bodySetter.accept(b.build());
    }

    /**
     * An ADF document Confluence answered: its JSON text, or the document itself.
     *
     * @param value the {@code value} of an {@code atlas_doc_format} body, or a rich text document
     * @return the typed document; empty when the value is missing or empty
     * @throws AdfCodec.UnreadableAdfException when the value is not ADF the typed model holds
     */
    static AdfDocument adfDocument(JsonNode value) {
        if (value.isMissingNode() || value.isNull() || value.isString() && value.asString().isEmpty()) {
            return AdfDocument.getDefaultInstance();
        }
        try {
            return AdfCodec.fromJson(value.isString() ? ConfluenceClient.responseJson().readTree(value.asString())
                    : value);
        } catch (JacksonException | AdfCodec.AdfException e) {
            throw new AdfCodec.UnreadableAdfException("Confluence answered an ADF body this connector cannot read: "
                    + e.getMessage(), e);
        }
    }

    static BodyType toBodyType(JsonNode node, BodyFormat slotDefault) {
        String representation = text(node, "representation");
        BodyFormat format = representation.isEmpty() ? slotDefault : bodyFormat(representation);
        return BodyType.newBuilder()
                .setFormat(format)
                .setValue(text(node, "value"))
                .build();
    }

    /**
     * The API's representation strings to the BodyFormat enum; unknown maps to UNSPECIFIED.
     *
     * @param representation the API {@code representation} string, or {@code null}
     * @return the matching {@link BodyFormat}; unknown values are {@code UNSPECIFIED}
     */
    static BodyFormat bodyFormat(String representation) {
        return switch (representation == null ? ""
                : representation.trim().toLowerCase(Locale.ROOT)) {
            case "storage" -> BodyFormat.BODY_FORMAT_STORAGE_XHTML;
            case "atlas_doc_format" -> BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT;
            case "view" -> BodyFormat.BODY_FORMAT_RENDERED_XHTML;
            case "export_view" -> BodyFormat.BODY_FORMAT_EXPORT_XHTML;
            case "anonymous_export_view" -> BodyFormat.BODY_FORMAT_ANONYMOUS_EXPORT_XHTML;
            case "styled_view" -> BodyFormat.BODY_FORMAT_STYLED_XHTML;
            case "editor" -> BodyFormat.BODY_FORMAT_EDITOR;
            case "wiki" -> BodyFormat.BODY_FORMAT_WIKI;
            case "raw" -> BodyFormat.BODY_FORMAT_RAW;
            case "plain" -> BodyFormat.BODY_FORMAT_PLAIN_TEXT;
            default -> BodyFormat.BODY_FORMAT_UNSPECIFIED;
        };
    }

    static void setVersion(JsonNode node, Consumer<Version> versionSetter) {
        JsonNode version = node.path("version");
        if (version.isObject()) {
            versionSetter.accept(toVersion(version));
        }
    }

    static void setTimestamp(JsonNode node, String field,
            Consumer<Timestamp> setter) {
        Timestamp at = timestamp(text(node, field));
        if (at != null) {
            setter.accept(at);
        }
    }

    /**
     * RFC3339 / ISO-8601 to Timestamp. Tolerant of offset forms
     * ({@code +00:00} as well as {@code Z}); blank or unparseable input
     * yields null so the field stays unset.
     *
     * @param rfc3339 an RFC3339 / ISO-8601 timestamp, or blank
     * @return the proto timestamp, or {@code null} when input is blank or unparseable
     */
    static Timestamp timestamp(String rfc3339) {
        if (rfc3339 == null || rfc3339.isBlank()) {
            return null;
        }
        String trimmed = rfc3339.trim();
        Instant instant;
        try {
            instant = Instant.parse(trimmed);
        } catch (DateTimeParseException e) {
            try {
                instant = OffsetDateTime.parse(trimmed).toInstant();
            } catch (DateTimeParseException e2) {
                return null;
            }
        }
        return Timestamp.newBuilder()
                .setSeconds(instant.getEpochSecond())
                .setNanos(instant.getNano())
                .build();
    }

    /** Generic enum mapping: wire value uppercased, '-' to '_', prefixed; unknown yields the fallback. */
    static <E extends Enum<E>> E wireEnum(Class<E> type, String prefix, String wire, E fallback) {
        if (wire == null || wire.isBlank()) {
            return fallback;
        }
        String name = prefix + wire.trim().replace('-', '_').toUpperCase(Locale.ROOT);
        try {
            return Enum.valueOf(type, name);
        } catch (IllegalArgumentException e) {
            return fallback;
        }
    }

    /**
     * Converts one Jackson node, recursively, into the typed
     * {@link PropertyValue} tree, field by field and without any JSON or
     * {@code Struct} round-trip. Integer tokens that fit in int64 stay
     * {@code integer_value}; larger ones keep their exact decimal digits in
     * {@code big_integer_value}, so nothing is rounded through a double.
     * Fractional or exponent numbers become {@code double_value} when the
     * double's shortest decimal form equals the exact value, and otherwise
     * {@code decimal_value} with the exact {@link BigDecimal#toString()}
     * text; that choice needs the {@link ConfluenceClient} parser, which
     * reads floats as {@link BigDecimal}s (a tree whose floats are already
     * doubles maps them to {@code double_value} as parsed). Object
     * members keep source order, and duplicate keys (when the parser
     * retains them) stay separate entries.
     *
     * @param node the JSON value; {@code null} or missing maps to {@code null_value}
     * @return the typed value
     */
    static PropertyValue toPropertyValue(JsonNode node) {
        PropertyValue.Builder b = PropertyValue.newBuilder();
        if (node == null || node.isNull() || node.isMissingNode()) {
            return b.setNullValue(PropertyNull.getDefaultInstance()).build();
        }
        if (node.isString()) {
            return b.setStringValue(node.stringValue()).build();
        }
        if (node.isBoolean()) {
            return b.setBoolValue(node.booleanValue()).build();
        }
        if (node.isIntegralNumber()) {
            if (node.canConvertToLong()) {
                return b.setIntegerValue(node.longValue()).build();
            }
            return b.setBigIntegerValue(node.bigIntegerValue().toString()).build();
        }
        if (node.isBigDecimal()) {
            BigDecimal exact = node.decimalValue();
            double approx = exact.doubleValue();
            if (Double.isFinite(approx) && new BigDecimal(Double.toString(approx)).compareTo(exact) == 0) {
                return b.setDoubleValue(approx).build();
            }
            return b.setDecimalValue(exact.toString()).build();
        }
        if (node.isNumber()) {
            return b.setDoubleValue(node.doubleValue()).build();
        }
        if (node.isArray()) {
            PropertyList.Builder list = PropertyList.newBuilder();
            for (JsonNode item : node) {
                list.addValues(toPropertyValue(item));
            }
            return b.setListValue(list).build();
        }
        if (node.isObject()) {
            PropertyObject.Builder object = PropertyObject.newBuilder();
            for (Map.Entry<String, JsonNode> field : node.properties()) {
                object.addEntries(PropertyEntry.newBuilder()
                        .setKey(field.getKey())
                        .setValue(toPropertyValue(field.getValue())));
            }
            return b.setObjectValue(object).build();
        }
        // Binary, POJO and other non-JSON node kinds never come from a parsed
        // response; keep their text rather than dropping them.
        return b.setStringValue(node.asString()).build();
    }

    static boolean hasText(JsonNode node, String field) {
        JsonNode value = node.path(field);
        return value.isString() && !value.asString().isEmpty();
    }

    static String text(JsonNode node, String field) {
        JsonNode value = node.path(field);
        return value.isString() ? value.asString() : "";
    }

    /** A v1 id or number field as text: a JSON string or number; empty otherwise. */
    static String scalar(JsonNode node) {
        return node.isString() || node.isNumber() ? node.asString() : "";
    }
}
