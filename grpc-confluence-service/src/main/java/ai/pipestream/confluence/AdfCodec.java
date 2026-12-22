package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AdfDocument;
import ai.pipestream.confluence.v1.AdfMark;
import ai.pipestream.confluence.v1.AdfMarkType;
import ai.pipestream.confluence.v1.AdfNode;
import ai.pipestream.confluence.v1.AdfNodeType;
import ai.pipestream.confluence.v1.PropertyEntry;
import ai.pipestream.confluence.v1.PropertyValue;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.OneofDescriptor;
import com.google.protobuf.Message;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.io.Serial;

/**
 * Converts between the typed {@link AdfDocument} and Atlassian Document
 * Format JSON. A node type, mark type, attribute or member the model does
 * not name is kept in the {@code other_*} fields, both ways.
 */
final class AdfCodec {

    private static final JsonNodeFactory NODES = JsonNodeFactory.instance;
    /** Enums whose JSON values are lowerCamelCase. */
    private static final Set<String> CAMEL_ENUMS =
            Set.of("AdfNodeType", "AdfMarkType", "AdfAnnotationType");
    /** Enums whose JSON values are upper case. */
    private static final Set<String> UPPER_ENUMS = Set.of("AdfTaskState", "AdfMentionUserType");
    private static final Map<String, EnumNames> ENUMS = new ConcurrentHashMap<>();
    private static final OneofDescriptor NODE_ATTRS = AdfNode.getDescriptor().getOneofs().get(0);
    private static final OneofDescriptor MARK_ATTRS = AdfMark.getDescriptor().getOneofs().get(0);

    private AdfCodec() {
    }

    /** The JSON names of one enum's values, both ways. */
    private record EnumNames(Map<Integer, String> byNumber, Map<String, EnumValueDescriptor> byName) {
    }

    /** The values of the type enums that name no ADF type of their own. */
    private static final Set<EnumValueDescriptor> OTHER = Set.of(
            AdfNodeType.ADF_NODE_TYPE_OTHER.getValueDescriptor(), AdfMarkType.ADF_MARK_TYPE_OTHER.getValueDescriptor());

    /** The document cannot be converted. */
    static final class AdfException extends IllegalArgumentException {
        @Serial
        private static final long serialVersionUID = 1L;

        AdfException(String message) {
            super(message);
        }
    }

    /** Confluence answered an ADF body that is not an ADF document. */
    static final class UnreadableAdfException extends RuntimeException {
        @Serial
        private static final long serialVersionUID = 1L;

        UnreadableAdfException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    // ------------------------------------------------------------ to JSON --

    /**
     * The ADF JSON of a document.
     *
     * @param document the typed document
     * @return the {@code doc} node
     * @throws AdfException when the document is not valid ADF
     */
    static ObjectNode toJson(AdfDocument document) {
        ObjectNode doc = NODES.objectNode();
        doc.put("version", document.getVersion() == 0 ? 1 : document.getVersion());
        doc.put("type", "doc");
        ArrayNode content = doc.putArray("content");
        for (AdfNode node : document.getContentList()) {
            content.add(toJson(node));
        }
        putOthers(doc, document.getOtherMembersList(), "other_members");
        return doc;
    }

    private static ObjectNode toJson(AdfNode node) {
        ObjectNode json = NODES.objectNode();
        boolean other = node.getType() == AdfNodeType.ADF_NODE_TYPE_OTHER;
        json.put("type", typeName(AdfNodeType.getDescriptor(), node.getTypeValue(), other, node.getOtherType(),
                "node type"));
        if (node.getType() == AdfNodeType.ADF_NODE_TYPE_TEXT || other && !node.getText().isEmpty()) {
            json.put("text", node.getText());
        } else if (!node.getText().isEmpty()) {
            throw new AdfException("only a text node carries text, not " + json.get("type").asString());
        }
        putAttrs(json, node, NODE_ATTRS, AdfNodeType.getDescriptor().findValueByNumber(node.getTypeValue()),
                node.getOtherAttrsList());
        if (node.getContentCount() > 0) {
            ArrayNode content = json.putArray("content");
            for (AdfNode child : node.getContentList()) {
                content.add(toJson(child));
            }
        }
        if (node.getMarksCount() > 0) {
            ArrayNode marks = json.putArray("marks");
            for (AdfMark mark : node.getMarksList()) {
                marks.add(toJson(mark));
            }
        }
        putOthers(json, node.getOtherMembersList(), "other_members");
        return json;
    }

    private static ObjectNode toJson(AdfMark mark) {
        ObjectNode json = NODES.objectNode();
        json.put("type", typeName(AdfMarkType.getDescriptor(), mark.getTypeValue(),
                mark.getType() == AdfMarkType.ADF_MARK_TYPE_OTHER, mark.getOtherType(), "mark type"));
        putAttrs(json, mark, MARK_ATTRS, AdfMarkType.getDescriptor().findValueByNumber(mark.getTypeValue()),
                mark.getOtherAttrsList());
        putOthers(json, mark.getOtherMembersList(), "other_members");
        return json;
    }

    /** The wire value of a node or mark type: that of the enum value, or {@code otherType} for OTHER. */
    private static String typeName(EnumDescriptor type, int number, boolean other, String otherType, String field) {
        if (!other) {
            if (!otherType.isEmpty()) {
                throw new AdfException("other_type " + otherType + " is set on a " + field + " that is not OTHER");
            }
            return enumName(type, number, field);
        }
        if (otherType.isEmpty()) {
            throw new AdfException("other_type is required for " + field + " OTHER");
        }
        EnumValueDescriptor named = names(type).byName().get(otherType);
        if (named != null) {
            throw new AdfException("other_type " + otherType + " is " + named.getName());
        }
        return otherType;
    }

    /** Sets the {@code attrs} member of a node or mark from its attrs arm and its other attributes. */
    private static void putAttrs(ObjectNode json, Message owner, OneofDescriptor arms, EnumValueDescriptor type,
            List<PropertyEntry> others) {
        FieldDescriptor arm = owner.getOneofFieldDescriptor(arms);
        if (arm == null && others.isEmpty()) {
            return;
        }
        ObjectNode attrs = NODES.objectNode();
        if (arm != null) {
            requireArm(arm, type);
            Message typed = (Message) owner.getField(arm);
            Set<String> elsewhere = new HashSet<>();
            others.forEach(entry -> elsewhere.add(entry.getKey()));
            putFields(attrs, typed, elsewhere);
        }
        putOthers(attrs, others, "other_attrs");
        json.set("attrs", attrs);
    }

    /** Adds entries the model has no field for to an object that must not have them yet. */
    private static void putOthers(ObjectNode json, List<PropertyEntry> others, String field) {
        for (PropertyEntry entry : others) {
            if (json.has(entry.getKey())) {
                throw new AdfException(field + " repeats " + entry.getKey());
            }
            json.set(entry.getKey(), PropertyJson.toJson(entry.getValue(), field + " " + entry.getKey()));
        }
    }

    private static void requireArm(FieldDescriptor arm, EnumValueDescriptor type) {
        if (!arm.getName().equals(suffix(type).toLowerCase(Locale.ROOT))) {
            throw new AdfException("attrs " + arm.getName() + " do not belong to " + type.getName());
        }
    }

    private static ObjectNode attrsToJson(Message attrs) {
        ObjectNode json = NODES.objectNode();
        putFields(json, attrs, Set.of());
        return json;
    }

    /** Adds the set fields of an attrs message, except those whose value is given {@code elsewhere}. */
    private static void putFields(ObjectNode json, Message attrs, Set<String> elsewhere) {
        for (FieldDescriptor field : attrs.getDescriptorForType().getFields()) {
            if (elsewhere.contains(field.getJsonName())) {
                if (isSet(attrs, field)) {
                    throw new AdfException("other_attrs repeats " + field.getJsonName());
                }
                continue;
            }
            if (field.isRepeated()) {
                int count = attrs.getRepeatedFieldCount(field);
                if (count > 0) {
                    ArrayNode array = json.putArray(field.getJsonName());
                    for (int i = 0; i < count; i++) {
                        array.add(valueToJson(field, attrs.getRepeatedField(field, i)));
                    }
                }
            } else if (!field.hasPresence() || attrs.hasField(field)) {
                json.set(field.getJsonName(), valueToJson(field, attrs.getField(field)));
            }
        }
    }

    private static boolean isSet(Message attrs, FieldDescriptor field) {
        if (field.isRepeated()) {
            return attrs.getRepeatedFieldCount(field) > 0;
        }
        return field.hasPresence() ? attrs.hasField(field)
                : !attrs.getField(field).equals(field.getDefaultValue());
    }

    private static JsonNode valueToJson(FieldDescriptor field, Object value) {
        return switch (field.getJavaType()) {
            case STRING -> NODES.stringNode((String) value);
            case BOOLEAN -> NODES.booleanNode((Boolean) value);
            case INT -> NODES.numberNode((Integer) value);
            case DOUBLE -> {
                double number = (Double) value;
                if (!Double.isFinite(number)) {
                    throw new AdfException(field.getName() + " must be finite");
                }
                yield number == Math.rint(number) && Math.abs(number) < 1e15
                        ? NODES.numberNode((long) number) : NODES.numberNode(number);
            }
            case ENUM -> NODES.stringNode(enumName(field.getEnumType(),
                    ((EnumValueDescriptor) value).getNumber(), field.getName()));
            case MESSAGE -> value instanceof PropertyValue property
                    ? PropertyJson.toJson(property, field.getName())
                    : attrsToJson((Message) value);
            default -> throw new AdfException("unsupported attribute type of " + field.getName());
        };
    }

    // ---------------------------------------------------------- from JSON --

    /**
     * The typed form of an ADF JSON document.
     *
     * @param doc the {@code doc} node
     * @return the typed document
     * @throws AdfException when the JSON is not a document of nodes and marks that each name a type
     */
    static AdfDocument fromJson(JsonNode doc) {
        if (!doc.isObject() || !"doc".equals(doc.path("type").asString())) {
            throw new AdfException("an ADF document is an object of type doc");
        }
        AdfDocument.Builder document = AdfDocument.newBuilder()
                .setVersion(doc.path("version").asInt(1));
        for (Map.Entry<String, JsonNode> member : doc.properties()) {
            String name = member.getKey();
            JsonNode value = member.getValue();
            if (name.equals("content") && value.isArray()) {
                value.forEach(child -> document.addContent(nodeFromJson(child)));
            } else if (!name.equals("type") && !name.equals("version")) {
                document.addOtherMembers(entry(name, value));
            }
        }
        return document.build();
    }

    private static AdfNode nodeFromJson(JsonNode json) {
        AdfNode.Builder node = AdfNode.newBuilder();
        String wire = wireType(json, "node");
        EnumValueDescriptor type = names(AdfNodeType.getDescriptor()).byName().get(wire);
        if (type == null) {
            node.setType(AdfNodeType.ADF_NODE_TYPE_OTHER).setOtherType(wire);
        } else {
            node.setTypeValue(type.getNumber());
        }
        boolean text = type == null || node.getType() == AdfNodeType.ADF_NODE_TYPE_TEXT;
        for (Map.Entry<String, JsonNode> member : json.properties()) {
            String name = member.getKey();
            JsonNode value = member.getValue();
            if (name.equals("text") && text && value.isString()) {
                node.setText(value.stringValue());
            } else if (name.equals("content") && value.isArray()) {
                value.forEach(child -> node.addContent(nodeFromJson(child)));
            } else if (name.equals("marks") && value.isArray()) {
                value.forEach(mark -> node.addMarks(markFromJson(mark)));
            } else if (!name.equals("type")
                    && !(name.equals("attrs") && setAttrs(node, arm(node, type), value, node::addOtherAttrs))) {
                node.addOtherMembers(entry(name, value));
            }
        }
        return node.build();
    }

    private static AdfMark markFromJson(JsonNode json) {
        AdfMark.Builder mark = AdfMark.newBuilder();
        String wire = wireType(json, "mark");
        EnumValueDescriptor type = names(AdfMarkType.getDescriptor()).byName().get(wire);
        if (type == null) {
            mark.setType(AdfMarkType.ADF_MARK_TYPE_OTHER).setOtherType(wire);
        } else {
            mark.setTypeValue(type.getNumber());
        }
        for (Map.Entry<String, JsonNode> member : json.properties()) {
            String name = member.getKey();
            JsonNode value = member.getValue();
            if (!name.equals("type")
                    && !(name.equals("attrs") && setAttrs(mark, arm(mark, type), value, mark::addOtherAttrs))) {
                mark.addOtherMembers(entry(name, value));
            }
        }
        return mark.build();
    }

    /** The type a node or mark names. */
    private static String wireType(JsonNode json, String what) {
        String wire = json.path("type").isString() ? json.path("type").stringValue() : "";
        if (wire.isEmpty()) {
            throw new AdfException("an ADF " + what + " is an object that names its type");
        }
        return wire;
    }

    private static PropertyEntry entry(String name, JsonNode value) {
        return PropertyEntry.newBuilder().setKey(name).setValue(MapperSupport.toPropertyValue(value)).build();
    }

    /** The attrs field of a node or mark type; null when the type has none or is not known. */
    private static FieldDescriptor arm(Message.Builder owner, EnumValueDescriptor type) {
        if (type == null) {
            return null;
        }
        FieldDescriptor arm = owner.getDescriptorForType()
                .findFieldByName(suffix(type).toLowerCase(Locale.ROOT));
        return arm == null || arm.getContainingOneof() == null ? null : arm;
    }

    /**
     * Sets the attributes of a node or mark: those the fields of {@code arm}
     * hold there, the others through {@code others}.
     *
     * @return false when {@code attrs} is not an object, or an empty one of a type without attributes
     */
    private static boolean setAttrs(Message.Builder owner, FieldDescriptor arm, JsonNode attrs,
            Consumer<PropertyEntry> others) {
        if (!attrs.isObject() || arm == null && attrs.isEmpty()) {
            return false;
        }
        if (arm == null) {
            attrs.properties().forEach(member -> others.accept(entry(member.getKey(), member.getValue())));
            return true;
        }
        Message.Builder typed = owner.newBuilderForField(arm);
        Map<String, FieldDescriptor> fields = fields(arm.getMessageType());
        for (Map.Entry<String, JsonNode> member : attrs.properties()) {
            FieldDescriptor field = fields.get(member.getKey());
            try {
                if (field != null) {
                    setAttr(typed, field, member.getKey(), member.getValue());
                    continue;
                }
            } catch (AdfException e) {
                // The field cannot hold the value: it is kept as it is.
            }
            others.accept(entry(member.getKey(), member.getValue()));
        }
        owner.setField(arm, typed.build());
        return true;
    }

    private static Map<String, FieldDescriptor> fields(Descriptor type) {
        Map<String, FieldDescriptor> fields = new HashMap<>();
        type.getFields().forEach(field -> fields.put(field.getJsonName(), field));
        return fields;
    }

    /** Sets one attribute; a null of a field that holds no null leaves it unset. */
    private static void setAttr(Message.Builder attrs, FieldDescriptor field, String name, JsonNode value) {
        if (field.isRepeated()) {
            if (!value.isArray()) {
                throw new AdfException(name + " must be an array");
            }
            List<Object> items = new ArrayList<>();
            value.forEach(item -> items.add(valueFromJson(field, attrs, item)));
            attrs.setField(field, items);
        } else if (!value.isNull() || isPropertyValue(field)) {
            attrs.setField(field, valueFromJson(field, attrs, value));
        }
    }

    private static Message attrsFromJson(Descriptor type, Message.Builder builder, JsonNode json) {
        if (!json.isObject()) {
            throw new AdfException(type.getName() + " must be a JSON object");
        }
        Map<String, FieldDescriptor> fields = fields(type);
        for (Map.Entry<String, JsonNode> member : json.properties()) {
            FieldDescriptor field = fields.get(member.getKey());
            if (field == null) {
                throw new AdfException("unknown attribute " + member.getKey() + " of " + type.getName());
            }
            setAttr(builder, field, member.getKey(), member.getValue());
        }
        return builder.build();
    }

    private static boolean isPropertyValue(FieldDescriptor field) {
        return field.getJavaType() == FieldDescriptor.JavaType.MESSAGE
                && field.getMessageType() == PropertyValue.getDescriptor();
    }

    private static Object valueFromJson(FieldDescriptor field, Message.Builder owner, JsonNode value) {
        String name = field.getName();
        switch (field.getJavaType()) {
            case STRING:
                if (value.isString()) {
                    return value.stringValue();
                }
                break;
            case BOOLEAN:
                if (value.isBoolean()) {
                    return value.booleanValue();
                }
                break;
            case INT:
                if (value.isNumber() && value.doubleValue() == Math.rint(value.doubleValue())
                        && value.canConvertToInt()) {
                    return value.intValue();
                }
                break;
            case DOUBLE:
                if (value.isNumber()) {
                    return value.doubleValue();
                }
                break;
            case ENUM:
                if (value.isString()) {
                    return enumValue(field.getEnumType(), value.stringValue());
                }
                break;
            case MESSAGE:
                if (isPropertyValue(field)) {
                    return MapperSupport.toPropertyValue(value);
                }
                return attrsFromJson(field.getMessageType(), owner.newBuilderForField(field), value);
            default:
                break;
        }
        throw new AdfException("attribute " + name + " has the wrong JSON type");
    }

    // -------------------------------------------------------------- enums --

    private static String enumName(EnumDescriptor type, int number, String field) {
        String name = names(type).byNumber().get(number);
        if (name == null) {
            throw new AdfException(field + " is required");
        }
        return name;
    }

    private static EnumValueDescriptor enumValue(EnumDescriptor type, String name) {
        EnumValueDescriptor value = names(type).byName().get(name);
        if (value == null) {
            throw new AdfException("unknown " + type.getName() + " value " + name);
        }
        return value;
    }

    private static EnumNames names(EnumDescriptor type) {
        return ENUMS.computeIfAbsent(type.getFullName(), key -> {
            Map<Integer, String> byNumber = new HashMap<>();
            Map<String, EnumValueDescriptor> byName = new HashMap<>();
            for (EnumValueDescriptor value : type.getValues()) {
                if (value.getNumber() != 0 && !OTHER.contains(value)) {
                    String name = jsonName(type, suffix(value));
                    byNumber.put(value.getNumber(), name);
                    byName.put(name, value);
                }
            }
            return new EnumNames(byNumber, byName);
        });
    }

    /** The enum value name without its type prefix, such as {@code BLOCK_CARD}. */
    private static String suffix(EnumValueDescriptor value) {
        StringBuilder prefix = new StringBuilder();
        String type = value.getType().getName();
        for (int i = 0; i < type.length(); i++) {
            char c = type.charAt(i);
            if (i > 0 && Character.isUpperCase(c)) {
                prefix.append('_');
            }
            prefix.append(Character.toUpperCase(c));
        }
        prefix.append('_');
        String name = value.getName();
        return name.startsWith(prefix.toString()) ? name.substring(prefix.length()) : name;
    }

    private static String jsonName(EnumDescriptor type, String suffix) {
        if (UPPER_ENUMS.contains(type.getName())) {
            return suffix;
        }
        String lower = suffix.toLowerCase(Locale.ROOT);
        if (!CAMEL_ENUMS.contains(type.getName())) {
            return lower.replace('_', '-');
        }
        StringBuilder camel = new StringBuilder();
        boolean upper = false;
        for (int i = 0; i < lower.length(); i++) {
            char c = lower.charAt(i);
            if (c == '_') {
                upper = true;
            } else {
                camel.append(upper ? Character.toUpperCase(c) : c);
                upper = false;
            }
        }
        return camel.toString();
    }
}
