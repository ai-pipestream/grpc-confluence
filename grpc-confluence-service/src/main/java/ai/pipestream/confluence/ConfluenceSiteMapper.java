package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

import java.util.function.Consumer;

/**
 * Maps the REST v1 audit, theme, look and feel, system info, body conversion
 * and macro answers to their protos, and look and feel settings back to JSON.
 */
final class ConfluenceSiteMapper {

    private static final JsonNodeFactory NODES = JsonNodeFactory.instance;

    private ConfluenceSiteMapper() {
    }

    // ======================================================================
    // AUDIT
    // ======================================================================

    /** A v1 {@code AuditRecord}. */
    static AuditRecord toAuditRecord(ConfluenceMapper mapper, JsonNode node) {
        AuditRecord.Builder record = AuditRecord.newBuilder()
                .setRemoteAddress(text(node, "remoteAddress"))
                .setSummary(text(node, "summary"))
                .setDescription(text(node, "description"))
                .setCategory(text(node, "category"))
                .setSysAdmin(node.path("sysAdmin").asBoolean(false))
                .setSuperAdmin(node.path("superAdmin").asBoolean(false));
        if (node.path("author").isObject()) {
            record.setAuthor(PeopleMapper.toV1User(node.path("author")));
        }
        if (node.path("creationDate").isNumber()) {
            record.setCreatedAt(millis(node.path("creationDate").asLong()));
        }
        if (node.path("affectedObject").isObject()) {
            record.setAffectedObject(toAffectedObject(node.path("affectedObject")));
        }
        node.path("changedValues").forEach(value -> record.addChangedValues(
                AuditChangedValue.newBuilder().setName(text(value, "name"))
                        .setOldValue(text(value, "oldValue"))
                        .setHiddenOldValue(text(value, "hiddenOldValue"))
                        .setNewValue(text(value, "newValue"))
                        .setHiddenNewValue(text(value, "hiddenNewValue"))));
        node.path("associatedObjects").forEach(object ->
                record.addAssociatedObjects(toAffectedObject(object)));
        return record.build();
    }

    private static AuditAffectedObject toAffectedObject(JsonNode node) {
        return AuditAffectedObject.newBuilder().setName(text(node, "name"))
                .setObjectType(text(node, "objectType")).build();
    }

    /** A v1 {@code RetentionPeriod}. */
    static AuditRetentionPeriod toRetentionPeriod(JsonNode node) {
        return AuditRetentionPeriod.newBuilder().setNumber(node.path("number").asInt(0))
                .setUnits(MapperSupport.wireEnum(AuditTimeUnit.class, "AUDIT_TIME_UNIT_",
                        text(node, "units"), AuditTimeUnit.AUDIT_TIME_UNIT_UNSPECIFIED)).build();
    }

    /** A point in time from milliseconds since the epoch. */
    static Timestamp millis(long epochMillis) {
        return Timestamp.newBuilder().setSeconds(Math.floorDiv(epochMillis, 1000L))
                .setNanos((int) Math.floorMod(epochMillis, 1000L) * 1_000_000).build();
    }

    // ======================================================================
    // THEMES, LOOK AND FEEL, SYSTEM INFO
    // ======================================================================

    /** A v1 {@code Theme}. */
    static Theme toTheme(JsonNode node) {
        Theme.Builder theme = Theme.newBuilder().setThemeKey(text(node, "themeKey"))
                .setName(text(node, "name")).setDescription(text(node, "description"));
        if (node.path("icon").isObject()) {
            theme.setIcon(PeopleMapper.toIcon(node.path("icon")));
        }
        return theme.build();
    }

    /** A v1 {@code SystemInfoEntity}. */
    static SystemInfo toSystemInfo(JsonNode node) {
        return SystemInfo.newBuilder().setCloudId(text(node, "cloudId"))
                .setCommitHash(text(node, "commitHash")).setBaseUrl(text(node, "baseUrl"))
                .setFallbackBaseUrl(text(node, "fallbackBaseUrl")).setEdition(text(node, "edition"))
                .setSiteTitle(text(node, "siteTitle")).setDefaultLocale(text(node, "defaultLocale"))
                .setDefaultTimeZone(text(node, "defaultTimeZone"))
                .setMicrosPerimeter(text(node, "microsPerimeter")).build();
    }

    /** A v1 {@code LookAndFeelSettings}. */
    static LookAndFeelSettings toLookAndFeelSettings(JsonNode node) {
        LookAndFeelSettings.Builder settings = LookAndFeelSettings.newBuilder()
                .setSelected(toLookAndFeelType(text(node, "selected")));
        if (node.path("global").isObject()) {
            settings.setGlobal(toLookAndFeel(node.path("global")));
        }
        if (node.path("theme").isObject()) {
            settings.setTheme(toLookAndFeel(node.path("theme")));
        }
        if (node.path("custom").isObject()) {
            settings.setCustom(toLookAndFeel(node.path("custom")));
        }
        return settings.build();
    }

    /** A look and feel selection as Confluence names it. */
    static LookAndFeelType toLookAndFeelType(String wire) {
        return MapperSupport.wireEnum(LookAndFeelType.class, "LOOK_AND_FEEL_TYPE_", wire,
                LookAndFeelType.LOOK_AND_FEEL_TYPE_UNSPECIFIED);
    }

    /** A v1 {@code LookAndFeel}. */
    static LookAndFeel toLookAndFeel(JsonNode node) {
        LookAndFeel.Builder look = LookAndFeel.newBuilder();
        object(node, "headings", n -> look.setHeadings(toColor(n)));
        object(node, "links", n -> look.setLinks(toColor(n)));
        object(node, "menus", n -> look.setMenus(MenusLookAndFeel.newBuilder()
                .setHoverOrFocusBackgroundColor(text(n.path("hoverOrFocus"), "backgroundColor"))
                .setColor(text(n, "color"))));
        object(node, "header", n -> look.setHeader(toHeader(n)));
        object(node, "horizontalHeader", n -> look.setHorizontalHeader(toHeader(n)));
        object(node, "content", n -> {
            ContentLookAndFeel.Builder content = ContentLookAndFeel.newBuilder();
            object(n, "screen", area -> content.setScreen(toArea(area)));
            object(n, "container", area -> content.setContainer(toArea(area)));
            object(n, "header", area -> content.setHeader(toArea(area)));
            object(n, "body", area -> content.setBody(toArea(area)));
            look.setContent(content);
        });
        object(node, "bordersAndDividers", n -> look.setBordersAndDividers(toColor(n)));
        return look.build();
    }

    private static LookAndFeelColor toColor(JsonNode node) {
        return LookAndFeelColor.newBuilder().setColor(text(node, "color")).build();
    }

    private static LookAndFeelColors toColors(JsonNode node) {
        return LookAndFeelColors.newBuilder().setBackgroundColor(text(node, "backgroundColor"))
                .setColor(text(node, "color")).build();
    }

    private static HeaderLookAndFeel toHeader(JsonNode node) {
        HeaderLookAndFeel.Builder header = HeaderLookAndFeel.newBuilder()
                .setBackgroundColor(text(node, "backgroundColor"));
        object(node, "button", n -> header.setButton(toColors(n)));
        object(node, "primaryNavigation", n -> header.setPrimaryNavigation(toNavigation(n)));
        object(node, "secondaryNavigation", n -> header.setSecondaryNavigation(toNavigation(n)));
        object(node, "search", n -> header.setSearch(toColors(n)));
        return header.build();
    }

    private static NavigationLookAndFeel toNavigation(JsonNode node) {
        NavigationLookAndFeel.Builder navigation = NavigationLookAndFeel.newBuilder();
        string(node, "color", navigation::setColor);
        string(node, "highlightColor", navigation::setHighlightColor);
        object(node, "hoverOrFocus", n -> navigation.setHoverOrFocus(toColors(n)));
        return navigation.build();
    }

    private static ContentAreaLookAndFeel toArea(JsonNode node) {
        ContentAreaLookAndFeel.Builder area = ContentAreaLookAndFeel.newBuilder()
                .setBackground(text(node, "background"));
        string(node, "backgroundAttachment", area::setBackgroundAttachment);
        string(node, "backgroundBlendMode", area::setBackgroundBlendMode);
        string(node, "backgroundClip", area::setBackgroundClip);
        string(node, "backgroundColor", area::setBackgroundColor);
        string(node, "backgroundImage", area::setBackgroundImage);
        string(node, "backgroundOrigin", area::setBackgroundOrigin);
        string(node, "backgroundPosition", area::setBackgroundPosition);
        string(node, "backgroundRepeat", area::setBackgroundRepeat);
        string(node, "backgroundSize", area::setBackgroundSize);
        object(node, "layer", n -> area.setLayer(LookAndFeelLayer.newBuilder()
                .setWidth(text(n, "width")).setHeight(text(n, "height"))));
        string(node, "gutterTop", area::setGutterTop);
        string(node, "gutterRight", area::setGutterRight);
        string(node, "gutterBottom", area::setGutterBottom);
        string(node, "gutterLeft", area::setGutterLeft);
        string(node, "padding", area::setPadding);
        string(node, "borderRadius", area::setBorderRadius);
        return area.build();
    }

    /** The JSON of a {@code LookAndFeel} for the custom settings write. */
    static ObjectNode lookAndFeelJson(LookAndFeel look) {
        ObjectNode json = NODES.objectNode();
        json.putObject("headings").put("color", look.getHeadings().getColor());
        json.putObject("links").put("color", look.getLinks().getColor());
        ObjectNode menus = json.putObject("menus");
        menus.putObject("hoverOrFocus")
                .put("backgroundColor", look.getMenus().getHoverOrFocusBackgroundColor());
        menus.put("color", look.getMenus().getColor());
        json.set("header", headerJson(look.getHeader()));
        if (look.hasHorizontalHeader()) {
            json.set("horizontalHeader", headerJson(look.getHorizontalHeader()));
        }
        ContentLookAndFeel content = look.getContent();
        ObjectNode contentJson = json.putObject("content");
        if (content.hasScreen()) {
            contentJson.set("screen", areaJson(content.getScreen()));
        }
        if (content.hasContainer()) {
            contentJson.set("container", areaJson(content.getContainer()));
        }
        if (content.hasHeader()) {
            contentJson.set("header", areaJson(content.getHeader()));
        }
        if (content.hasBody()) {
            contentJson.set("body", areaJson(content.getBody()));
        }
        json.putObject("bordersAndDividers").put("color", look.getBordersAndDividers().getColor());
        return json;
    }

    private static ObjectNode headerJson(HeaderLookAndFeel header) {
        ObjectNode json = NODES.objectNode();
        json.put("backgroundColor", header.getBackgroundColor());
        if (header.hasButton()) {
            json.set("button", colorsJson(header.getButton()));
        }
        if (header.hasPrimaryNavigation()) {
            json.set("primaryNavigation", navigationJson(header.getPrimaryNavigation()));
        }
        if (header.hasSecondaryNavigation()) {
            json.set("secondaryNavigation", navigationJson(header.getSecondaryNavigation()));
        }
        if (header.hasSearch()) {
            json.set("search", colorsJson(header.getSearch()));
        }
        return json;
    }

    private static ObjectNode colorsJson(LookAndFeelColors colors) {
        return NODES.objectNode().put("backgroundColor", colors.getBackgroundColor())
                .put("color", colors.getColor());
    }

    private static ObjectNode navigationJson(NavigationLookAndFeel navigation) {
        ObjectNode json = NODES.objectNode();
        if (navigation.hasColor()) {
            json.put("color", navigation.getColor());
        }
        if (navigation.hasHighlightColor()) {
            json.put("highlightColor", navigation.getHighlightColor());
        }
        if (navigation.hasHoverOrFocus()) {
            json.set("hoverOrFocus", colorsJson(navigation.getHoverOrFocus()));
        }
        return json;
    }

    private static ObjectNode areaJson(ContentAreaLookAndFeel area) {
        ObjectNode json = NODES.objectNode();
        json.put("background", area.getBackground());
        put(json, "backgroundAttachment", area.hasBackgroundAttachment(), area.getBackgroundAttachment());
        put(json, "backgroundBlendMode", area.hasBackgroundBlendMode(), area.getBackgroundBlendMode());
        put(json, "backgroundClip", area.hasBackgroundClip(), area.getBackgroundClip());
        nullable(json, "backgroundColor", area.hasBackgroundColor(), area.getBackgroundColor());
        nullable(json, "backgroundImage", area.hasBackgroundImage(), area.getBackgroundImage());
        put(json, "backgroundOrigin", area.hasBackgroundOrigin(), area.getBackgroundOrigin());
        put(json, "backgroundPosition", area.hasBackgroundPosition(), area.getBackgroundPosition());
        put(json, "backgroundRepeat", area.hasBackgroundRepeat(), area.getBackgroundRepeat());
        nullable(json, "backgroundSize", area.hasBackgroundSize(), area.getBackgroundSize());
        if (area.hasLayer()) {
            json.putObject("layer").put("width", area.getLayer().getWidth())
                    .put("height", area.getLayer().getHeight());
        }
        put(json, "gutterTop", area.hasGutterTop(), area.getGutterTop());
        put(json, "gutterRight", area.hasGutterRight(), area.getGutterRight());
        put(json, "gutterBottom", area.hasGutterBottom(), area.getGutterBottom());
        put(json, "gutterLeft", area.hasGutterLeft(), area.getGutterLeft());
        put(json, "padding", area.hasPadding(), area.getPadding());
        put(json, "borderRadius", area.hasBorderRadius(), area.getBorderRadius());
        return json;
    }

    private static void put(ObjectNode json, String name, boolean set, String value) {
        if (set) {
            json.put(name, value);
        }
    }

    /** Writes a member the route asks for even when it has no value: null when unset. */
    private static void nullable(ObjectNode json, String name, boolean set, String value) {
        if (set) {
            json.put(name, value);
        } else {
            json.putNull(name);
        }
    }

    // ======================================================================
    // BODY CONVERSION AND MACROS
    // ======================================================================

    /** A v1 {@code AsyncContentBody}: the task and, once it is done, its body. */
    static BodyConversion toBodyConversion(JsonNode node) {
        BodyConversion.Builder conversion = BodyConversion.newBuilder()
                .setAsyncId(text(node, "renderTaskId"))
                .setStatus(MapperSupport.wireEnum(BodyConversionStatus.class,
                        "BODY_CONVERSION_STATUS_", text(node, "status"),
                        BodyConversionStatus.BODY_CONVERSION_STATUS_UNSPECIFIED))
                .setError(text(node, "error"));
        if (node.path("value").isString()) {
            conversion.setBody(toConvertedBody(node));
        }
        return conversion.build();
    }

    /** A v1 {@code ContentBody} with what a conversion expands. */
    static ConvertedBody toConvertedBody(JsonNode node) {
        BodyFormat format = MapperSupport.bodyFormat(text(node, "representation"));
        if (format == BodyFormat.BODY_FORMAT_UNSPECIFIED && node.path("value").isString()) {
            throw Status.INTERNAL.withDescription("Confluence answered a converted body in "
                    + "representation \"" + text(node, "representation") + "\", one BodyFormat "
                    + "does not name; not answering without it").asRuntimeException();
        }
        ConvertedBody.Builder body = ConvertedBody.newBuilder();
        if (format == BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT) {
            body.setAdf(MapperSupport.adfDocument(node.path("value")));
        } else {
            body.setBody(BodyType.newBuilder().setFormat(format).setValue(text(node, "value")));
        }
        node.path("embeddedContent").forEach(embedded -> {
            EmbeddedContent.Builder content = EmbeddedContent.newBuilder()
                    .setEntityId(embedded.path("entityId").asLong(0L))
                    .setEntityType(text(embedded, "entityType"));
            if (!embedded.path("entity").isMissingNode()) {
                content.setEntity(MapperSupport.toPropertyValue(embedded.path("entity")));
            }
            body.addEmbeddedContent(content);
        });
        JsonNode resources = node.path("webresource");
        if (resources.isObject()) {
            BodyWebResources.Builder web = BodyWebResources.newBuilder();
            resources.path("keys").forEach(key -> web.addKeys(key.asString("")));
            resources.path("contexts").forEach(context -> web.addContexts(context.asString("")));
            object(resources, "uris", n -> web.setUris(toUris(n)));
            object(resources, "tags", n -> web.setTags(toTags(n)));
            object(resources, "superbatch", n -> {
                BodySuperBatchWebResources.Builder batch = BodySuperBatchWebResources.newBuilder()
                        .setMetatags(text(n, "metatags"));
                object(n, "uris", uris -> batch.setUris(toUris(uris)));
                object(n, "tags", tags -> batch.setTags(toTags(tags)));
                web.setSuperbatch(batch);
            });
            body.setWebResources(web);
        }
        JsonNode token = node.path("mediaToken");
        if (token.isObject()) {
            MediaToken.Builder media = MediaToken.newBuilder()
                    .setContentId(MapperSupport.scalar(token.path("contentId")))
                    .setToken(text(token, "token"));
            Timestamp expires = MapperSupport.timestamp(text(token, "expiryDateTime"));
            if (expires != null) {
                media.setExpiresAt(expires);
            }
            token.path("collectionIds").forEach(id -> media.addCollectionIds(id.asString("")));
            token.path("fileIds").forEach(id -> media.addFileIds(id.asString("")));
            body.setMediaToken(media);
        }
        return body.build();
    }

    private static BodyWebResourceUris toUris(JsonNode node) {
        BodyWebResourceUris.Builder uris = BodyWebResourceUris.newBuilder();
        each(node.path("all"), uris::addAll);
        each(node.path("css"), uris::addCss);
        each(node.path("js"), uris::addJs);
        return uris.build();
    }

    private static BodyWebResourceTags toTags(JsonNode node) {
        return BodyWebResourceTags.newBuilder().setAll(text(node, "all")).setCss(text(node, "css"))
                .setData(text(node, "data")).setJs(text(node, "js")).build();
    }

    /** A v1 {@code MacroInstance}. */
    static MacroInstance toMacroInstance(JsonNode node) {
        MacroInstance.Builder macro = MacroInstance.newBuilder().setName(text(node, "name"))
                .setBody(text(node, "body"));
        if (node.path("parameters").isObject()) {
            macro.setParameters(MapperSupport.toPropertyValue(node.path("parameters"))
                    .getObjectValue());
        }
        return macro.build();
    }

    // ======================================================================
    // JSON ACCESS
    // ======================================================================

    private static String text(JsonNode node, String field) {
        return node.path(field).asString("");
    }

    /** Hands the member to {@code use} when it is an object. */
    private static void object(JsonNode node, String field, Consumer<JsonNode> use) {
        if (node.path(field).isObject()) {
            use.accept(node.path(field));
        }
    }

    /** Hands the member to {@code use} when it is a string; a null or absent one stays unset. */
    private static void string(JsonNode node, String field, Consumer<String> use) {
        if (node.path(field).isString()) {
            use.accept(node.path(field).stringValue());
        }
    }

    /** Hands each string of an array, or a lone string, to {@code use}. */
    private static void each(JsonNode node, Consumer<String> use) {
        if (node.isArray()) {
            node.forEach(item -> use.accept(item.asString("")));
        } else if (node.isString()) {
            use.accept(node.stringValue());
        }
    }
}
