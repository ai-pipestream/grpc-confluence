package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.BodyType;
import ai.pipestream.confluence.v1.DatabaseAiSummaryFieldSettings;
import ai.pipestream.confluence.v1.DatabaseAiSummaryUpdater;
import ai.pipestream.confluence.v1.DatabaseAiSummaryValue;
import ai.pipestream.confluence.v1.DatabaseAiSummaryValueMetadata;
import ai.pipestream.confluence.v1.DatabaseAttachmentValue;
import ai.pipestream.confluence.v1.DatabaseBacklinkFieldSettings;
import ai.pipestream.confluence.v1.DatabaseDateFieldSettings;
import ai.pipestream.confluence.v1.DatabaseEntry;
import ai.pipestream.confluence.v1.DatabaseEntryDetailsFieldSettings;
import ai.pipestream.confluence.v1.DatabaseEntryLinkValue;
import ai.pipestream.confluence.v1.DatabaseEntryRef;
import ai.pipestream.confluence.v1.DatabaseField;
import ai.pipestream.confluence.v1.DatabaseFieldType;
import ai.pipestream.confluence.v1.DatabaseFieldValue;
import ai.pipestream.confluence.v1.DatabaseHyperlinkItem;
import ai.pipestream.confluence.v1.DatabaseHyperlinkValue;
import ai.pipestream.confluence.v1.DatabaseJiraIssueDetailsFieldSettings;
import ai.pipestream.confluence.v1.DatabaseJiraIssueFieldSettings;
import ai.pipestream.confluence.v1.DatabaseJiraIssueRef;
import ai.pipestream.confluence.v1.DatabaseJiraIssueValue;
import ai.pipestream.confluence.v1.DatabaseNumberFieldSettings;
import ai.pipestream.confluence.v1.DatabaseNumberFormat;
import ai.pipestream.confluence.v1.DatabaseNumberFormatType;
import ai.pipestream.confluence.v1.DatabasePageDetailsFieldSettings;
import ai.pipestream.confluence.v1.DatabasePageLinkValue;
import ai.pipestream.confluence.v1.DatabaseSelectFieldSettings;
import ai.pipestream.confluence.v1.DatabaseSelectOption;
import ai.pipestream.confluence.v1.DatabaseSelectValue;
import ai.pipestream.confluence.v1.DatabaseSourceFieldSettings;
import ai.pipestream.confluence.v1.DatabaseTextFieldSettings;
import ai.pipestream.confluence.v1.DatabaseTextValue;
import ai.pipestream.confluence.v1.DatabaseUserValue;
import ai.pipestream.confluence.v1.DatabaseView;
import ai.pipestream.confluence.v1.DatabaseViewType;
import tools.jackson.databind.JsonNode;
import java.util.Map;

import static ai.pipestream.confluence.MapperSupport.setTimestamp;
import static ai.pipestream.confluence.MapperSupport.snake;
import static ai.pipestream.confluence.MapperSupport.text;
import static ai.pipestream.confluence.MapperSupport.wireEnum;

/** Maps the fields, entries and views of a database. */
final class DatabaseDataMapper {

    private DatabaseDataMapper() {
    }

    /**
     * Maps one database field definition; the settings arm follows {@code type}.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static DatabaseField toDatabaseField(JsonNode node) {
        DatabaseFieldType type = databaseFieldType(text(node, "type"));
        DatabaseField.Builder b = DatabaseField.newBuilder()
                .setId(text(node, "id"))
                .setName(text(node, "name"))
                .setDescription(text(node, "description"))
                .setType(type);
        JsonNode settings = node.path("settings");
        switch (type) {
            case DATABASE_FIELD_TYPE_TEXT -> b.setText(DatabaseTextFieldSettings.newBuilder()
                    .setRichText(settings.path("richText").asBoolean(false)));
            case DATABASE_FIELD_TYPE_AI_SUMMARY -> b.setAiSummary(DatabaseAiSummaryFieldSettings.newBuilder()
                    .setLastAiRunUserAccountId(text(settings.path("aiRunMetadata"), "lastAiRunUserAccountId")));
            case DATABASE_FIELD_TYPE_NUMBER -> {
                DatabaseNumberFieldSettings.Builder number = DatabaseNumberFieldSettings.newBuilder();
                JsonNode format = settings.path("format");
                if (format.isObject()) {
                    DatabaseNumberFormat.Builder fb = DatabaseNumberFormat.newBuilder()
                            .setType(wireEnum(DatabaseNumberFormatType.class, "DATABASE_NUMBER_FORMAT_TYPE_",
                                    text(format, "type"), DatabaseNumberFormatType.DATABASE_NUMBER_FORMAT_TYPE_UNSPECIFIED))
                            .setPrefix(text(format, "prefix"))
                            .setSuffix(text(format, "suffix"));
                    if (format.path("decimalPlaces").isIntegralNumber()) {
                        fb.setDecimalPlaces(format.path("decimalPlaces").intValue());
                    }
                    number.setFormat(fb);
                }
                b.setNumber(number);
            }
            case DATABASE_FIELD_TYPE_SELECT -> {
                DatabaseSelectFieldSettings.Builder select = DatabaseSelectFieldSettings.newBuilder();
                settings.path("options").forEach(option -> select.addOptions(toSelectOption(option)));
                b.setSelect(select);
            }
            case DATABASE_FIELD_TYPE_DATE -> b.setDate(DatabaseDateFieldSettings.newBuilder()
                    .setIncludesTime(settings.path("includesTime").asBoolean(false)));
            case DATABASE_FIELD_TYPE_JIRA_ISSUE -> b.setJiraIssue(DatabaseJiraIssueFieldSettings.newBuilder()
                    .setCloudId(text(settings, "cloudId"))
                    .setServerId(text(settings, "serverId")));
            case DATABASE_FIELD_TYPE_ENTRY_DETAILS -> b.setEntryDetails(DatabaseEntryDetailsFieldSettings.newBuilder()
                    .setSourceFieldId(text(settings, "sourceFieldId"))
                    .setLookupFieldId(text(settings, "lookupFieldId")));
            case DATABASE_FIELD_TYPE_JIRA_ISSUE_DETAILS -> b.setJiraIssueDetails(
                    DatabaseJiraIssueDetailsFieldSettings.newBuilder()
                            .setSourceFieldId(text(settings, "sourceFieldId"))
                            .setJiraFieldKey(text(settings, "jiraFieldKey")));
            case DATABASE_FIELD_TYPE_PAGE_DETAILS -> b.setPageDetails(DatabasePageDetailsFieldSettings.newBuilder()
                    .setSourceFieldId(text(settings, "sourceFieldId"))
                    .setPagePropertyKey(text(settings, "pagePropertyKey")));
            case DATABASE_FIELD_TYPE_PAGE_LABELS, DATABASE_FIELD_TYPE_PAGE_STATUS -> b.setSource(
                    DatabaseSourceFieldSettings.newBuilder().setSourceFieldId(text(settings, "sourceFieldId")));
            case DATABASE_FIELD_TYPE_BACKLINK -> b.setBacklink(DatabaseBacklinkFieldSettings.newBuilder()
                    .setSourceDatabaseContentId(text(settings, "sourceDatabaseContentId")));
            default -> {
                // checkbox, hyperlink, user, attachment, pageLink, entryLink: no settings
            }
        }
        return b.build();
    }

    /**
     * Maps one database entry (row); every field value is typed by its {@code type}.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static DatabaseEntry toDatabaseEntry(JsonNode node) {
        DatabaseEntry.Builder b = DatabaseEntry.newBuilder()
                .setId(text(node, "id"))
                .setDatabaseId(text(node, "databaseId"));
        for (Map.Entry<String, JsonNode> value : node.path("values").properties()) {
            b.putValues(value.getKey(), toDatabaseFieldValue(value.getValue()));
        }
        return b.build();
    }

    private static DatabaseFieldValue toDatabaseFieldValue(JsonNode node) {
        DatabaseFieldType type = databaseFieldType(text(node, "type"));
        DatabaseFieldValue.Builder b = DatabaseFieldValue.newBuilder().setType(type);
        JsonNode value = node.path("value");
        switch (type) {
            case DATABASE_FIELD_TYPE_TEXT -> {
                if (!node.path("plain").isNull() || !node.path("rich").isNull()) {
                    DatabaseTextValue.Builder text = DatabaseTextValue.newBuilder()
                            .setPlain(text(node, "plain"));
                    if (node.path("rich").isObject()) {
                        text.setRich(adf(node.path("rich")));
                    }
                    b.setText(text);
                }
            }
            case DATABASE_FIELD_TYPE_AI_SUMMARY -> b.setAiSummary(aiSummary(node));
            case DATABASE_FIELD_TYPE_NUMBER -> {
                if (value.isString()) {
                    b.setNumber(value.asString());
                }
            }
            case DATABASE_FIELD_TYPE_CHECKBOX -> {
                if (value.isBoolean()) {
                    b.setCheckbox(value.asBoolean());
                }
            }
            case DATABASE_FIELD_TYPE_DATE -> {
                if (value.isString()) {
                    b.setDate(value.asString());
                }
            }
            case DATABASE_FIELD_TYPE_SELECT,
                    DATABASE_FIELD_TYPE_HYPERLINK,
                    DATABASE_FIELD_TYPE_USER,
                    DATABASE_FIELD_TYPE_ATTACHMENT,
                    DATABASE_FIELD_TYPE_JIRA_ISSUE,
                    DATABASE_FIELD_TYPE_PAGE_LINK,
                    DATABASE_FIELD_TYPE_ENTRY_LINK -> {
                if (value.isArray()) {
                    setListValue(type, value, b);
                }
            }
            default -> {
                // lookup fields (entryDetails, backlink, pageDetails, pageLabels,
                // pageStatus, jiraIssueDetails) always carry a null value
            }
        }
        return b.build();
    }

    /** The value of an AI summary field. */
    private static DatabaseAiSummaryValue aiSummary(JsonNode node) {
        DatabaseAiSummaryValue.Builder summary = DatabaseAiSummaryValue.newBuilder()
                .setPlain(text(node, "plain"));
        if (node.path("rich").isObject()) {
            summary.setRich(adf(node.path("rich")));
        }
        JsonNode metadata = node.path("metadata");
        if (metadata.isObject()) {
            DatabaseAiSummaryValueMetadata.Builder mb = DatabaseAiSummaryValueMetadata.newBuilder()
                    .setLastUpdatedBy(wireEnum(DatabaseAiSummaryUpdater.class,
                            "DATABASE_AI_SUMMARY_UPDATER_", text(metadata, "lastUpdatedBy"),
                            DatabaseAiSummaryUpdater.DATABASE_AI_SUMMARY_UPDATER_UNSPECIFIED))
                    .setLastUpdatedUserAccountId(text(metadata, "lastUpdatedUserAccountId"));
            setTimestamp(metadata, "lastUpdatedAt", mb::setLastUpdatedAt);
            summary.setSummaryMetadata(mb);
        }
        return summary.build();
    }

    /** Sets a field value that is a list: options, links, users, media, issues, pages, entries. */
    private static void setListValue(DatabaseFieldType type, JsonNode value, DatabaseFieldValue.Builder b) {
        switch (type) {
            case DATABASE_FIELD_TYPE_SELECT -> {
                DatabaseSelectValue.Builder select = DatabaseSelectValue.newBuilder();
                value.forEach(option -> select.addOptions(toSelectOption(option)));
                b.setSelect(select);
            }
            case DATABASE_FIELD_TYPE_HYPERLINK -> {
                DatabaseHyperlinkValue.Builder links = DatabaseHyperlinkValue.newBuilder();
                value.forEach(item -> links.addItems(DatabaseHyperlinkItem.newBuilder()
                        .setUrl(text(item, "url")).setLabel(text(item, "label"))));
                b.setHyperlink(links);
            }
            case DATABASE_FIELD_TYPE_USER -> {
                DatabaseUserValue.Builder users = DatabaseUserValue.newBuilder();
                value.forEach(item -> users.addAccountIds(text(item, "accountId")));
                b.setUser(users);
            }
            case DATABASE_FIELD_TYPE_ATTACHMENT -> {
                DatabaseAttachmentValue.Builder media = DatabaseAttachmentValue.newBuilder();
                value.forEach(item -> media.addMediaIds(text(item, "mediaId")));
                b.setAttachment(media);
            }
            case DATABASE_FIELD_TYPE_JIRA_ISSUE -> {
                DatabaseJiraIssueValue.Builder issues = DatabaseJiraIssueValue.newBuilder();
                value.forEach(item -> issues.addIssues(DatabaseJiraIssueRef.newBuilder()
                        .setKey(text(item, "key"))
                        .setCloudId(text(item, "cloudId"))
                        .setServerId(text(item, "serverId"))));
                b.setJiraIssue(issues);
            }
            case DATABASE_FIELD_TYPE_PAGE_LINK -> {
                DatabasePageLinkValue.Builder pages = DatabasePageLinkValue.newBuilder();
                value.forEach(item -> pages.addContentIds(text(item, "contentId")));
                b.setPageLink(pages);
            }
            case DATABASE_FIELD_TYPE_ENTRY_LINK -> {
                DatabaseEntryLinkValue.Builder entries = DatabaseEntryLinkValue.newBuilder();
                value.forEach(item -> entries.addEntries(DatabaseEntryRef.newBuilder()
                        .setEntryId(text(item, "entryId"))
                        .setDatabaseContentId(text(item, "databaseContentId"))));
                b.setEntryLink(entries);
            }
            default -> throw new IllegalArgumentException("not a list-valued field type: " + type);
        }
    }

    /**
     * Maps one database view ({@code /databases/{id}/views}).
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static DatabaseView toDatabaseView(JsonNode node) {
        return DatabaseView.newBuilder()
                .setId(text(node, "id"))
                .setName(text(node, "name"))
                .setType(wireEnum(DatabaseViewType.class, "DATABASE_VIEW_TYPE_", text(node, "type"),
                        DatabaseViewType.DATABASE_VIEW_TYPE_UNSPECIFIED))
                .build();
    }

    private static DatabaseSelectOption toSelectOption(JsonNode node) {
        return DatabaseSelectOption.newBuilder()
                .setId(text(node, "id"))
                .setLabel(text(node, "label"))
                .build();
    }

    /** An ADF document is serialized content in a declared format, kept as its JSON text. */
    private static BodyType adf(JsonNode document) {
        return BodyType.newBuilder()
                .setFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT)
                .setValue(ConfluenceClient.writeJson(document))
                .build();
    }

    private static DatabaseFieldType databaseFieldType(String wire) {
        return wireEnum(DatabaseFieldType.class, "DATABASE_FIELD_TYPE_", snake(wire),
                DatabaseFieldType.DATABASE_FIELD_TYPE_UNSPECIFIED);
    }
}
