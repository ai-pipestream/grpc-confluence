package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.StatusRuntimeException;
import java.time.Instant;
import java.util.List;
import com.google.protobuf.Timestamp;
import java.util.stream.Collectors;

/**
 * The live coverage reads of space settings and roles, watches, templates, relations, site
 * settings and body conversions.
 */
final class SiteCoverage extends LiveCoverageCalls {

    SiteCoverage(LiveCoverageCalls shared) {
        super(shared);
    }

    /** The space settings, group search, long-running tasks, the anonymous user, the site reads and the space roles and permissions. */
    void siteAndRoles(String spaceId, String spaceKey, String pageId, String accountId) {
        unary("GetSpaceSettings", "GetSpaceSettings",
                s -> s.getSpaceSettings(GetSpaceSettingsRequest.newBuilder().setSpaceKey(spaceKey).build()),
                r -> "route override: " + r.getSettings().getRouteOverrideEnabled());
        stream("SearchGroups", "SearchGroups [query \"a\", with the total]", LIST_CAP,
                s -> s.searchGroups(SearchGroupsRequest.newBuilder().setQuery("a").setPageSize(2)
                        .setMaxResults(LIST_CAP).setReturnTotalSize(true).build()),
                list -> list.size() + " messages");
        stream("ListLongRunningTasks", "ListLongRunningTasks", LIST_CAP,
                s -> s.listLongRunningTasks(ListLongRunningTasksRequest.newBuilder().setPageSize(2)
                        .setMaxResults(LIST_CAP).build()),
                list -> "");
        unary("GetAnonymousUser", "GetAnonymousUser",
                s -> s.getAnonymousUser(GetAnonymousUserRequest.newBuilder()
                        .setIncludeOperations(true).build()),
                r -> r.getUser().getType() + ", " + r.getUser().getOperationsCount() + " operation(s)");
        watchesTemplatesRelations(spaceKey, pageId, accountId);
        siteSettingsAndConversions(spaceKey, pageId);
        List<ListSpaceRolesResponse> roles = stream("ListSpaceRoles", "ListSpaceRoles", LIST_CAP,
                s -> s.listSpaceRoles(ListSpaceRolesRequest.getDefaultInstance()),
                list -> join(list, r -> r.getRole().getName()));
        if (roles == null || roles.isEmpty()) {
            skip("GetSpaceRole", "no space role listed");
        } else {
            String roleId = roles.get(0).getRole().getId();
            unary("GetSpaceRole", "GetSpaceRole",
                    s -> s.getSpaceRole(GetSpaceRoleRequest.newBuilder().setId(roleId).build()),
                    r -> "\"" + r.getRole().getName() + "\"");
        }
        stream("ListSpaceRoleAssignments", "ListSpaceRoleAssignments", LIST_CAP,
                s -> s.listSpaceRoleAssignments(ListSpaceRoleAssignmentsRequest.newBuilder()
                        .setSpaceId(spaceId).build()),
                list -> "");
        stream("ListSpacePermissions", "ListSpacePermissions", LIST_CAP,
                s -> s.listSpacePermissions(ListSpacePermissionsRequest.getDefaultInstance()),
                list -> join(list, r -> r.getPermission().getId()));
        stream("ListSpacePermissionTransitionCombinations", "ListSpacePermissionTransitionCombinations",
                LIST_CAP, s -> s.listSpacePermissionTransitionCombinations(
                        ListSpacePermissionTransitionCombinationsRequest.getDefaultInstance()),
                list -> "");
        unary("GetSpacePermissionTransitionTask",
                "GetSpacePermissionTransitionTask [synthetic id; no task is discoverable read-only]",
                s -> s.getSpacePermissionTransitionTask(GetSpacePermissionTransitionTaskRequest.newBuilder()
                        .setTaskId("0").build()),
                r -> "");
        unary("GetSpaceRoleMode", "GetSpaceRoleMode",
                s -> s.getSpaceRoleMode(GetSpaceRoleModeRequest.getDefaultInstance()),
                r -> r.getMode().name());
        unary("GetLongRunningTask",
                "GetLongRunningTask [synthetic id; no task is discoverable read-only]",
                s -> s.getLongRunningTask(GetLongRunningTaskRequest.newBuilder().setTaskId("0").build()),
                r -> "");
        unary("GetAdminKey", "GetAdminKey",
                s -> s.getAdminKey(GetAdminKeyRequest.getDefaultInstance()),
                r -> "an admin key is active");
    }

    /** The reads of watches, templates, relations and user properties. */
    private void watchesTemplatesRelations(String spaceKey, String pageId, String accountId) {
        unary("GetWatchStatus", "GetWatchStatus [page, the caller]",
                s -> s.getWatchStatus(GetWatchStatusRequest.newBuilder()
                        .setTarget(WatchTarget.newBuilder().setContentId(pageId)).build()),
                r -> "watching: " + r.getWatching());
        stream("ListContentWatches", "ListContentWatches", LIST_CAP,
                s -> s.listContentWatches(ListContentWatchesRequest.newBuilder().setContentId(pageId)
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getWatch().getType()));
        stream("ListSpaceWatches", "ListSpaceWatches [space key]", LIST_CAP,
                s -> s.listSpaceWatches(ListSpaceWatchesRequest.newBuilder().setSpaceKey(spaceKey)
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getWatch().getType()));
        stream("ListSpaceWatches", "ListSpaceWatches [content id]", LIST_CAP,
                s -> s.listSpaceWatches(ListSpaceWatchesRequest.newBuilder().setContentId(pageId)
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getWatch().getType()));
        List<ListContentTemplatesResponse> templates = stream("ListContentTemplates",
                "ListContentTemplates [global, with bodies]", LIST_CAP,
                s -> s.listContentTemplates(ListContentTemplatesRequest.newBuilder()
                        .setIncludeBody(true).setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getTemplate().getTemplateId()));
        stream("ListContentTemplates", "ListContentTemplates [the space]", LIST_CAP,
                s -> s.listContentTemplates(ListContentTemplatesRequest.newBuilder()
                        .setSpaceKey(spaceKey).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getTemplate().getTemplateId()));
        List<ListBlueprintTemplatesResponse> blueprints = stream("ListBlueprintTemplates",
                "ListBlueprintTemplates [global, with bodies]", LIST_CAP,
                s -> s.listBlueprintTemplates(ListBlueprintTemplatesRequest.newBuilder()
                        .setIncludeBody(true).setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getTemplate().getTemplateId()));
        String templateId = templates != null && !templates.isEmpty()
                ? templates.get(0).getTemplate().getTemplateId()
                : blueprints != null && !blueprints.isEmpty()
                        ? blueprints.get(0).getTemplate().getTemplateId() : null;
        if (templateId == null) {
            skip("GetContentTemplate", "no template listed");
        } else {
            unary("GetContentTemplate", "GetContentTemplate [first listed, with its body]",
                    s -> s.getContentTemplate(GetContentTemplateRequest.newBuilder()
                            .setTemplateId(templateId).setIncludeBody(true).build()),
                    r -> "\"" + r.getTemplate().getName() + "\", " + r.getTemplate().getTemplateType());
        }
        relations(pageId);
        userProperties(accountId);
    }

    /** The favourite relations of the caller and of the page. */
    private void relations(String pageId) {
        RelationEntity caller = RelationEntity.newBuilder()
                .setType(RelationEntityType.RELATION_ENTITY_TYPE_USER).setKey("current").build();
        RelationEntity page = RelationEntity.newBuilder()
                .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT).setKey(pageId).build();
        List<ListRelationTargetsResponse> favourites = stream("ListRelationTargets",
                "ListRelationTargets [favourite, the caller to content]", LIST_CAP,
                s -> s.listRelationTargets(ListRelationTargetsRequest.newBuilder()
                        .setRelationName("favourite").setSource(caller)
                        .setTargetType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT)
                        .addExpand(RelationExpansion.RELATION_EXPANSION_RELATION_DATA)
                        .addExpand(RelationExpansion.RELATION_EXPANSION_TARGET)
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getRelation().getTarget().getContent().getId()));
        stream("ListRelationSources", "ListRelationSources [favourite, users to the page]", LIST_CAP,
                s -> s.listRelationSources(ListRelationSourcesRequest.newBuilder()
                        .setRelationName("favourite").setTarget(page)
                        .setSourceType(RelationEntityType.RELATION_ENTITY_TYPE_USER)
                        .addExpand(RelationExpansion.RELATION_EXPANSION_SOURCE)
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> list.size() + " source(s)");
        if (favourites == null || favourites.isEmpty()) {
            skip("GetRelation", "the caller has no favourite content; read in the write suite");
        } else {
            String favourite = favourites.get(0).getRelation().getTarget().getContent().getId();
            unary("GetRelation", "GetRelation [favourite, the caller to its first favourite]",
                    s -> s.getRelation(GetRelationRequest.newBuilder().setRelationName("favourite")
                            .setSource(caller)
                            .setTarget(page.toBuilder().setKey(favourite))
                            .addExpand(RelationExpansion.RELATION_EXPANSION_RELATION_DATA).build()),
                    r -> r.getRelation().getName());
        }
    }

    /** The property keys of the user and the first property. */
    private void userProperties(String accountId) {
        if (accountId.isBlank()) {
            skip("ListUserPropertyKeys", "no account id discovered");
            skip("GetUserProperty", "no account id discovered");
            return;
        }
        List<ListUserPropertyKeysResponse> keys = stream("ListUserPropertyKeys",
                "ListUserPropertyKeys [page author]", LIST_CAP,
                s -> s.listUserPropertyKeys(ListUserPropertyKeysRequest.newBuilder()
                        .setUserId(accountId).setMaxResults(LIST_CAP).build()),
                list -> list.size() + " key(s)");
        if (keys == null || keys.isEmpty()) {
            skip("GetUserProperty", "the user has no property; read in the write suite");
        } else {
            String key = keys.get(0).getKey();
            unary("GetUserProperty", "GetUserProperty [first key]",
                    s -> s.getUserProperty(GetUserPropertyRequest.newBuilder().setUserId(accountId)
                            .setKey(key).build()),
                    r -> r.getProperty().getValue().getValueCase().name());
        }
    }

    private void siteSettingsAndConversions(String spaceKey, String pageId) {
        Timestamp weekAgo = Timestamp.newBuilder()
                .setSeconds(Instant.now().minusSeconds(7 * 86_400L).getEpochSecond()).build();
        Timestamp dayAgo = Timestamp.newBuilder()
                .setSeconds(Instant.now().minusSeconds(86_400L).getEpochSecond()).build();
        stream("ListAuditRecords", "ListAuditRecords [the last week]", LIST_CAP,
                s -> s.listAuditRecords(ListAuditRecordsRequest.newBuilder().setStartDate(weekAgo)
                        .setPageSize(2).setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getRecord().getCategory()));
        stream("ListRecentAuditRecords", "ListRecentAuditRecords [1 day]", LIST_CAP,
                s -> s.listRecentAuditRecords(ListRecentAuditRecordsRequest.newBuilder().setNumber(1)
                        .setUnits(AuditTimeUnit.AUDIT_TIME_UNIT_DAYS).setPageSize(2)
                        .setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getRecord().getCategory()));
        stream("ExportAuditRecords", "ExportAuditRecords [csv, the last day]", Integer.MAX_VALUE,
                s -> s.exportAuditRecords(ExportAuditRecordsRequest.newBuilder().setStartDate(dayAgo)
                        .setFormat(AuditExportFormat.AUDIT_EXPORT_FORMAT_CSV).build()),
                list -> (list.isEmpty() ? "no head" : list.get(0).getMediaType()) + ", "
                        + list.stream().mapToLong(r -> r.getData().size()).sum() + " bytes");
        unary("GetAuditRetentionPeriod", "GetAuditRetentionPeriod",
                s -> s.getAuditRetentionPeriod(GetAuditRetentionPeriodRequest.getDefaultInstance()),
                r -> r.getPeriod().getNumber() + " " + r.getPeriod().getUnits());
        List<ListThemesResponse> themes = stream("ListThemes", "ListThemes", LIST_CAP,
                s -> s.listThemes(ListThemesRequest.newBuilder().setPageSize(2)
                        .setMaxResults(LIST_CAP).build()),
                list -> join(list, r -> r.getTheme().getThemeKey()));
        unary("GetGlobalTheme", "GetGlobalTheme",
                s -> s.getGlobalTheme(GetGlobalThemeRequest.getDefaultInstance()),
                r -> r.getTheme().getThemeKey());
        if (themes == null || themes.isEmpty()) {
            skip("GetTheme", "the site lists no theme");
        } else {
            String themeKey = themes.get(0).getTheme().getThemeKey();
            unary("GetTheme", "GetTheme [first listed]",
                    s -> s.getTheme(GetThemeRequest.newBuilder().setThemeKey(themeKey).build()),
                    r -> "\"" + r.getTheme().getName() + "\"");
        }
        unary("GetSpaceTheme", "GetSpaceTheme",
                s -> s.getSpaceTheme(GetSpaceThemeRequest.newBuilder().setSpaceKey(spaceKey).build()),
                r -> r.getTheme().getThemeKey());
        unary("GetLookAndFeelSettings", "GetLookAndFeelSettings [site]",
                s -> s.getLookAndFeelSettings(GetLookAndFeelSettingsRequest.getDefaultInstance()),
                r -> "selected: " + r.getSettings().getSelected());
        unary("GetLookAndFeelSettings", "GetLookAndFeelSettings [the space]",
                s -> s.getLookAndFeelSettings(GetLookAndFeelSettingsRequest.newBuilder()
                        .setSpaceKey(spaceKey).build()),
                r -> "selected: " + r.getSettings().getSelected());
        unary("GetSystemInfo", "GetSystemInfo",
                s -> s.getSystemInfo(GetSystemInfoRequest.getDefaultInstance()),
                r -> "edition " + r.getInfo().getEdition() + ", cloud id "
                        + (r.getInfo().getCloudId().isEmpty() ? "missing" : "present"));
        conversions(pageId);
        unary("GetContentViews", "GetContentViews [all time]",
                s -> s.getContentViews(GetContentViewsRequest.newBuilder().setContentId(pageId).build()),
                r -> r.getCount() + " view(s)");
        unary("GetContentViews", "GetContentViews [the last week]",
                s -> s.getContentViews(GetContentViewsRequest.newBuilder().setContentId(pageId)
                        .setFromDate(weekAgo).build()),
                r -> r.getCount() + " view(s)");
        unary("GetContentViewers", "GetContentViewers [the last week]",
                s -> s.getContentViewers(GetContentViewersRequest.newBuilder().setContentId(pageId)
                        .setFromDate(weekAgo).build()),
                r -> r.getCount() + " viewer(s)");
    }

    /** The single and bulk body conversions of the page, and the macro body reads. */
    private void conversions(String pageId) {
        BodyConversionInput input = BodyConversionInput.newBuilder()
                .setBody(ContentBody.newBuilder().setStorage(StorageBody.newBuilder()
                        .setValue("<p>coverage <strong>conversion</strong></p>")))
                .setTo(BodyFormat.BODY_FORMAT_EXPORT_XHTML).setContentIdContext(pageId)
                .addExpand(ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_URIS_CSS)
                .addExpand(ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_MEDIA_TOKEN).build();
        StartBodyConversionResponse started = unary("StartBodyConversion",
                "StartBodyConversion [storage to export_view]",
                s -> s.startBodyConversion(StartBodyConversionRequest.newBuilder().setInput(input)
                        .build()),
                r -> r.getAsyncId().isEmpty() ? "no id" : "task started").response();
        if (started == null) {
            skip("GetBodyConversion", "no conversion started");
        } else {
            awaitConversion(started.getAsyncId());
            mediaTokenExpiry(started.getAsyncId());
            unary("GetBodyConversion", "GetBodyConversion [the task started]",
                    s -> s.getBodyConversion(GetBodyConversionRequest.newBuilder()
                            .setAsyncId(started.getAsyncId()).build()),
                    r -> r.getConversion().getStatus() + ", "
                            + r.getConversion().getBody().getBody().getValue().length() + " chars, "
                            + r.getConversion().getBody().getWebResources().getUris().getCssCount()
                            + " css uri(s), media token "
                            + (r.getConversion().getBody().getMediaToken().getToken().isEmpty()
                                    ? "absent" : "present, "
                                    + (r.getConversion().getBody().getMediaToken().hasExpiresAt()
                                            ? "with" : "without") + " an expiry time"));
        }
        BodyConversionInput plain = input.toBuilder().clearExpand().build();
        StartBodyConversionsResponse bulk = unary("StartBodyConversions",
                "StartBodyConversions [2 bodies]",
                s -> s.startBodyConversions(StartBodyConversionsRequest.newBuilder().addInputs(plain)
                        .addInputs(plain.toBuilder().setTo(BodyFormat.BODY_FORMAT_RENDERED_XHTML))
                        .build()),
                r -> r.getAsyncIdsCount() + " task(s)").response();
        if (bulk == null || bulk.getAsyncIdsCount() == 0) {
            skip("BatchGetBodyConversions", "no conversions started");
        } else {
            awaitConversion(bulk.getAsyncIds(bulk.getAsyncIdsCount() - 1));
            unary("BatchGetBodyConversions", "BatchGetBodyConversions [the tasks started]",
                    s -> s.batchGetBodyConversions(BatchGetBodyConversionsRequest.newBuilder()
                            .addAllAsyncIds(bulk.getAsyncIdsList()).build()),
                    r -> r.getConversionsList().stream()
                            .map(c -> c.getStatus().name()
                                    .substring("BODY_CONVERSION_STATUS_".length()))
                            .collect(Collectors.joining(", ")));
        }
        for (ConvertedBodyExpansion expansion : List.of(
                ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_EMBEDDED_CONTENT,
                ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_URIS_CSS,
                ConvertedBodyExpansion.CONVERTED_BODY_EXPANSION_MEDIA_TOKEN)) {
            unary("StartBodyConversions", "StartBodyConversions [expand "
                            + expansion.name().substring("CONVERTED_BODY_EXPANSION_".length()) + "]",
                    s -> s.startBodyConversions(StartBodyConversionsRequest.newBuilder()
                            .addInputs(plain.toBuilder().addExpand(expansion)).build()),
                    r -> r.getAsyncIdsCount() + " task(s)");
        }
        skip("GetMacroBody", "needs a page with a known macro id; read in the write suite");
        skip("ConvertMacroBody", "needs a page with a known macro id; read in the write suite");
        skip("StartMacroBodyConversion",
                "needs a page with a known macro id; read in the write suite");
    }

    /** A row that says whether a media token came with a time it expires at. */
    private void mediaTokenExpiry(String asyncId) {
        try {
            MediaToken token = stub().getBodyConversion(GetBodyConversionRequest.newBuilder()
                    .setAsyncId(asyncId).build()).getConversion().getBody().getMediaToken();
            if (token.getToken().isEmpty()) {
                skip("GetBodyConversion", "GetBodyConversion [media token expiry]",
                        "the conversion answered no media token");
            } else {
                rows.add(new Row("GetBodyConversion", "GetBodyConversion [media token expiry]",
                        token.hasExpiresAt() ? "OK" : "MAPPING",
                        token.hasExpiresAt() ? "read as a time" : "not read as a time",
                        !token.hasExpiresAt()));
            }
        } catch (StatusRuntimeException e) {
            error("GetBodyConversion", "GetBodyConversion [media token expiry]", e);
        }
    }

    /** Waits, for at most 20 seconds, until a conversion task is no longer queued or working. */
    private void awaitConversion(String asyncId) {
        for (int attempt = 0; attempt < 20; attempt++) {
            try {
                BodyConversionStatus status = stub().getBodyConversion(GetBodyConversionRequest
                        .newBuilder().setAsyncId(asyncId).build()).getConversion().getStatus();
                if (status != BodyConversionStatus.BODY_CONVERSION_STATUS_WORKING
                        && status != BodyConversionStatus.BODY_CONVERSION_STATUS_QUEUED) {
                    return;
                }
                Thread.sleep(1_000L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (StatusRuntimeException e) {
                return;
            }
        }
    }
}
