package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceHandlers.Session;
import ai.pipestream.confluence.v1.*;
import com.google.protobuf.Message;
import java.io.IOException;
import java.util.Map;
import java.util.HashMap;

/**
 * The write rpcs: the {@link Op} type and the registry of every unary write by its request
 * type. Each write turns one typed request into its REST call and maps the answer back; they
 * live in one class per subject ({@code PageWrites}, {@code PermissionWrites}, ...).
 */
final class ConfluenceWriter {

    /** One write rpc body. */
    @FunctionalInterface
    interface Op<Q, R> {
        /**
         * Runs the write.
         *
         * @param session the connection to write through
         * @param request the typed request
         * @return the typed response
         * @throws IOException if the REST call fails
         * @throws InterruptedException if the calling thread is interrupted
         */
        R apply(Session session, Q request) throws IOException, InterruptedException;
    }

    private ConfluenceWriter() {
    }

    /** Every unary write, keyed by its request type. */
    static final Map<Class<? extends Message>, Op<Message, Message>> OPS = ops();

    private static Map<Class<? extends Message>, Op<Message, Message>> ops() {
        Map<Class<? extends Message>, Op<Message, Message>> ops = new HashMap<>();
        pages(ops);
        comments(ops);
        contentTree(ops);
        spaces(ops);
        collaboration(ops);
        people(ops);
        permissions(ops);
        site(ops);
        return Map.copyOf(ops);
    }

    /** The writes of {@link PageWrites}. */
    private static void pages(Map<Class<? extends Message>, Op<Message, Message>> ops) {
        register(ops, CreatePageRequest.class, PageWrites::createPage);
        register(ops, UpdatePageRequest.class, PageWrites::updatePage);
        register(ops, DeletePageRequest.class, PageWrites::deletePage);
        register(ops, UpdatePageTitleRequest.class, PageWrites::updatePageTitle);
        register(ops, CreateBlogPostRequest.class, PageWrites::createBlogPost);
        register(ops, UpdateBlogPostRequest.class, PageWrites::updateBlogPost);
        register(ops, DeleteBlogPostRequest.class, PageWrites::deleteBlogPost);
        register(ops, UpdateTaskRequest.class, PageWrites::updateTask);
        register(ops, CreateContentPropertyRequest.class, PageWrites::createContentProperty);
        register(ops, UpdateContentPropertyRequest.class, PageWrites::updateContentProperty);
        register(ops, DeleteContentPropertyRequest.class, PageWrites::deleteContentProperty);
        register(ops, AddLabelsRequest.class, PageWrites::addLabels);
        register(ops, RemoveLabelRequest.class, PageWrites::removeLabel);
        register(ops, RedactPageRequest.class, PageWrites::redactPage);
        register(ops, RedactBlogPostRequest.class, PageWrites::redactBlogPost);
        register(ops, CopyPageRequest.class, PageWrites::copyPage);
        register(ops, CopyPageHierarchyRequest.class, PageWrites::copyPageHierarchy);
        register(ops, ArchivePagesRequest.class, PageWrites::archivePages);
        register(ops, MovePageRequest.class, PageWrites::movePage);
        register(ops, DeletePageTreeRequest.class, PageWrites::deletePageTree);
        register(ops, RestoreContentVersionRequest.class, PageWrites::restoreContentVersion);
        register(ops, DeleteContentVersionRequest.class, PageWrites::deleteContentVersion);
        register(ops, PublishBlueprintDraftRequest.class, PageWrites::publishBlueprintDraft);
    }

    /** The writes of {@link CommentWrites}. */
    private static void comments(Map<Class<? extends Message>, Op<Message, Message>> ops) {
        register(ops, CreateFooterCommentRequest.class, CommentWrites::createFooterComment);
        register(ops, UpdateFooterCommentRequest.class, CommentWrites::updateFooterComment);
        register(ops, DeleteFooterCommentRequest.class, CommentWrites::deleteFooterComment);
        register(ops, CreateInlineCommentRequest.class, CommentWrites::createInlineComment);
        register(ops, UpdateInlineCommentRequest.class, CommentWrites::updateInlineComment);
        register(ops, DeleteInlineCommentRequest.class, CommentWrites::deleteInlineComment);
    }

    /** The writes of {@link ContentTreeWrites}. */
    private static void contentTree(Map<Class<? extends Message>, Op<Message, Message>> ops) {
        register(ops, CreateCustomContentRequest.class, ContentTreeWrites::createCustomContent);
        register(ops, UpdateCustomContentRequest.class, ContentTreeWrites::updateCustomContent);
        register(ops, DeleteCustomContentRequest.class, ContentTreeWrites::deleteCustomContent);
        register(ops, CreateDatabaseRequest.class, ContentTreeWrites::createDatabase);
        register(ops, DeleteDatabaseRequest.class, ContentTreeWrites::deleteDatabase);
        register(ops, CreateFolderRequest.class, ContentTreeWrites::createFolder);
        register(ops, DeleteFolderRequest.class, ContentTreeWrites::deleteFolder);
        register(ops, CreateWhiteboardRequest.class, ContentTreeWrites::createWhiteboard);
        register(ops, DeleteWhiteboardRequest.class, ContentTreeWrites::deleteWhiteboard);
        register(ops, CreateSmartLinkRequest.class, ContentTreeWrites::createSmartLink);
        register(ops, DeleteSmartLinkRequest.class, ContentTreeWrites::deleteSmartLink);
        register(ops, DeleteAttachmentRequest.class, ContentTreeWrites::deleteAttachment);
        register(ops, UpdateAttachmentPropertiesRequest.class, ContentTreeWrites::updateAttachmentProperties);
    }

    /** The writes of {@link SpaceWrites}. */
    private static void spaces(Map<Class<? extends Message>, Op<Message, Message>> ops) {
        register(ops, CreateSpaceRequest.class, SpaceWrites::createSpace);
        register(ops, DeleteSpaceRequest.class, SpaceWrites::deleteSpace);
        register(ops, CreateSpacePropertyRequest.class, SpaceWrites::createSpaceProperty);
        register(ops, UpdateSpacePropertyRequest.class, SpaceWrites::updateSpaceProperty);
        register(ops, DeleteSpacePropertyRequest.class, SpaceWrites::deleteSpaceProperty);
        register(ops, UpdateSpaceRequest.class, SpaceWrites::updateSpace);
        register(ops, UpdateSpaceSettingsRequest.class, SpaceWrites::updateSpaceSettings);
        register(ops, AddSpaceLabelsRequest.class, SpaceWrites::addSpaceLabels);
        register(ops, RemoveSpaceLabelRequest.class, SpaceWrites::removeSpaceLabel);
        register(ops, SetSpaceThemeRequest.class, SpaceWrites::setSpaceTheme);
        register(ops, ResetSpaceThemeRequest.class, SpaceWrites::resetSpaceTheme);
    }

    /** The writes of {@link CollaborationWrites}. */
    private static void collaboration(Map<Class<? extends Message>, Op<Message, Message>> ops) {
        register(ops, SetContentStateRequest.class, CollaborationWrites::setContentState);
        register(ops, RemoveContentStateRequest.class, CollaborationWrites::removeContentState);
        register(ops, AddWatcherRequest.class, CollaborationWrites::addWatcher);
        register(ops, RemoveWatcherRequest.class, CollaborationWrites::removeWatcher);
        register(ops, CreateRelationRequest.class, CollaborationWrites::createRelation);
        register(ops, DeleteRelationRequest.class, CollaborationWrites::deleteRelation);
    }

    /** The writes of {@link PeopleWrites}. */
    private static void people(Map<Class<? extends Message>, Op<Message, Message>> ops) {
        register(ops, InviteByEmailRequest.class, PeopleWrites::inviteByEmail);
        register(ops, CreateGroupRequest.class, PeopleWrites::createGroup);
        register(ops, DeleteGroupRequest.class, PeopleWrites::deleteGroup);
        register(ops, AddGroupMemberRequest.class, PeopleWrites::addGroupMember);
        register(ops, RemoveGroupMemberRequest.class, PeopleWrites::removeGroupMember);
        register(ops, CreateUserPropertyRequest.class, PeopleWrites::createUserProperty);
        register(ops, UpdateUserPropertyRequest.class, PeopleWrites::updateUserProperty);
        register(ops, DeleteUserPropertyRequest.class, PeopleWrites::deleteUserProperty);
    }

    /** The writes of {@link PermissionWrites}. */
    private static void permissions(Map<Class<? extends Message>, Op<Message, Message>> ops) {
        register(ops, AddContentPermissionsRequest.class, PermissionWrites::addContentPermissions);
        register(ops, SetContentPermissionsRequest.class, PermissionWrites::setContentPermissions);
        register(ops, DeleteContentPermissionsRequest.class, PermissionWrites::deleteContentPermissions);
        register(ops, SetRestrictionStateRequest.class, PermissionWrites::setRestrictionState);
        register(ops, SetContentClassificationLevelRequest.class, PermissionWrites::setContentClassificationLevel);
        register(ops, ResetContentClassificationLevelRequest.class, PermissionWrites::resetContentClassificationLevel);
        register(ops, UpdateSpaceDefaultClassificationLevelRequest.class, PermissionWrites::updateSpaceDefaultClassificationLevel);
        register(ops, DeleteSpaceDefaultClassificationLevelRequest.class, PermissionWrites::deleteSpaceDefaultClassificationLevel);
        register(ops, CreateSpaceRoleRequest.class, PermissionWrites::createSpaceRole);
        register(ops, UpdateSpaceRoleRequest.class, PermissionWrites::updateSpaceRole);
        register(ops, DeleteSpaceRoleRequest.class, PermissionWrites::deleteSpaceRole);
        register(ops, SetSpaceRoleAssignmentsRequest.class, PermissionWrites::setSpaceRoleAssignments);
        register(ops, GenerateSpacePermissionTransitionCombinationsRequest.class,
                PermissionWrites::generateSpacePermissionTransitionCombinations);
        register(ops, BulkAssignSpaceRolesRequest.class, PermissionWrites::bulkAssignSpaceRoles);
        register(ops, BulkRemoveSpaceAccessRequest.class, PermissionWrites::bulkRemoveSpaceAccess);
        register(ops, AddSpacePermissionRequest.class, PermissionWrites::addSpacePermission);
        register(ops, SetSpaceCustomContentPermissionsRequest.class, PermissionWrites::setSpaceCustomContentPermissions);
        register(ops, RemoveSpacePermissionRequest.class, PermissionWrites::removeSpacePermission);
    }

    /** The writes of {@link SiteWrites}. */
    private static void site(Map<Class<? extends Message>, Op<Message, Message>> ops) {
        register(ops, SetAppPropertyRequest.class, SiteWrites::setAppProperty);
        register(ops, DeleteAppPropertyRequest.class, SiteWrites::deleteAppProperty);
        register(ops, EnableAdminKeyRequest.class, SiteWrites::enableAdminKey);
        register(ops, DisableAdminKeyRequest.class, SiteWrites::disableAdminKey);
        register(ops, CreateContentTemplateRequest.class, SiteWrites::createContentTemplate);
        register(ops, UpdateContentTemplateRequest.class, SiteWrites::updateContentTemplate);
        register(ops, DeleteContentTemplateRequest.class, SiteWrites::deleteContentTemplate);
        register(ops, SetAuditRetentionPeriodRequest.class, SiteWrites::setAuditRetentionPeriod);
        register(ops, CreateAuditRecordRequest.class, SiteWrites::createAuditRecord);
        register(ops, SelectLookAndFeelRequest.class, SiteWrites::selectLookAndFeel);
        register(ops, UpdateCustomLookAndFeelRequest.class, SiteWrites::updateCustomLookAndFeel);
        register(ops, ResetCustomLookAndFeelRequest.class, SiteWrites::resetCustomLookAndFeel);
    }

    private static <Q extends Message, R extends Message> void register(
            Map<Class<? extends Message>, Op<Message, Message>> ops, Class<Q> type, Op<Q, R> op) {
        ops.put(type, (session, request) -> op.apply(session, type.cast(request)));
    }
}
