package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AddGroupMemberRequest;
import ai.pipestream.confluence.v1.AddLabelsRequest;
import ai.pipestream.confluence.v1.AttachmentUpdate;
import ai.pipestream.confluence.v1.CommentCreate;
import ai.pipestream.confluence.v1.CommentUpdate;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.CreateBlogPostRequest;
import ai.pipestream.confluence.v1.CreateContentPropertyRequest;
import ai.pipestream.confluence.v1.CreateDatabaseRequest;
import ai.pipestream.confluence.v1.CreateFolderRequest;
import ai.pipestream.confluence.v1.CreateGroupRequest;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.CreateSmartLinkRequest;
import ai.pipestream.confluence.v1.CreateSpacePropertyRequest;
import ai.pipestream.confluence.v1.CreateSpaceRequest;
import ai.pipestream.confluence.v1.CreateWhiteboardRequest;
import ai.pipestream.confluence.v1.DiscoverOptions;
import ai.pipestream.confluence.v1.ExtractOptions;
import ai.pipestream.confluence.v1.FetchOptions;
import ai.pipestream.confluence.v1.UpdateBlogPostRequest;
import ai.pipestream.confluence.v1.UpdateContentPropertyRequest;
import ai.pipestream.confluence.v1.UpdatePageRequest;
import ai.pipestream.confluence.v1.UpdateSpacePropertyRequest;
import ai.pipestream.confluence.v1.UpdateSpaceRequest;
import ai.pipestream.confluence.v1.UploadAttachmentHeader;
import ai.pipestream.confluence.v1.WatchOptions;
import ai.pipestream.confluence.v1.WatchPassDetail;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.KindCapabilities;
import ai.pipestream.integration.v1.KindRole;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Message;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The connector's self-description for the connector platform: one kind per
 * variant of {@link ConfluenceEntity}, with the role and scope of each.
 */
final class ConfluenceKinds {

    /** The connector id every entity ref and the catalog registration carry. */
    static final String CONNECTOR_ID = "confluence";

    /** The kind of a space, the only top-level container. */
    static final String SPACE = "space";

    private static final Set<String> ACCESS_CONTROLS = Set.of("access_chain", "space_access",
            "content_permission", "restriction_state", "space_permission_assignment", "space_role_assignment");
    private static final Set<String> PRINCIPALS = Set.of("user", "group", "space_role");
    private static final Set<String> MEMBERSHIPS = Set.of("group_member");
    private static final Set<String> CONTENT_OF_A_SPACE = Set.of("page", "blog_post", "comment", "attachment",
            "label", "task", "whiteboard", "database", "folder", "custom_content", "smart_link",
            "content_property", "space_property", "like", "ancestor", "version", "operation", "redaction",
            "tree_entry", "database_entry", "database_field_definition");
    private static final Set<String> CONTENT_OF_THE_SITE = Set.of(SPACE, "classification_level", "app_property",
            "data_policy", "admin_key");

    /** The kinds an Extract pass emits. */
    static final Set<String> EXTRACTED = Set.of(SPACE, "page", "blog_post", "comment", "attachment", "label",
            "whiteboard", "database", "folder", "smart_link", "content_property", "space_property",
            "database_entry", "database_field_definition", "content_permission", "restriction_state",
            "access_chain", "space_access", "space_permission_assignment", "space_role_assignment", "user",
            "group", "group_member");

    /** The kinds Fetch reads by id. */
    static final Set<String> FETCHED = Set.of(SPACE, "page", "blog_post", "comment", "attachment", "whiteboard",
            "database", "folder", "smart_link", "label", "content_property", "space_property",
            "content_permission", "restriction_state", "access_chain", "space_access",
            "space_permission_assignment", "space_role_assignment", "user", "group", "group_member");

    /**
     * What Write does for a kind.
     *
     * @param create the patch of a CREATE; null when the kind is not created
     * @param update the patch of an UPDATE; null when the kind is not changed
     * @param content whether a write carries the bytes of the entity
     */
    record Written(Message create, Message update, boolean content) {
    }

    /** The kinds Write creates, changes or deletes; every one of them can be deleted. */
    static final Map<String, Written> WRITTEN = Map.ofEntries(
            Map.entry("page", new Written(CreatePageRequest.getDefaultInstance(),
                    UpdatePageRequest.getDefaultInstance(), false)),
            Map.entry("blog_post", new Written(CreateBlogPostRequest.getDefaultInstance(),
                    UpdateBlogPostRequest.getDefaultInstance(), false)),
            Map.entry("comment", new Written(CommentCreate.getDefaultInstance(),
                    CommentUpdate.getDefaultInstance(), false)),
            Map.entry("attachment", new Written(UploadAttachmentHeader.getDefaultInstance(),
                    AttachmentUpdate.getDefaultInstance(), true)),
            Map.entry("whiteboard", new Written(CreateWhiteboardRequest.getDefaultInstance(), null, false)),
            Map.entry("database", new Written(CreateDatabaseRequest.getDefaultInstance(), null, false)),
            Map.entry("folder", new Written(CreateFolderRequest.getDefaultInstance(), null, false)),
            Map.entry("smart_link", new Written(CreateSmartLinkRequest.getDefaultInstance(), null, false)),
            Map.entry("label", new Written(AddLabelsRequest.getDefaultInstance(), null, false)),
            Map.entry("content_property", new Written(CreateContentPropertyRequest.getDefaultInstance(),
                    UpdateContentPropertyRequest.getDefaultInstance(), false)),
            Map.entry("space_property", new Written(CreateSpacePropertyRequest.getDefaultInstance(),
                    UpdateSpacePropertyRequest.getDefaultInstance(), false)),
            Map.entry(SPACE, new Written(CreateSpaceRequest.getDefaultInstance(),
                    UpdateSpaceRequest.getDefaultInstance(), false)),
            Map.entry("group", new Written(CreateGroupRequest.getDefaultInstance(), null, false)),
            Map.entry("group_member", new Written(AddGroupMemberRequest.getDefaultInstance(), null, false)));

    /** The kinds a pass with security sets {@code Entity.access} on, beside the access controls. */
    private static final Set<String> GUARDED_CONTENT = Set.of(SPACE, "page", "blog_post", "comment", "attachment",
            "label", "whiteboard", "database", "folder", "smart_link", "content_property", "space_property",
            "database_entry", "database_field_definition");
    /** The kinds {@code Entity.parents} of a kind may name. */
    private static final Map<String, List<String>> PARENT_KINDS = Map.ofEntries(
            Map.entry("page", List.of(SPACE, "page", "whiteboard", "database", "folder", "smart_link")),
            Map.entry("whiteboard", List.of(SPACE, "page", "whiteboard", "database", "folder", "smart_link")),
            Map.entry("database", List.of(SPACE, "page", "whiteboard", "database", "folder", "smart_link")),
            Map.entry("folder", List.of(SPACE, "page", "whiteboard", "database", "folder", "smart_link")),
            Map.entry("smart_link", List.of(SPACE, "page", "whiteboard", "database", "folder", "smart_link")),
            Map.entry("blog_post", List.of(SPACE)),
            Map.entry("comment", List.of("page", "blog_post", "comment", "attachment", "custom_content", SPACE)),
            Map.entry("attachment", List.of("page", "blog_post", "custom_content", SPACE)),
            Map.entry("label", List.of("page", "blog_post", SPACE)),
            Map.entry("content_property", List.of("page", "blog_post", SPACE)),
            Map.entry("space_property", List.of(SPACE)),
            Map.entry("database_entry", List.of("database")),
            Map.entry("database_field_definition", List.of("database")),
            Map.entry("content_permission", List.of("page", "blog_post", "whiteboard", "database", "folder")),
            Map.entry("restriction_state", List.of("page", "blog_post", "whiteboard", "database", "folder")),
            Map.entry("access_chain", List.of("page", "blog_post", "whiteboard", "database", "folder")),
            Map.entry("space_access", List.of(SPACE)),
            Map.entry("space_permission_assignment", List.of(SPACE)),
            Map.entry("space_role_assignment", List.of(SPACE)),
            Map.entry("group_member", List.of("group")));

    private ConfluenceKinds() {
    }

    /**
     * Whether entities of a kind live in a space and carry it as their scope.
     *
     * @param kind the kind id
     * @return true for the content and access controls of a space
     */
    static boolean scoped(String kind) {
        return CONTENT_OF_A_SPACE.contains(kind) || ACCESS_CONTROLS.contains(kind);
    }

    /**
     * Whether a pass that reads security sets {@code Entity.access} on a kind.
     *
     * @param kind the kind id
     * @return true for the access controls and the content they guard
     */
    static boolean reportsAccess(String kind) {
        return ACCESS_CONTROLS.contains(kind) || GUARDED_CONTENT.contains(kind);
    }

    /**
     * Builds the connector descriptor.
     *
     * @param version the connector build version; empty when not known
     * @return the descriptor Describe answers with
     */
    static ConnectorDescriptor descriptor(String version) {
        ConnectorDescriptor.Builder descriptor = ConnectorDescriptor.newBuilder()
                .setConnectorId(CONNECTOR_ID)
                .setDisplayName("Confluence Cloud")
                .setVersion(version)
                .setSettingsType(ConnectorSettings.getDescriptor().getFullName())
                .setSecretsType(ConnectorSecrets.getDescriptor().getFullName())
                .addEventTypes(ConfluenceEvent.getDescriptor().getFullName())
                .addEventTypes(WatchPassDetail.getDescriptor().getFullName())
                .addAllCustomActions(ConfluenceActions.declared())
                .setTypes(types());
        for (FieldDescriptor variant : ConfluenceEntity.getDescriptor().getOneofs().get(0).getFields()) {
            descriptor.addKinds(kind(variant));
        }
        return descriptor.build();
    }

    private static EntityKind kind(FieldDescriptor variant) {
        String id = variant.getName();
        EntityKind.Builder kind = EntityKind.newBuilder()
                .setKind(id)
                .setDisplayName(variant.getMessageType().getName())
                .setPayloadType(variant.getMessageType().getFullName())
                .setRole(role(id))
                .setScoped(scoped(id))
                .addAllParentKinds(PARENT_KINDS.getOrDefault(id, List.of()))
                .setCapabilities(capabilities(id))
                .setTopLevel(id.equals(SPACE))
                .setBinary(id.equals("attachment"));
        if (id.equals(SPACE)) {
            kind.addActions(ActionSupport.newBuilder().setAction(Action.ACTION_DISCOVER)
                    .setOptionsType(DiscoverOptions.getDescriptor().getFullName()));
        }
        if (EXTRACTED.contains(id)) {
            kind.addActions(ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT)
                    .setOptionsType(ExtractOptions.getDescriptor().getFullName()));
        }
        if (EXTRACTED.contains(id)) {
            kind.addActions(ActionSupport.newBuilder().setAction(Action.ACTION_WATCH)
                    .setOptionsType(WatchOptions.getDescriptor().getFullName()));
        }
        if (FETCHED.contains(id)) {
            kind.addActions(ActionSupport.newBuilder().setAction(Action.ACTION_FETCH)
                    .setOptionsType(FetchOptions.getDescriptor().getFullName()));
        }
        if (WRITTEN.containsKey(id)) {
            kind.addActions(ActionSupport.newBuilder().setAction(Action.ACTION_WRITE));
        }
        return kind.build();
    }

    private static KindCapabilities capabilities(String kind) {
        KindCapabilities.Builder capabilities = KindCapabilities.newBuilder().setReportsAccess(reportsAccess(kind));
        Written written = WRITTEN.get(kind);
        if (written != null) {
            capabilities.setSupportsCreate(written.create() != null)
                    .setSupportsDelete(true)
                    .setSupportsContentWrite(written.content());
            if (written.create() != null) {
                capabilities.setCreateType(written.create().getDescriptorForType().getFullName());
            }
            if (written.update() != null) {
                capabilities.setWriteType(written.update().getDescriptorForType().getFullName());
            }
        }
        return capabilities.build();
    }

    /**
     * The role of a kind.
     *
     * @param kind the kind id
     * @return its role
     * @throws IllegalStateException when the kind has none
     */
    static KindRole role(String kind) {
        if (ACCESS_CONTROLS.contains(kind)) {
            return KindRole.KIND_ROLE_ACCESS_CONTROL;
        }
        if (PRINCIPALS.contains(kind)) {
            return KindRole.KIND_ROLE_PRINCIPAL;
        }
        if (MEMBERSHIPS.contains(kind)) {
            return KindRole.KIND_ROLE_MEMBERSHIP;
        }
        if (CONTENT_OF_A_SPACE.contains(kind) || CONTENT_OF_THE_SITE.contains(kind)) {
            return KindRole.KIND_ROLE_CONTENT;
        }
        throw new IllegalStateException("ConfluenceEntity variant " + kind + " has no role in ConfluenceKinds");
    }

    private static FileDescriptorSet types() {
        Map<String, FileDescriptor> files = new LinkedHashMap<>();
        collect(ConfluenceEntity.getDescriptor().getFile(), files);
        collect(ConnectorSettings.getDescriptor().getFile(), files);
        collect(ConfluenceEvent.getDescriptor().getFile(), files);
        ConfluenceActions.types().forEach(type -> collect(type.getFile(), files));
        FileDescriptorSet.Builder set = FileDescriptorSet.newBuilder();
        files.values().forEach(file -> set.addFile(file.toProto()));
        return set.build();
    }

    private static void collect(FileDescriptor file, Map<String, FileDescriptor> files) {
        if (files.containsKey(file.getName())) {
            return;
        }
        for (FileDescriptor dependency : file.getDependencies()) {
            collect(dependency, files);
        }
        files.put(file.getName(), file);
    }
}
