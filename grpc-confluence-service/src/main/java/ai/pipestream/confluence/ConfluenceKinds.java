package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.DiscoverOptions;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.KindRole;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import java.util.LinkedHashMap;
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

    private ConfluenceKinds() {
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
                .setScoped(CONTENT_OF_A_SPACE.contains(id) || ACCESS_CONTROLS.contains(id))
                .setTopLevel(id.equals(SPACE))
                .setBinary(id.equals("attachment"));
        if (id.equals(SPACE)) {
            kind.addActions(ActionSupport.newBuilder().setAction(Action.ACTION_DISCOVER)
                    .setOptionsType(DiscoverOptions.getDescriptor().getFullName()));
        }
        return kind.build();
    }

    private static KindRole role(String kind) {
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
