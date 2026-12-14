package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ParentContentType;
import ai.pipestream.integration.v1.AclCompleteness;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityRef;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/**
 * Turns a record the crawler emits into the connector platform's entity
 * envelope: identity, scope, parents, access and the typed payload.
 */
final class ConfluenceEntities {

    private static final Set<String> OWNERS = Set.of("page", "blog_post", "whiteboard", "database", "folder");
    private static final Set<String> ON_A_CONTENT_ITEM = Set.of("comment", "attachment", "label",
            "content_property", "database_entry", "database_field_definition");

    private ConfluenceEntities() {
    }

    /**
     * The kind id of a record: the name of the variant it holds.
     *
     * @param record the record
     * @return the kind id
     * @throws IllegalArgumentException when the record holds no variant
     */
    static String kind(ConfluenceEntity record) {
        return variant(record).getName();
    }

    /**
     * The platform identity of a record.
     *
     * @param connectionId the catalog connection the record was read through
     * @param record the record
     * @param origin the space and content item the crawler read it under
     * @return its entity ref
     * @throws IllegalStateException when a property was read under no owner
     */
    static EntityRef ref(String connectionId, ConfluenceEntity record, ChangeSink.Origin origin) {
        String kind = kind(record);
        return ref(connectionId, kind, nativeId(kind, record.getEntityId(), origin));
    }

    /**
     * The native id of a record. Confluence reads a property only through
     * the item or space it is set on, so a property's native id names that
     * owner before the property's own id. Every other kind keeps the id of
     * its record.
     *
     * @param kind the record's kind
     * @param recordId the record's entity id
     * @param origin the space and content item the crawler read the record under
     * @return the native id
     * @throws IllegalStateException when a property was read under no owner
     */
    static String nativeId(String kind, String recordId, ChangeSink.Origin origin) {
        return switch (kind) {
            case "content_property" -> {
                if (origin.ownerId().isEmpty()) {
                    throw new IllegalStateException("content_property " + recordId + " was read under no item");
                }
                yield propertyId(platformKind(origin.ownerKind()), origin.ownerId(), recordId);
            }
            case "space_property" -> {
                if (origin.spaceId().isEmpty()) {
                    throw new IllegalStateException("space_property " + recordId + " was read under no space");
                }
                yield propertyId(ConfluenceKinds.SPACE, origin.spaceId(), recordId);
            }
            default -> recordId;
        };
    }

    /**
     * The native id of a label on a page or blog post.
     *
     * @param ownerKind the kind of the item the label is on
     * @param ownerId the id of that item
     * @param labelId the label's own id
     * @return {@code <owner>/label/<labelId>}, the owner as {@code page:<id>} or {@code blogpost:<id>}
     */
    static String labelId(String ownerKind, String ownerId, String labelId) {
        return new Container(ownerKind, ownerId).owner() + "/label/" + labelId;
    }

    /**
     * The native id of a property.
     *
     * @param ownerKind the kind of the item or space the property is set on
     * @param ownerId the id of that item or space
     * @param propertyId the property's own id
     * @return {@code <owner>/property/<propertyId>}, the owner as {@code page:<id>},
     *         {@code blogpost:<id>} or {@code space:<id>}
     */
    static String propertyId(String ownerKind, String ownerId, String propertyId) {
        return new Container(ownerKind, ownerId).owner() + "/property/" + propertyId;
    }

    /**
     * The platform identity of a content item or principal by its kind and id.
     *
     * @param connectionId the catalog connection
     * @param kind the platform kind
     * @param id the item's id
     * @return its entity ref
     */
    static EntityRef item(String connectionId, String kind, String id) {
        return ref(connectionId, kind, id);
    }

    /**
     * The platform identity of a space.
     *
     * @param connectionId the catalog connection
     * @param spaceId the space id
     * @return the space's entity ref
     */
    static EntityRef space(String connectionId, String spaceId) {
        return ref(connectionId, ConfluenceKinds.SPACE, spaceId);
    }

    /**
     * Builds the envelope of a record.
     *
     * @param connectionId the catalog connection the record was read through
     * @param record the record as the crawler emitted it
     * @param origin the space and content item the crawler read it under
     * @param security whether the pass read access control; without it the
     *        envelope carries no access
     * @param partial whether the pass read less than the canonical payload
     * @return the entity, with {@link #revision(Entity)} as its revision
     * @throws IllegalStateException when a record of a kind that lives in a
     *         space names no space
     */
    static Entity toEntity(String connectionId, ConfluenceEntity record, ChangeSink.Origin origin,
            boolean security, boolean partial) {
        FieldDescriptor variant = variant(record);
        String kind = variant.getName();
        Message payload = (Message) record.getField(variant);
        String spaceId = !origin.spaceId().isEmpty() ? origin.spaceId() : text(payload, "space_id");
        Entity.Builder entity = Entity.newBuilder()
                .setRef(ref(connectionId, kind, nativeId(kind, record.getEntityId(), origin)))
                .setTitle(title(payload))
                .setSourceUri(text(payload, "web_url"))
                .setPayload(pack(payload))
                .setPartial(partial);
        if (record.hasIngestedAt()) {
            entity.setObservedAt(record.getIngestedAt());
        }
        Timestamp modified = modified(payload);
        if (modified != null) {
            entity.setModifiedAt(modified);
        }
        if (ConfluenceKinds.scoped(kind)) {
            if (spaceId.isEmpty()) {
                throw new IllegalStateException(kind + " " + record.getEntityId() + " was read under no space");
            }
            entity.setScope(space(connectionId, spaceId));
        }
        Container container = container(kind, record, payload, origin);
        if (container != null) {
            entity.addParents(ref(connectionId, container.kind(), container.id()));
        } else if (ConfluenceKinds.scoped(kind)) {
            entity.addParents(space(connectionId, spaceId));
        } else if (kind.equals("group_member")) {
            entity.addParents(ref(connectionId, "group", text(payload, "group_id")));
        }
        if (kind.equals("attachment")) {
            Attachment attachment = (Attachment) payload;
            Content.Builder content = Content.newBuilder()
                    .setMediaType(attachment.getMediaType())
                    .setSizeBytes(attachment.getFileSize());
            if (!attachment.getDownloadUrl().isEmpty()) {
                content.setReference(attachment.getDownloadUrl());
            }
            entity.setContent(content);
        }
        entity.setRevisionId(revision(entity.build()));
        if (security) {
            EntityAccess access = access(connectionId, kind, record, container, spaceId);
            if (access != null) {
                entity.setAccess(access);
            }
        }
        return entity.build();
    }

    /**
     * The revision of an envelope: the SHA-256 of everything in it that a
     * second read of the same state of the site repeats. When it was
     * observed, its access, where its bytes are and whether it is partial
     * are left out.
     *
     * @param entity the envelope
     * @return the revision, in lowercase hex
     */
    static String revision(Entity entity) {
        Entity.Builder stable = entity.toBuilder().clearRevisionId().clearPreviousRevisionId()
                .clearFingerprint().clearObservedAt().clearAccess().clearAttributes().clearPartial();
        if (stable.getContent().hasReference()) {
            stable.setContent(stable.getContent().toBuilder().clearReference());
        }
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(deterministic(stable.build()).toByteArray()));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** A payload as an {@code Any} whose bytes are the same for equal messages. */
    private static Any pack(Message payload) {
        return Any.newBuilder()
                .setTypeUrl("type.googleapis.com/" + payload.getDescriptorForType().getFullName())
                .setValue(deterministic(payload))
                .build();
    }

    private static ByteString deterministic(Message message) {
        ByteString.Output bytes = ByteString.newOutput(message.getSerializedSize());
        CodedOutputStream out = CodedOutputStream.newInstance(bytes);
        out.useDeterministicSerialization();
        try {
            message.writeTo(out);
            out.flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteString();
    }

    /**
     * The record without the bodies a metadata-only pass leaves out.
     *
     * @param record the record
     * @return the record with the body of a page, blog post or comment cleared
     */
    static ConfluenceEntity withoutBody(ConfluenceEntity record) {
        return switch (record.getEntityCase()) {
            case PAGE -> record.toBuilder().setPage(record.getPage().toBuilder().clearBody()).build();
            case BLOG_POST -> record.toBuilder().setBlogPost(record.getBlogPost().toBuilder().clearBody()).build();
            case COMMENT -> record.toBuilder().setComment(record.getComment().toBuilder().clearBody()).build();
            default -> record;
        };
    }

    /**
     * Whether a record holds a body a metadata-only pass leaves out.
     *
     * @param record the record
     * @return true for a page, blog post or comment with a body
     */
    static boolean hasBody(ConfluenceEntity record) {
        return switch (record.getEntityCase()) {
            case PAGE -> record.getPage().hasBody();
            case BLOG_POST -> record.getBlogPost().hasBody();
            case COMMENT -> record.getComment().hasBody();
            default -> false;
        };
    }

    /** The content item or space a record hangs on; its kind is a platform kind id. */
    private record Container(String kind, String id) {

        /** The prefix of the entity ids of the records the crawler keys under this item. */
        String owner() {
            return (kind.equals("blog_post") ? "blogpost" : kind) + ":" + id;
        }
    }

    /** What the record hangs on; null for a record directly in its space or in none. */
    private static Container container(String kind, ConfluenceEntity record, Message payload,
            ChangeSink.Origin origin) {
        return switch (kind) {
            case "page", "whiteboard", "database", "folder", "smart_link" -> parentContent(payload);
            case "comment" -> {
                Comment comment = (Comment) payload;
                yield first("comment", comment.getParentCommentId(), "page", comment.getPageId(),
                        "blog_post", comment.getBlogPostId(), "attachment", comment.getAttachmentId(),
                        "custom_content", comment.getCustomContentId());
            }
            case "attachment" -> {
                Attachment attachment = (Attachment) payload;
                yield first("page", attachment.getPageId(), "blog_post", attachment.getBlogPostId(),
                        "custom_content", attachment.getCustomContentId());
            }
            case "label", "content_property" -> origin.ownerId().isEmpty() ? null
                    : new Container(platformKind(origin.ownerKind()), origin.ownerId());
            case "database_entry", "database_field_definition", "content_permission", "restriction_state",
                    "access_chain" -> keyedUnder(record.getEntityId());
            default -> null;
        };
    }

    private static Container parentContent(Message payload) {
        String id = text(payload, "parent_id");
        FieldDescriptor type = payload.getDescriptorForType().findFieldByName("parent_type");
        if (id.isEmpty() || type == null) {
            return null;
        }
        ParentContentType parent = ParentContentType.forNumber(
                ((EnumValueDescriptor) payload.getField(type)).getNumber());
        if (parent == null) {
            return null;
        }
        return switch (parent) {
            case PARENT_CONTENT_TYPE_PAGE -> new Container("page", id);
            case PARENT_CONTENT_TYPE_WHITEBOARD -> new Container("whiteboard", id);
            case PARENT_CONTENT_TYPE_DATABASE -> new Container("database", id);
            case PARENT_CONTENT_TYPE_FOLDER -> new Container("folder", id);
            case PARENT_CONTENT_TYPE_EMBED -> new Container("smart_link", id);
            default -> null;
        };
    }

    /** The item an entity id of the form {@code <kind>:<id>/...} is keyed under; null for a space. */
    private static Container keyedUnder(String entityId) {
        int slash = entityId.indexOf('/');
        int colon = entityId.indexOf(':');
        if (colon <= 0 || slash <= colon + 1) {
            return null;
        }
        String kind = platformKind(entityId.substring(0, colon));
        return kind.equals(ConfluenceKinds.SPACE) ? null : new Container(kind, entityId.substring(colon + 1, slash));
    }

    private static Container first(String... kindsAndIds) {
        for (int i = 0; i < kindsAndIds.length; i += 2) {
            if (!kindsAndIds[i + 1].isEmpty()) {
                return new Container(kindsAndIds[i], kindsAndIds[i + 1]);
            }
        }
        return null;
    }

    /** The platform kind id of a kind as entity ids and the REST API name it. */
    private static String platformKind(String named) {
        return switch (named) {
            case "blogpost" -> "blog_post";
            case "embed" -> "smart_link";
            default -> named;
        };
    }

    /**
     * Who can read the record, by reference: the access chain of the content
     * item it is or hangs on and the grants of its space. UNAVAILABLE when
     * the pass knows no chain for it. Null for principals and memberships.
     */
    private static EntityAccess access(String connectionId, String kind, ConfluenceEntity record,
            Container container, String spaceId) {
        boolean refused = record.getSecurityCompleteness()
                == ai.pipestream.sync.v1.AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE;
        switch (ConfluenceKinds.role(kind)) {
            case KIND_ROLE_ACCESS_CONTROL:
                return EntityAccess.newBuilder().setCompleteness(completeness(!refused)).build();
            case KIND_ROLE_CONTENT:
                break;
            default:
                return null;
        }
        if (!ConfluenceKinds.reportsAccess(kind)) {
            return null;
        }
        EntityAccess.Builder access = EntityAccess.newBuilder();
        Container owner = owner(kind, record, container);
        boolean known = owner != null || kind.equals(ConfluenceKinds.SPACE) || kind.equals("space_property");
        if (owner != null) {
            access.addControls(ref(connectionId, "access_chain", owner.owner() + "/access"));
        }
        String space = kind.equals(ConfluenceKinds.SPACE) ? record.getEntityId() : spaceId;
        if (!space.isEmpty()) {
            access.addControls(ref(connectionId, "space_access", "space:" + space + "/access"));
        }
        return access.setCompleteness(completeness(known && !refused && !space.isEmpty())).build();
    }

    /**
     * The content item whose access chain guards the record: the record
     * itself, the page or blog post a comment or an attachment is on (also
     * for a reply to a comment), or what the record hangs on. Null when
     * that is not an item with a chain.
     */
    private static Container owner(String kind, ConfluenceEntity record, Container container) {
        if (OWNERS.contains(kind)) {
            return new Container(kind, record.getEntityId());
        }
        Container on = switch (record.getEntityCase()) {
            case COMMENT -> first("page", record.getComment().getPageId(),
                    "blog_post", record.getComment().getBlogPostId());
            case ATTACHMENT -> first("page", record.getAttachment().getPageId(),
                    "blog_post", record.getAttachment().getBlogPostId());
            default -> ON_A_CONTENT_ITEM.contains(kind) ? container : null;
        };
        return on != null && OWNERS.contains(on.kind()) ? on : null;
    }

    private static AclCompleteness completeness(boolean complete) {
        return complete ? AclCompleteness.ACL_COMPLETENESS_COMPLETE : AclCompleteness.ACL_COMPLETENESS_UNAVAILABLE;
    }

    private static EntityRef ref(String connectionId, String kind, String nativeId) {
        return EntityRef.newBuilder()
                .setConnectorId(ConfluenceKinds.CONNECTOR_ID)
                .setConnectionId(connectionId)
                .setKind(kind)
                .setNativeId(nativeId)
                .build();
    }

    private static FieldDescriptor variant(ConfluenceEntity record) {
        FieldDescriptor variant = record.getOneofFieldDescriptor(
                ConfluenceEntity.getDescriptor().getOneofs().get(0));
        if (variant == null) {
            throw new IllegalArgumentException("record " + record.getEntityId() + " holds no entity");
        }
        return variant;
    }

    private static String title(Message payload) {
        for (String name : List.of("title", "name", "display_name")) {
            String value = text(payload, name);
            if (!value.isEmpty()) {
                return value;
            }
        }
        return "";
    }

    /** The value of a string field of the payload; empty when the type has no such field. */
    private static String text(Message payload, String name) {
        FieldDescriptor field = payload.getDescriptorForType().findFieldByName(name);
        if (field == null || field.getJavaType() != FieldDescriptor.JavaType.STRING || field.isRepeated()) {
            return "";
        }
        return (String) payload.getField(field);
    }

    /** When the payload's current version was made; null when it has none. */
    private static Timestamp modified(Message payload) {
        FieldDescriptor version = payload.getDescriptorForType().findFieldByName("version");
        if (version == null || version.getJavaType() != FieldDescriptor.JavaType.MESSAGE || version.isRepeated()
                || !payload.hasField(version)) {
            return null;
        }
        Message value = (Message) payload.getField(version);
        FieldDescriptor created = value.getDescriptorForType().findFieldByName("created_at");
        if (created == null || created.getJavaType() != FieldDescriptor.JavaType.MESSAGE
                || !created.getMessageType().getFullName().equals(Timestamp.getDescriptor().getFullName())
                || !value.hasField(created)) {
            return null;
        }
        return (Timestamp) value.getField(created);
    }
}
