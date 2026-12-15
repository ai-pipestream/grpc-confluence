package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AddGroupMemberRequest;
import ai.pipestream.confluence.v1.AddLabelsRequest;
import ai.pipestream.confluence.v1.AddLabelsResponse;
import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.AttachmentUpdate;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.BlogPostContentStatus;
import ai.pipestream.confluence.v1.Body;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.CommentCreate;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.CommentUpdate;
import ai.pipestream.confluence.v1.ContentBody;
import ai.pipestream.confluence.v1.ContentProperty;
import ai.pipestream.confluence.v1.ContentRef;
import ai.pipestream.confluence.v1.ContentStatus;
import ai.pipestream.confluence.v1.ContentType;
import ai.pipestream.confluence.v1.CreateContentPropertyRequest;
import ai.pipestream.confluence.v1.CreateContentPropertyResponse;
import ai.pipestream.confluence.v1.CreateGroupResponse;
import ai.pipestream.confluence.v1.CreateSpacePropertyRequest;
import ai.pipestream.confluence.v1.CreateSpacePropertyResponse;
import ai.pipestream.confluence.v1.CreateSpaceResponse;
import ai.pipestream.confluence.v1.DeleteAttachmentRequest;
import ai.pipestream.confluence.v1.DeleteBlogPostRequest;
import ai.pipestream.confluence.v1.DeleteContentPropertyRequest;
import ai.pipestream.confluence.v1.DeleteDatabaseRequest;
import ai.pipestream.confluence.v1.DeleteFolderRequest;
import ai.pipestream.confluence.v1.DeleteFooterCommentRequest;
import ai.pipestream.confluence.v1.DeleteGroupRequest;
import ai.pipestream.confluence.v1.DeleteInlineCommentRequest;
import ai.pipestream.confluence.v1.DeletePageRequest;
import ai.pipestream.confluence.v1.DeleteSmartLinkRequest;
import ai.pipestream.confluence.v1.DeleteSpacePropertyRequest;
import ai.pipestream.confluence.v1.DeleteSpaceRequest;
import ai.pipestream.confluence.v1.DeleteSpaceResponse;
import ai.pipestream.confluence.v1.DeleteWhiteboardRequest;
import ai.pipestream.confluence.v1.FetchOptions;
import ai.pipestream.confluence.v1.InlineCommentResolutionStatus;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.PropertyKey;
import ai.pipestream.confluence.v1.RemoveGroupMemberRequest;
import ai.pipestream.confluence.v1.RemoveLabelRequest;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceProperty;
import ai.pipestream.confluence.v1.SpaceStatus;
import ai.pipestream.confluence.v1.SpaceType;
import ai.pipestream.confluence.v1.StorageBody;
import ai.pipestream.confluence.v1.UpdateAttachmentPropertiesRequest;
import ai.pipestream.confluence.v1.UpdateBlogPostRequest;
import ai.pipestream.confluence.v1.UpdateContentPropertyRequest;
import ai.pipestream.confluence.v1.UpdateFooterCommentRequest;
import ai.pipestream.confluence.v1.UpdateInlineCommentRequest;
import ai.pipestream.confluence.v1.UpdatePageRequest;
import ai.pipestream.confluence.v1.UpdatePageTitleRequest;
import ai.pipestream.confluence.v1.UpdateSpacePropertyRequest;
import ai.pipestream.confluence.v1.UpdateSpaceRequest;
import ai.pipestream.confluence.v1.UploadAttachmentHeader;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FieldFitPolicy;
import ai.pipestream.integration.v1.FitPolicy;
import ai.pipestream.integration.v1.WriteHeader;
import ai.pipestream.integration.v1.WriteNote;
import ai.pipestream.integration.v1.WriteNoteCase;
import ai.pipestream.integration.v1.WriteOperation;
import ai.pipestream.integration.v1.WriteReceipt;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.JsonNode;
import ai.pipestream.sync.v1.ConnectionOutput;
import java.io.OutputStream;
import java.io.Serial;

/**
 * One write of the connector platform's Write stream: checks the header
 * against its kind, reads the target or the parent, makes the change with
 * the connector's own typed write, and reads the entity again so that the
 * receipt carries the revision a later pass sends for it.
 */
final class ConfluenceWrite {

    /** The waits before each further attempt to read an entity back that Confluence does not serve yet. */
    private static final List<Duration> READ_BACK_WAITS =
            List.of(Duration.ofMillis(300), Duration.ofSeconds(1), Duration.ofSeconds(2));

    /** The field of a comment's create request that names a parent of each kind. */
    private static final Map<String, String> COMMENT_PARENT_FIELDS = Map.of("page", "page_id",
            "blog_post", "blog_post_id", "comment", "parent_comment_id", "attachment", "attachment_id",
            "custom_content", "custom_content_id");
    private static final Set<String> TREE_PARENTS =
            Set.of(ConfluenceKinds.SPACE, "page", "whiteboard", "database", "folder", "smart_link");
    /** The kinds an entity of each written kind is created under; none for a space or a group. */
    private static final Map<String, Set<String>> CREATED_UNDER = Map.ofEntries(
            Map.entry("page", TREE_PARENTS), Map.entry("whiteboard", TREE_PARENTS),
            Map.entry("database", TREE_PARENTS), Map.entry("folder", TREE_PARENTS),
            Map.entry("smart_link", TREE_PARENTS),
            Map.entry("blog_post", Set.of(ConfluenceKinds.SPACE)),
            Map.entry("comment", COMMENT_PARENT_FIELDS.keySet()),
            Map.entry("attachment", Set.of("page", "blog_post", "custom_content")),
            // A pass reads the labels and properties of pages and blog posts alone.
            Map.entry("label", Set.of("page", "blog_post")),
            Map.entry("content_property", Set.of("page", "blog_post")),
            Map.entry("space_property", Set.of(ConfluenceKinds.SPACE)),
            Map.entry("group_member", Set.of("group")),
            Map.entry(ConfluenceKinds.SPACE, Set.of()),
            Map.entry("group", Set.of()));

    /** A write that was refused or failed, as the status its response carries. */
    static final class Refused extends RuntimeException {
        @Serial
        private static final long serialVersionUID = 1L;

        private final transient com.google.rpc.Status status;

        Refused(Status.Code code, String reason, String message) {
            super(message);
            this.status = ConnectorErrors.status(code, reason, message);
        }

        /** The status of the write's response. */
        com.google.rpc.Status status() {
            return status;
        }
    }

    private final String connectionId;
    private final ConfluenceHandlers.Session session;
    private final InstantSource clock;
    private final ConfluenceTreeAction tasks;

    /**
     * Creates the writer of one connection.
     *
     * @param connectionId the catalog connection the writes name
     * @param config the connection's site, credentials and defaults
     * @param client the connection's REST client
     * @param mapper the connection's response mapper
     * @param clock the time source
     * @param poller the wait for a background task of Confluence (a space delete)
     */
    ConfluenceWrite(String connectionId, ConfluenceConnectorConfig config, ConfluenceClient client,
            ConfluenceMapper mapper, InstantSource clock, TaskPoller poller) {
        this.connectionId = connectionId;
        this.session = new ConfluenceHandlers.Session(connectionId, config, client, mapper,
                ConnectionOutput.getDefaultInstance());
        this.clock = clock;
        this.tasks = new ConfluenceTreeAction(client, config.pageSize(), poller);
    }

    /**
     * The site's attachment size limit.
     *
     * @return the limit in bytes; 0 when it is not known
     */
    long maxContentBytes() {
        return session.config().maxAttachmentBytes();
    }

    /**
     * Runs one write.
     *
     * @param header the write
     * @param createdParent the entity an earlier write of the stream created
     *        and this CREATE goes under; null when the header names the parent
     * @param content the bytes of the write; null when it carries none
     * @return the receipt
     * @throws IOException when Confluence refuses or cannot be reached
     * @throws InterruptedException when the calling thread is interrupted
     * @throws Refused when the write cannot be made as asked
     */
    WriteReceipt run(WriteHeader header, EntityRef createdParent, InputStream content)
            throws IOException, InterruptedException {
        if (header.hasSourceOfRecord()) {
            throw unsupported("this connector writes no source-of-record marker; leave source_of_record unset");
        }
        return switch (header.getOperation()) {
            case WRITE_OPERATION_CREATE -> create(header, createdParent, content);
            case WRITE_OPERATION_DELETE -> delete(header, content);
            case WRITE_OPERATION_UNSPECIFIED, WRITE_OPERATION_UPDATE -> update(header, content);
            case UNRECOGNIZED -> throw invalid("operation is a value this connector does not know");
        };
    }

    /**
     * The status of a failed write.
     *
     * @param failure what {@link #run} threw
     * @param operation the operation of the write
     * @return the status of the write's response, with the contract's reason where it names one
     */
    static com.google.rpc.Status status(Throwable failure, WriteOperation operation) {
        if (failure instanceof Refused refused) {
            return refused.status();
        }
        if (failure instanceof ConfluenceApiException api) {
            String message = String.valueOf(api.getMessage());
            switch (api.status()) {
                case 400:
                    return ConnectorErrors.status(Status.Code.INVALID_ARGUMENT, ConnectorErrors.WRITE_INVALID_PATCH,
                            message);
                case 404:
                    return ConnectorErrors.status(Status.Code.NOT_FOUND, ConnectorErrors.WRITE_TARGET_MISSING,
                            message);
                case 409:
                    if (operation != WriteOperation.WRITE_OPERATION_CREATE) {
                        return ConnectorErrors.status(Status.Code.FAILED_PRECONDITION,
                                ConnectorErrors.WRITE_CONFLICT, message);
                    }
                    break;
                default:
                    break;
            }
        }
        if (failure instanceof StatusRuntimeException rejected
                && rejected.getStatus().getCode() == Status.Code.INVALID_ARGUMENT
                && StatusProto.fromThrowable(rejected).getDetailsCount() == 0) {
            // The connector's own check of a request built from the patch.
            return ConnectorErrors.status(Status.Code.INVALID_ARGUMENT, ConnectorErrors.WRITE_INVALID_PATCH,
                    String.valueOf(rejected.getStatus().getDescription()));
        }
        return StatusProto.fromThrowable(ConnectorErrors.of(failure));
    }

    // ======================================================================
    // CREATE
    // ======================================================================

    private WriteReceipt create(WriteHeader header, EntityRef createdParent, InputStream content)
            throws IOException, InterruptedException {
        if (header.hasTarget()) {
            throw invalid("target must be unset on a CREATE; parent names where the entity goes");
        }
        if (!header.getExpectedRevisionId().isEmpty()) {
            throw invalid("expected_revision_id has no meaning on a CREATE");
        }
        if (!header.hasPatch()) {
            throw invalidPatch("a CREATE needs a patch");
        }
        String kind = createdKind(header.getPatch());
        ConfluenceKinds.Written written = ConfluenceKinds.WRITTEN.get(kind);
        if (written.content() != (content != null)) {
            throw content == null ? invalid("a CREATE of kind " + kind + " needs content")
                    : unsupported("kind " + kind + " takes no content");
        }
        EntityRef parent = createdParent != null ? createdParent : header.hasParent() ? header.getParent() : null;
        if (CREATED_UNDER.get(kind).isEmpty()) {
            if (parent != null) {
                throw invalid("a " + kind + " is created under nothing; leave parent and parent_write_id unset");
            }
            return createTopLevel(header, kind);
        }
        if (parent == null) {
            throw invalid("a CREATE needs parent or parent_write_id");
        }
        checkRef(parent, "parent");
        if (!CREATED_UNDER.get(kind).contains(parent.getKind())) {
            throw invalid("kind " + kind + " is not created under kind " + parent.getKind() + "; it goes under one of "
                    + CREATED_UNDER.get(kind).stream().sorted().toList());
        }
        checkId(parent, "parent");
        WriteReceipt.Builder receipt = receipt(header);
        Given given;
        String id;
        switch (kind) {
            case "comment" -> {
                Message request = commentCreate(unpack(header.getPatch(), CommentCreate.class), parent);
                if (header.getDryRun()) {
                    read(parent, "parent");
                    return receipt.setReceipt("dry run: would create a comment under " + label(parent)).build();
                }
                given = new Given("", (ContentBody) field(request, "body"));
                id = created(ConfluenceWriter.OPS.get(request.getClass()).apply(session, request));
            }
            case "attachment" -> {
                return createAttachment(header, parent, content, receipt);
            }
            case "label", "content_property", "space_property", "group_member" -> {
                Message request = onOwner(header.getPatch(), kind, parent);
                if (header.getDryRun()) {
                    read(parent, "parent");
                    return receipt.setReceipt("dry run: would create a " + kind + " on " + label(parent)).build();
                }
                Message answered = ConfluenceWriter.OPS.get(request.getClass()).apply(session, request);
                given = Given.NONE;
                id = createdOn(kind, parent, request, answered);
            }
            default -> {
                Message request = placed(unpackAs(header.getPatch(), written.create()), kind, parent,
                        header.getDryRun());
                if (header.getDryRun()) {
                    return receipt.setReceipt("dry run: would create a " + kind + " under " + label(parent)).build();
                }
                given = new Given(text(request, "title"),
                        has(request, "body") ? (ContentBody) field(request, "body") : null);
                id = created(ConfluenceWriter.OPS.get(request.getClass()).apply(session, request));
            }
        }
        return written(receipt, kind, id, "created " + kind + " " + id + " under " + label(parent), given);
    }

    /** Uploads a new attachment to {@code parent}. */
    private WriteReceipt createAttachment(WriteHeader header, EntityRef parent, InputStream content,
            WriteReceipt.Builder receipt) throws IOException, InterruptedException {
        UploadAttachmentHeader patch = unpack(header.getPatch(), UploadAttachmentHeader.class);
        requireEmpty(patch, "connection_id");
        same(patch, "content_id", parent.getNativeId());
        if (!patch.getAttachmentId().isEmpty()) {
            throw invalidPatch("attachment_id must be empty on a CREATE");
        }
        if (header.getDryRun()) {
            read(parent, "parent");
            long bytes = drain(content);
            return receipt.setContentBytes(bytes)
                    .setReceipt("dry run: would attach " + patch.getFileName() + " to " + label(parent))
                    .build();
        }
        Counted counted = new Counted(content);
        Attachment stored = upload(patch.getReplaceExisting() ? "PUT" : "POST",
                WriteRequests.attachmentUploadPath(parent.getNativeId()), patch, patch.getFileName(),
                mediaType(patch.getMediaType(), header, ""), counted);
        receipt.setContentBytes(counted.count);
        String id = stored.getId();
        return written(receipt, "attachment", id, "created attachment " + id + " under " + label(parent),
                new Given("", null));
    }

    /** The kind a patch creates: the one whose create type it is. */
    private static String createdKind(Any patch) {
        for (Map.Entry<String, ConfluenceKinds.Written> entry : ConfluenceKinds.WRITTEN.entrySet()) {
            if (entry.getValue().create() != null && isA(patch, entry.getValue().create())) {
                return entry.getKey();
            }
        }
        throw invalidPatch("patch type " + patch.getTypeUrl() + " creates no kind of this connector");
    }

    /** A CREATE of a space or a group, which have no parent. */
    private WriteReceipt createTopLevel(WriteHeader header, String kind) throws IOException, InterruptedException {
        WriteReceipt.Builder receipt = receipt(header);
        Message request = unpackAs(header.getPatch(), ConfluenceKinds.WRITTEN.get(kind).create());
        requireEmpty(request, "connection_id");
        String name = text(request, "name");
        if (name.isBlank()) {
            throw invalidPatch("name is required");
        }
        if (header.getDryRun()) {
            return receipt.setReceipt("dry run: would create the " + kind + " " + name).build();
        }
        Message answered = ConfluenceWriter.OPS.get(request.getClass()).apply(session, request);
        String id = kind.equals("group") ? ((CreateGroupResponse) answered).getGroup().getId()
                : ((CreateSpaceResponse) answered).getSpace().getId();
        return written(receipt, kind, id, "created " + kind + " " + id, new Given(name, null));
    }

    /**
     * The create request of a label, a property or a group member with the
     * item, space or group it goes on set from the write's parent.
     */
    private static Message onOwner(Any patch, String kind, EntityRef parent) {
        String owner = parent.getNativeId();
        return switch (kind) {
            case "label" -> {
                AddLabelsRequest request = unpack(patch, AddLabelsRequest.class);
                requireEmpty(request, "connection_id");
                same(request, "content_id", owner);
                if (request.getLabelsCount() != 1) {
                    throw invalidPatch("a CREATE of a label names one label in labels, not "
                            + request.getLabelsCount());
                }
                yield request.toBuilder().setContentId(owner).build();
            }
            case "content_property" -> {
                CreateContentPropertyRequest request = unpack(patch, CreateContentPropertyRequest.class);
                requireEmpty(request, "connection_id");
                yield request.toBuilder().setContent(content(request.getContent(), parent.getKind(), owner)).build();
            }
            case "space_property" -> {
                CreateSpacePropertyRequest request = unpack(patch, CreateSpacePropertyRequest.class);
                requireEmpty(request, "connection_id");
                same(request, "space_id", owner);
                yield request.toBuilder().setSpaceId(owner).build();
            }
            default -> {
                AddGroupMemberRequest request = unpack(patch, AddGroupMemberRequest.class);
                requireEmpty(request, "connection_id");
                same(request, "group_id", owner);
                if (request.getAccountId().isBlank()) {
                    throw invalidPatch("account_id is required");
                }
                yield request.toBuilder().setGroupId(owner).build();
            }
        };
    }

    /** The native id of the label, property or member a create request made on its parent. */
    private static String createdOn(String kind, EntityRef parent, Message request, Message answered) {
        String owner = parent.getNativeId();
        return switch (kind) {
            case "label" -> {
                String name = ((AddLabelsRequest) request).getLabels(0).getName();
                // Confluence answers every label of the item, and stores a name in lower case.
                String labelId = ((AddLabelsResponse) answered).getLabelsList().stream()
                        .filter(label -> label.getName().equalsIgnoreCase(name)).map(Label::getId).findFirst()
                        .orElseThrow(() -> new Refused(Status.Code.INTERNAL, "", "Confluence answered no label "
                                + name + " after adding it to " + label(parent)));
                yield ConfluenceEntities.labelId(parent.getKind(), owner, labelId);
            }
            case "content_property" -> ConfluenceEntities.propertyId(parent.getKind(), owner,
                    ((CreateContentPropertyResponse) answered).getProperty().getId());
            case "space_property" -> ConfluenceEntities.propertyId(ConfluenceKinds.SPACE, owner,
                    ((CreateSpacePropertyResponse) answered).getProperty().getId());
            default -> member(owner, ((AddGroupMemberRequest) request).getAccountId());
        };
    }

    /** The page or blog post a property is set on, which the patch may name too. */
    private static ContentRef content(ContentRef named, String ownerKind, String ownerId) {
        ContentType type = ownerKind.equals("page") ? ContentType.CONTENT_TYPE_PAGE
                : ContentType.CONTENT_TYPE_BLOG_POST;
        if (named.getType() != ContentType.CONTENT_TYPE_UNSPECIFIED && named.getType() != type) {
            throw invalidPatch("content.type is " + named.getType() + ", but the write names a " + ownerKind);
        }
        same(named, "id", ownerId);
        return ContentRef.newBuilder().setType(type).setId(ownerId).build();
    }

    private static String member(String groupId, String accountId) {
        return "group:" + groupId + "/member/" + accountId;
    }

    /** A create request of a page, blog post or tree item with its space and parent content set. */
    private Message placed(Message patch, String kind, EntityRef parent, boolean dryRun)
            throws IOException, InterruptedException {
        requireEmpty(patch, "connection_id");
        Message.Builder request = patch.toBuilder();
        boolean inSpace = parent.getKind().equals(ConfluenceKinds.SPACE);
        String spaceId = inSpace ? parent.getNativeId() : text(patch, "space_id");
        if (dryRun || spaceId.isEmpty()) {
            Entity container = read(parent, "parent");
            if (!inSpace) {
                spaceId = container.getScope().getNativeId();
            }
        }
        same(patch, "space_id", spaceId);
        set(request, "space_id", spaceId);
        if (has(patch, "parent_id")) {
            if (inSpace && !text(patch, "parent_id").isEmpty()) {
                throw invalidPatch("parent_id names content while the write's parent is the space; name that"
                        + " content as the parent");
            }
            if (!inSpace) {
                same(patch, "parent_id", parent.getNativeId());
                set(request, "parent_id", parent.getNativeId());
            }
        }
        return request.build();
    }

    private static Message commentCreate(CommentCreate patch, EntityRef parent) {
        Message request = switch (patch.getPlacementCase()) {
            case FOOTER -> patch.getFooter();
            case INLINE -> patch.getInline();
            case PLACEMENT_NOT_SET -> throw invalidPatch("the patch names neither a footer nor an inline comment");
        };
        requireEmpty(request, "connection_id");
        String parentField = COMMENT_PARENT_FIELDS.get(parent.getKind());
        if (!has(request, parentField)) {
            throw invalidPatch("an inline comment is not created under kind " + parent.getKind());
        }
        Message.Builder placed = request.toBuilder();
        for (String field : COMMENT_PARENT_FIELDS.values()) {
            if (!has(request, field)) {
                continue;
            }
            if (field.equals(parentField)) {
                same(request, field, parent.getNativeId());
                set(placed, field, parent.getNativeId());
            } else if (!text(request, field).isEmpty()) {
                throw invalidPatch(field + " names another parent than the write's parent " + label(parent));
            }
        }
        return placed.build();
    }

    /** The id of what a create response holds: the one message it carries. */
    private static String created(Message response) {
        return text((Message) response.getField(response.getDescriptorForType().getFields().getFirst()), "id");
    }

    // ======================================================================
    // UPDATE
    // ======================================================================

    private WriteReceipt update(WriteHeader header, InputStream content) throws IOException, InterruptedException {
        EntityRef target = target(header);
        String kind = target.getKind();
        ConfluenceKinds.Written written = ConfluenceKinds.WRITTEN.get(kind);
        if (written == null || written.update() == null) {
            throw unsupported("kind " + kind + " is not changed through Write");
        }
        checkId(target, "target");
        if (header.hasParent()) {
            throw invalid("parent is for a CREATE; an UPDATE names its target");
        }
        if (content != null && !written.content()) {
            throw unsupported("kind " + kind + " takes no content");
        }
        if (!header.hasPatch() && content == null) {
            throw invalidPatch("an UPDATE needs a patch");
        }
        if (header.hasPatch() && !isA(header.getPatch(), written.update())) {
            throw invalidPatch("the patch of an UPDATE of kind " + kind + " is a "
                    + written.update().getDescriptorForType().getFullName() + ", not "
                    + header.getPatch().getTypeUrl());
        }
        Entity current = read(target, "target");
        expect(header, current);
        WriteReceipt.Builder receipt = receipt(header);
        String id = target.getNativeId();
        Change change = switch (kind) {
            case "page" -> page(header, id, current);
            case "blog_post" -> blogPost(header, id, current);
            case "comment" -> comment(header, id, current);
            case "content_property" -> contentProperty(header, target, current);
            case "space_property" -> spaceProperty(header, target, current);
            case "space" -> space(header, current);
            default -> attachment(header, id, current, content != null);
        };
        if (change.request == null && change.upload == null) {
            return receipt.setEntity(target).setUnchanged(true).setRevisionId(current.getRevisionId())
                    .setWebUrl(current.getSourceUri())
                    .setReceipt(kind + " " + id + " already holds what the patch asks for").build();
        }
        if (header.getDryRun()) {
            if (content != null) {
                receipt.setContentBytes(drain(content));
            }
            return receipt.setEntity(target).setReceipt("dry run: would change " + kind + " " + id).build();
        }
        if (change.upload != null) {
            Counted counted = new Counted(content);
            upload("POST", change.path, change.upload, change.fileName, change.mediaType, counted);
            receipt.setContentBytes(counted.count);
        } else {
            ConfluenceWriter.OPS.get(change.request.getClass()).apply(session, change.request);
        }
        return written(receipt, kind, id, "changed " + kind + " " + id, change.given);
    }

    /**
     * What an UPDATE sends.
     *
     * @param request the typed write; null for an upload or when nothing changes
     * @param given the title and body the patch asked for
     * @param upload the upload fields of an attachment's new bytes; null otherwise
     * @param path the upload route
     * @param fileName the name the bytes are stored under
     * @param mediaType the media type the bytes are stored with
     */
    private record Change(Message request, Given given, UploadAttachmentHeader upload, String path,
            String fileName, String mediaType) {

        static final Change NONE = new Change(null, Given.NONE, null, "", "", "");

        static Change of(Message request, Given given) {
            return new Change(request, given, null, "", "", "");
        }
    }

    private Change page(WriteHeader header, String id, Entity current) throws IOException, InterruptedException {
        UpdatePageRequest patch = unpack(header.getPatch(), UpdatePageRequest.class);
        requireEmpty(patch, "connection_id");
        same(patch, "id", id);
        Page now = unpack(current.getPayload(), Page.class);
        ContentStatus status = status(patch.getStatus(), now.getStatus(), "page " + id);
        String title = patch.getTitle().isEmpty() ? now.getTitle() : patch.getTitle();
        boolean elsewhere = differs(patch.getSpaceId(), now.getSpaceId())
                || differs(patch.getParentId(), now.getParentId()) || differs(patch.getOwnerId(), now.getOwnerId());
        boolean sameBody = sameBody(patch.hasBody(), patch.getBody(), now.getBody());
        Given given = new Given(patch.getTitle(), patch.hasBody() ? patch.getBody() : null);
        if (status == now.getStatus() && !elsewhere && sameBody && patch.getVersionMessage().isEmpty()) {
            if (title.equals(now.getTitle())) {
                return Change.NONE;
            }
            if (patch.getExpectedVersion() == 0) {
                return Change.of(UpdatePageTitleRequest.newBuilder().setId(id).setStatus(status).setTitle(title)
                        .build(), given);
            }
        }
        UpdatePageRequest.Builder request = patch.toBuilder().setId(id).setStatus(status).setTitle(title);
        if (!patch.hasBody()) {
            request.setBody(storage("/api/v2/pages/" + id, now.getBody()));
        }
        if (patch.getExpectedVersion() == 0) {
            request.setExpectedVersion(now.getVersion().getNumber());
        }
        return Change.of(request.build(), given);
    }

    private Change blogPost(WriteHeader header, String id, Entity current) throws IOException, InterruptedException {
        UpdateBlogPostRequest patch = unpack(header.getPatch(), UpdateBlogPostRequest.class);
        requireEmpty(patch, "connection_id");
        same(patch, "id", id);
        BlogPost now = unpack(current.getPayload(), BlogPost.class);
        ContentStatus stored = status(now.getStatus());
        ContentStatus status = status(patch.getStatus(), stored, "blog post " + id);
        String title = patch.getTitle().isEmpty() ? now.getTitle() : patch.getTitle();
        if (status == stored && title.equals(now.getTitle()) && !differs(patch.getSpaceId(), now.getSpaceId())
                && sameBody(patch.hasBody(), patch.getBody(), now.getBody()) && patch.getVersionMessage().isEmpty()
                && (!patch.hasCreatedAt() || patch.getCreatedAt().equals(now.getCreatedAt()))) {
            return Change.NONE;
        }
        UpdateBlogPostRequest.Builder request = patch.toBuilder().setId(id).setStatus(status).setTitle(title);
        if (!patch.hasBody()) {
            request.setBody(storage("/api/v2/blogposts/" + id, now.getBody()));
        }
        if (patch.getExpectedVersion() == 0) {
            request.setExpectedVersion(now.getVersion().getNumber());
        }
        return Change.of(request.build(), new Given(patch.getTitle(), patch.hasBody() ? patch.getBody() : null));
    }

    private Change comment(WriteHeader header, String id, Entity current) throws IOException, InterruptedException {
        CommentUpdate patch = unpack(header.getPatch(), CommentUpdate.class);
        Comment now = unpack(current.getPayload(), Comment.class);
        boolean inline = now.getKind() == CommentKind.COMMENT_KIND_INLINE;
        switch (patch.getPlacementCase()) {
            case FOOTER -> {
                if (inline) {
                    throw invalidPatch("comment " + id + " is an inline comment; the patch names a footer comment");
                }
                UpdateFooterCommentRequest footer = patch.getFooter();
                requireEmpty(footer, "connection_id");
                same(footer, "id", id);
                if (sameBody(footer.hasBody(), footer.getBody(), now.getBody())
                        && footer.getVersionMessage().isEmpty()) {
                    return Change.NONE;
                }
                UpdateFooterCommentRequest.Builder request = footer.toBuilder().setId(id);
                if (!footer.hasBody()) {
                    request.setBody(storage("/api/v2/footer-comments/" + id, now.getBody()));
                }
                if (footer.getExpectedVersion() == 0) {
                    request.setExpectedVersion(now.getVersion().getNumber());
                }
                return Change.of(request.build(), new Given("", footer.hasBody() ? footer.getBody() : null));
            }
            case INLINE -> {
                if (!inline) {
                    throw invalidPatch("comment " + id + " is a footer comment; the patch names an inline comment");
                }
                UpdateInlineCommentRequest patched = patch.getInline();
                requireEmpty(patched, "connection_id");
                same(patched, "id", id);
                boolean resolved =
                        now.getResolutionStatus() == InlineCommentResolutionStatus.INLINE_COMMENT_RESOLUTION_STATUS_RESOLVED;
                if (sameBody(patched.hasBody(), patched.getBody(), now.getBody())
                        && patched.getVersionMessage().isEmpty()
                        && (!patched.hasResolved() || patched.getResolved() == resolved)) {
                    return Change.NONE;
                }
                UpdateInlineCommentRequest.Builder request = patched.toBuilder().setId(id);
                if (patched.getExpectedVersion() == 0) {
                    request.setExpectedVersion(now.getVersion().getNumber());
                }
                return Change.of(request.build(), new Given("", patched.hasBody() ? patched.getBody() : null));
            }
            default -> throw invalidPatch("the patch names neither a footer nor an inline comment");
        }
    }

    /**
     * An UPDATE of a content property: the key, value and version the patch
     * leaves unset stay as stored; a version message alone is a change.
     */
    private static Change contentProperty(WriteHeader header, EntityRef target, Entity current) {
        Owned owned = owned(target, "target");
        UpdateContentPropertyRequest patch = unpack(header.getPatch(), UpdateContentPropertyRequest.class);
        requireEmpty(patch, "connection_id");
        same(patch, "property_id", owned.id());
        ContentProperty now = unpack(current.getPayload(), ContentProperty.class);
        PropertyKey key = key(patch.getKey(), patch.getCustomKey(), now.getKey());
        UpdateContentPropertyRequest.Builder request = patch.toBuilder()
                .setContent(content(patch.getContent(), owned.ownerKind(), owned.ownerId()))
                .setPropertyId(owned.id())
                .setKey(key)
                .setCustomKey(customKey(key, patch.getCustomKey(), now.getKey(), now.getCustomKey()))
                .setValue(patch.hasValue() ? patch.getValue() : now.getValue());
        if (request.getKey() == now.getKey() && request.getCustomKey().equals(now.getCustomKey())
                && request.getValue().equals(now.getValue()) && patch.getVersionMessage().isEmpty()) {
            return Change.NONE;
        }
        if (patch.getExpectedVersion() == 0) {
            request.setExpectedVersion(now.getVersion().getNumber());
        }
        return Change.of(request.build(), Given.NONE);
    }

    /**
     * An UPDATE of a space property: the key, value and version the patch
     * leaves unset stay as stored; a version message alone is a change.
     */
    private static Change spaceProperty(WriteHeader header, EntityRef target, Entity current) {
        Owned owned = owned(target, "target");
        UpdateSpacePropertyRequest patch = unpack(header.getPatch(), UpdateSpacePropertyRequest.class);
        requireEmpty(patch, "connection_id");
        same(patch, "space_id", owned.ownerId());
        same(patch, "property_id", owned.id());
        SpaceProperty now = unpack(current.getPayload(), SpaceProperty.class);
        PropertyKey key = key(patch.getKey(), patch.getCustomKey(), now.getKey());
        UpdateSpacePropertyRequest.Builder request = patch.toBuilder()
                .setSpaceId(owned.ownerId())
                .setPropertyId(owned.id())
                .setKey(key)
                .setCustomKey(customKey(key, patch.getCustomKey(), now.getKey(), now.getCustomKey()))
                .setValue(patch.hasValue() ? patch.getValue() : now.getValue());
        if (request.getKey() == now.getKey() && request.getCustomKey().equals(now.getCustomKey())
                && request.getValue().equals(now.getValue()) && patch.getVersionMessage().isEmpty()) {
            return Change.NONE;
        }
        if (patch.getExpectedVersion() == 0) {
            request.setExpectedVersion(now.getVersion().getNumber());
        }
        return Change.of(request.build(), Given.NONE);
    }

    /** The key of a property after an UPDATE: the patch's, custom when it names a custom key alone, else stored. */
    private static PropertyKey key(PropertyKey patched, String patchedCustomKey, PropertyKey stored) {
        if (patched != PropertyKey.PROPERTY_KEY_UNSPECIFIED) {
            return patched;
        }
        return patchedCustomKey.isEmpty() ? stored : PropertyKey.PROPERTY_KEY_CUSTOM;
    }

    /** The custom key of a property after an UPDATE: the patch's, else the stored one while the key stays. */
    private static String customKey(PropertyKey key, String patched, PropertyKey storedKey, String stored) {
        if (!patched.isEmpty()) {
            return patched;
        }
        return key == storedKey ? stored : "";
    }

    /**
     * An UPDATE of a space: the fields the patch sets. A description is
     * always sent, since a pass reads it in another form than the one the
     * patch gives.
     */
    private static Change space(WriteHeader header, Entity current) {
        UpdateSpaceRequest patch = unpack(header.getPatch(), UpdateSpaceRequest.class);
        requireEmpty(patch, "connection_id");
        Space now = unpack(current.getPayload(), Space.class);
        same(patch, "space_key", now.getKey());
        boolean changes = patch.hasName() && !patch.getName().equals(now.getName())
                || patch.hasDescription()
                || patch.hasHomepageId() && !patch.getHomepageId().equals(now.getHomepageId())
                || patch.getType() != SpaceType.SPACE_TYPE_UNSPECIFIED && patch.getType() != now.getType()
                || patch.getStatus() != SpaceStatus.SPACE_STATUS_UNSPECIFIED && patch.getStatus() != now.getStatus();
        if (!changes) {
            return Change.NONE;
        }
        return Change.of(patch.toBuilder().setSpaceKey(now.getKey()).build(),
                new Given(patch.hasName() ? patch.getName() : "", null));
    }

    private static Change attachment(WriteHeader header, String id, Entity current, boolean content) {
        Attachment now = unpack(current.getPayload(), Attachment.class);
        String container = first(now.getPageId(), now.getBlogPostId(), now.getCustomContentId());
        if (container.isEmpty()) {
            throw new Refused(Status.Code.FAILED_PRECONDITION, "", "attachment " + id
                    + " names no page, blog post or custom content it is attached to");
        }
        AttachmentUpdate patch = header.hasPatch() ? unpack(header.getPatch(), AttachmentUpdate.class)
                : AttachmentUpdate.getDefaultInstance();
        if (content) {
            if (patch.getChangeCase() == AttachmentUpdate.ChangeCase.PROPERTIES) {
                throw invalidPatch("a write with content takes the upload arm of the patch; send the properties"
                        + " in a write of their own");
            }
            UploadAttachmentHeader upload = patch.getUpload();
            requireEmpty(upload, "connection_id");
            same(upload, "content_id", container);
            same(upload, "attachment_id", id);
            return new Change(null, Given.NONE, upload,
                    WriteRequests.attachmentUploadPath(container) + "/"
                            + WriteRequests.pathId(id, "target.native_id") + "/data",
                    upload.getFileName().isEmpty() ? now.getTitle() : upload.getFileName(),
                    mediaType(upload.getMediaType(), header, now.getMediaType()));
        }
        if (patch.getChangeCase() != AttachmentUpdate.ChangeCase.PROPERTIES) {
            throw invalidPatch("a write without content takes the properties arm of the patch");
        }
        UpdateAttachmentPropertiesRequest properties = patch.getProperties();
        requireEmpty(properties, "connection_id");
        same(properties, "content_id", container);
        same(properties, "attachment_id", id);
        if (!differs(properties.getTitle(), now.getTitle()) && !differs(properties.getMediaType(), now.getMediaType())
                && !differs(properties.getComment(), now.getComment()) && !properties.hasNewContainer()) {
            return Change.NONE;
        }
        UpdateAttachmentPropertiesRequest.Builder request = properties.toBuilder().setContentId(container)
                .setAttachmentId(id);
        if (properties.getExpectedVersion() == 0) {
            request.setExpectedVersion(now.getVersion().getNumber());
        }
        return Change.of(request.build(), new Given(properties.getTitle(), null));
    }

    /** A blog post's status as the status of any content. */
    private static ContentStatus status(BlogPostContentStatus status) {
        return switch (status) {
            case BLOG_POST_CONTENT_STATUS_CURRENT -> ContentStatus.CONTENT_STATUS_CURRENT;
            case BLOG_POST_CONTENT_STATUS_DRAFT -> ContentStatus.CONTENT_STATUS_DRAFT;
            case BLOG_POST_CONTENT_STATUS_HISTORICAL -> ContentStatus.CONTENT_STATUS_HISTORICAL;
            case BLOG_POST_CONTENT_STATUS_TRASHED -> ContentStatus.CONTENT_STATUS_TRASHED;
            case BLOG_POST_CONTENT_STATUS_DELETED -> ContentStatus.CONTENT_STATUS_DELETED;
            default -> ContentStatus.CONTENT_STATUS_UNSPECIFIED;
        };
    }

    /** The status an update writes: the patch's, or the one the item has when that can be written. */
    private static ContentStatus status(ContentStatus asked, ContentStatus now, String what) {
        if (asked != ContentStatus.CONTENT_STATUS_UNSPECIFIED) {
            return asked;
        }
        if (now != ContentStatus.CONTENT_STATUS_CURRENT && now != ContentStatus.CONTENT_STATUS_DRAFT) {
            throw invalidPatch(what + " is " + now.name() + "; the patch must name the status to write it under");
        }
        return now;
    }

    /** Whether a patch's body is absent or the stored one in the same representation. */
    private static boolean sameBody(boolean given, ContentBody body, Body now) {
        return !given || body.getFormatCase() == ContentBody.FormatCase.STORAGE && now.hasStorage()
                && body.getStorage().getValue().equals(now.getStorage().getValue());
    }

    /** The stored body in storage format, read when the connection reads another representation. */
    private ContentBody storage(String path, Body now) throws IOException, InterruptedException {
        String value = now.hasStorage() ? now.getStorage().getValue()
                : session.client().get(path, Map.of("body-format", "storage")).path("body").path("storage")
                        .path("value").asString("");
        return ContentBody.newBuilder().setStorage(StorageBody.newBuilder().setValue(value)).build();
    }

    // ======================================================================
    // DELETE
    // ======================================================================

    private WriteReceipt delete(WriteHeader header, InputStream content) throws IOException, InterruptedException {
        EntityRef target = target(header);
        String kind = target.getKind();
        if (!ConfluenceKinds.WRITTEN.containsKey(kind)) {
            throw unsupported("kind " + kind + " is not deleted through Write");
        }
        checkId(target, "target");
        if (header.hasPatch() || header.hasParent() || content != null) {
            throw invalid("a DELETE takes no patch, parent or content");
        }
        boolean permanent = switch (header.getDeleteMode()) {
            case DELETE_MODE_UNSPECIFIED, DELETE_MODE_RECYCLE -> false;
            case DELETE_MODE_PERMANENT -> true;
            case UNRECOGNIZED -> throw invalid("delete_mode is a value this connector does not know");
        };
        Entity current = read(target, "target");
        expect(header, current);
        String id = target.getNativeId();
        WriteReceipt.Builder receipt = receipt(header).setEntity(target);
        List<Message> calls = deleteCalls(target, current, permanent);
        if (calls.isEmpty()) {
            return receipt.setUnchanged(true).setReceipt(kind + " " + id + " is in the trash already").build();
        }
        if (header.getDryRun()) {
            return receipt.setReceipt("dry run: would delete " + kind + " " + id).build();
        }
        for (int call = 0; call < calls.size(); call++) {
            try {
                Message answered = ConfluenceWriter.OPS.get(calls.get(call).getClass()).apply(session, calls.get(call));
                if (answered instanceof DeleteSpaceResponse started) {
                    // The space and everything in it go in a background task of Confluence.
                    tasks.awaitTask("the delete of space " + id, started.getTaskId());
                }
            } catch (IOException e) {
                if (call == 0) {
                    throw e;
                }
                com.google.rpc.Status failed = status(e, WriteOperation.WRITE_OPERATION_DELETE);
                throw new Refused(Status.fromCodeValue(failed.getCode()).getCode(), "", kind + " " + id
                        + " was moved to the trash, and deleting it from there failed: " + failed.getMessage());
            }
        }
        return receipt.setWrittenAt(now())
                .setReceipt((permanent ? "deleted " : "moved to the trash: ") + kind + " " + id).build();
    }

    /**
     * The calls that delete {@code current}, in order; empty when it is in
     * the trash already and {@code permanent} is false.
     */
    private static List<Message> deleteCalls(EntityRef target, Entity current, boolean permanent) {
        String kind = target.getKind();
        String id = target.getNativeId();
        return switch (kind) {
            case "page", "blog_post", "attachment" -> {
                ContentStatus status = switch (kind) {
                    case "page" -> unpack(current.getPayload(), Page.class).getStatus();
                    case "blog_post" -> status(unpack(current.getPayload(), BlogPost.class).getStatus());
                    default -> unpack(current.getPayload(), Attachment.class).getStatus();
                };
                boolean draft = status == ContentStatus.CONTENT_STATUS_DRAFT;
                boolean trashed = status == ContentStatus.CONTENT_STATUS_TRASHED;
                if (draft && !permanent) {
                    throw unsupported("a draft has no trash: " + kind + " " + id
                            + " is deleted with DELETE_MODE_PERMANENT only");
                }
                if (trashed && !permanent) {
                    yield List.of();
                }
                yield draft ? List.of(removal(kind, id, false, true))
                        : trashed ? List.of(removal(kind, id, true, false))
                        : permanent ? List.of(removal(kind, id, false, false), removal(kind, id, true, false))
                        : List.of(removal(kind, id, false, false));
            }
            case "label", "content_property", "space_property", "group", "group_member", "space" -> {
                if (!permanent) {
                    throw unsupported("a " + kind + " has no trash: " + kind + " " + id
                            + " is deleted with DELETE_MODE_PERMANENT only");
                }
                yield List.of(removal(target, current));
            }
            case "comment" -> {
                if (!permanent) {
                    throw unsupported("a comment has no trash: comment " + id
                            + " is deleted with DELETE_MODE_PERMANENT only");
                }
                yield List.of(unpack(current.getPayload(), Comment.class).getKind() == CommentKind.COMMENT_KIND_INLINE
                        ? DeleteInlineCommentRequest.newBuilder().setId(id).build()
                        : DeleteFooterCommentRequest.newBuilder().setId(id).build());
            }
            default -> {
                if (permanent) {
                    throw unsupported("Confluence has no route that deletes a " + kind
                            + " for good; DELETE_MODE_RECYCLE moves it to the trash");
                }
                yield List.of(switch (kind) {
                    case "whiteboard" -> DeleteWhiteboardRequest.newBuilder().setId(id).build();
                    case "database" -> DeleteDatabaseRequest.newBuilder().setId(id).build();
                    case "folder" -> DeleteFolderRequest.newBuilder().setId(id).build();
                    default -> DeleteSmartLinkRequest.newBuilder().setId(id).build();
                });
            }
        };
    }

    /** The delete of a label, a property, a group, a group member or a space. */
    private static Message removal(EntityRef target, Entity current) {
        String id = target.getNativeId();
        return switch (target.getKind()) {
            case "label" -> RemoveLabelRequest.newBuilder().setContentId(owned(target, "target").ownerId())
                    .setName(unpack(current.getPayload(), Label.class).getName()).build();
            case "content_property" -> {
                Owned owned = owned(target, "target");
                yield DeleteContentPropertyRequest.newBuilder()
                        .setContent(content(ContentRef.getDefaultInstance(), owned.ownerKind(), owned.ownerId()))
                        .setPropertyId(owned.id()).build();
            }
            case "space_property" -> {
                Owned owned = owned(target, "target");
                yield DeleteSpacePropertyRequest.newBuilder().setSpaceId(owned.ownerId()).setPropertyId(owned.id())
                        .build();
            }
            case "group" -> DeleteGroupRequest.newBuilder().setGroupId(id).build();
            case "group_member" -> {
                Owned owned = owned(target, "target");
                yield RemoveGroupMemberRequest.newBuilder().setGroupId(owned.ownerId()).setAccountId(owned.id())
                        .build();
            }
            default -> DeleteSpaceRequest.newBuilder().setKey(unpack(current.getPayload(), Space.class).getKey())
                    .build();
        };
    }

    private static Message removal(String kind, String id, boolean purge, boolean draft) {
        return switch (kind) {
            case "page" -> DeletePageRequest.newBuilder().setId(id).setPurge(purge).setDraft(draft).build();
            case "blog_post" -> DeleteBlogPostRequest.newBuilder().setId(id).setPurge(purge).setDraft(draft).build();
            default -> DeleteAttachmentRequest.newBuilder().setId(id).setPurge(purge).build();
        };
    }

    // ======================================================================
    // RECEIPT
    // ======================================================================

    /**
     * What a patch asked to store.
     *
     * @param title the title; empty when the patch names none
     * @param body the body; null when the patch names none
     */
    private record Given(String title, ContentBody body) {

        static final Given NONE = new Given("", null);
    }

    /** A receipt that carries the write's idempotency key and says which fit policies were not applied. */
    private static WriteReceipt.Builder receipt(WriteHeader header) {
        WriteReceipt.Builder receipt = WriteReceipt.newBuilder().setIdempotencyKey(header.getIdempotencyKey());
        for (FieldFitPolicy policy : header.getFitPoliciesList()) {
            if (policy.getPolicy() != FitPolicy.FIT_POLICY_UNSPECIFIED
                    && policy.getPolicy() != FitPolicy.FIT_POLICY_STRICT) {
                receipt.addWarnings(com.google.rpc.Status.newBuilder()
                        .setCode(Status.Code.UNIMPLEMENTED.value())
                        .setMessage("fit policy " + policy.getPolicy().name() + " for "
                                + (policy.getTargetField().isEmpty() ? "every field" : policy.getTargetField())
                                + " is not applied: a value Confluence does not hold as given fails the write"));
            }
        }
        return receipt;
    }

    /** The receipt of a change that was made: the entity as a pass now reads it, and what was stored differently. */
    private WriteReceipt written(WriteReceipt.Builder receipt, String kind, String id, String log, Given given)
            throws InterruptedException {
        receipt.setEntity(ref(kind, id)).setWrittenAt(now()).setReceipt(log);
        Entity stored = readBack(kind, id, receipt);
        if (stored == null) {
            return receipt.build();
        }
        receipt.setRevisionId(stored.getRevisionId()).setWebUrl(stored.getSourceUri());
        if (!given.title().isEmpty() && !given.title().equals(stored.getTitle())) {
            receipt.addNotes(note("title", given.title(), stored.getTitle(),
                    "Confluence stored another title than the one given"));
        }
        if (given.body() != null) {
            Body body = switch (kind) {
                case "page" -> unpack(stored.getPayload(), Page.class).getBody();
                case "blog_post" -> unpack(stored.getPayload(), BlogPost.class).getBody();
                case "comment" -> unpack(stored.getPayload(), Comment.class).getBody();
                default -> Body.getDefaultInstance();
            };
            switch (given.body().getFormatCase()) {
                case STORAGE -> {
                    if (body.hasStorage() && !body.getStorage().getValue()
                            .equals(given.body().getStorage().getValue())) {
                        receipt.addNotes(note("body", given.body().getStorage().getValue(),
                                body.getStorage().getValue(),
                                "Confluence stored the storage-format body in another form than the one given"));
                    }
                }
                case WIKI -> receipt.addNotes(note("body", given.body().getWiki().getValue(),
                        body.hasStorage() ? body.getStorage().getValue() : null,
                        "Confluence converted the wiki markup; it keeps no wiki markup"));
                default -> {
                }
            }
        }
        return receipt.build();
    }

    /**
     * The receipt of an entity a custom action wrote.
     *
     * @param kind the entity's kind, one Fetch reads by id
     * @param id the entity's id
     * @param deleted whether the action deleted it
     * @param idempotencyKey the key the action ran under; empty when it had none
     * @param log what the action did, for logs
     * @return the receipt: with the revision a pass now sends when the
     *         entity was created or changed and can be read back
     * @throws InterruptedException when the calling thread is interrupted
     */
    WriteReceipt receiptOf(String kind, String id, boolean deleted, String idempotencyKey, String log)
            throws InterruptedException {
        WriteReceipt.Builder receipt = WriteReceipt.newBuilder().setIdempotencyKey(idempotencyKey);
        if (deleted) {
            return receipt.setEntity(ref(kind, id)).setWrittenAt(now()).setReceipt(log).build();
        }
        return written(receipt, kind, id, log, Given.NONE);
    }

    private static WriteNote note(String field, String original, String stored, String message) {
        byte[] bytes = original.getBytes(StandardCharsets.UTF_8);
        WriteNote.Builder note = WriteNote.newBuilder()
                .setNoteCase(WriteNoteCase.WRITE_NOTE_CASE_NORMALIZED)
                .setTargetField(field)
                .setSourceField(field)
                .setMessage(message)
                .setOriginalBytes(bytes.length);
        if (stored != null) {
            note.setStoredBytes(stored.getBytes(StandardCharsets.UTF_8).length);
        }
        try {
            note.setOriginalSha256(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        return note.build();
    }

    /** The entity after a write; null, with a warning on the receipt, when it cannot be read. */
    private Entity readBack(String kind, String id, WriteReceipt.Builder receipt) throws InterruptedException {
        Throwable last = null;
        for (int attempt = 0; attempt <= READ_BACK_WAITS.size(); attempt++) {
            try {
                return read(kind, id);
            } catch (IOException | RuntimeException e) {
                last = e;
                boolean notYet = e instanceof ConfluenceApiException api && api.status() == 404
                        || e instanceof StatusRuntimeException status
                                && status.getStatus().getCode() == Status.Code.NOT_FOUND;
                if (!notYet || attempt == READ_BACK_WAITS.size()) {
                    break;
                }
                Thread.sleep(READ_BACK_WAITS.get(attempt));
            }
        }
        com.google.rpc.Status failed = StatusProto.fromThrowable(ConnectorErrors.of(last));
        receipt.addWarnings(failed.toBuilder().setMessage("the write was made, but " + kind + " " + id
                + " could not be read back, so the receipt has no revision: " + failed.getMessage()));
        return null;
    }

    // ======================================================================
    // SHARED
    // ======================================================================

    private Attachment upload(String method, String path, UploadAttachmentHeader fields, String fileName,
            String mediaType, InputStream content) throws IOException, InterruptedException {
        if (fileName.isBlank()) {
            throw invalidPatch("file_name is required");
        }
        if ((fileName + mediaType).indexOf('\r') >= 0 || (fileName + mediaType).indexOf('\n') >= 0) {
            throw invalidPatch("file_name and media_type must not contain line breaks");
        }
        Map<String, String> form = new LinkedHashMap<>();
        if (!fields.getComment().isEmpty()) {
            form.put("comment", fields.getComment());
        }
        form.put("minorEdit", String.valueOf(fields.getMinorEdit()));
        JsonNode answer = session.client().uploadMultipart(method, path, form, fileName, mediaType, content);
        return WriteHandlers.storedAttachment(session,
                answer.path("results").isArray() ? answer.path("results").path(0) : answer);
    }

    private static String mediaType(String patched, WriteHeader header, String stored) {
        return !patched.isBlank() ? patched
                : !header.getContent().getMediaType().isBlank() ? header.getContent().getMediaType()
                : !stored.isBlank() ? stored : "application/octet-stream";
    }

    /** Reads content to its end without storing it. */
    private static long drain(InputStream content) throws IOException {
        return content.transferTo(OutputStream.nullOutputStream());
    }

    /** Counts the bytes read through it. */
    private static final class Counted extends FilterInputStream {
        private long count;

        Counted(InputStream in) {
            super(in);
        }

        @Override
        public int read() throws IOException {
            int value = super.read();
            if (value >= 0) {
                count++;
            }
            return value;
        }

        @Override
        public int read(byte[] target, int offset, int length) throws IOException {
            int read = super.read(target, offset, length);
            if (read > 0) {
                count += read;
            }
            return read;
        }
    }

    private EntityRef target(WriteHeader header) {
        if (!header.hasTarget()) {
            throw invalid("target is required");
        }
        checkRef(header.getTarget(), "target");
        return header.getTarget();
    }

    private void checkRef(EntityRef ref, String field) {
        if (!ref.getConnectorId().equals(ConfluenceKinds.CONNECTOR_ID) || !ref.getConnectionId().equals(connectionId)
                || ref.getNativeId().isEmpty()) {
            throw invalid(field + " must name an entity of this connection (connector " + ConfluenceKinds.CONNECTOR_ID
                    + ") by its native id");
        }
    }

    /**
     * The id of a content item, a space or a group is one path segment; a
     * label, a property or a group member names its owner.
     */
    private static void checkId(EntityRef ref, String field) {
        if (OWNED.contains(ref.getKind())) {
            owned(ref, field);
        } else if (ref.getNativeId().indexOf('/') >= 0) {
            throw invalid(field + " " + label(ref) + ": the id of a " + ref.getKind() + " holds no '/'");
        }
    }

    /** The kinds whose native id names the item, space or group they are on. */
    private static final Set<String> OWNED = Set.of("label", "content_property", "space_property", "group_member");

    /**
     * What the native id of a label, a property or a group member names.
     *
     * @param ownerKind the kind of the page, blog post, space or group it is on
     * @param ownerId the id of that owner
     * @param id its own id: the label or property id, or the member's account id
     */
    private record Owned(String ownerKind, String ownerId, String id) {
    }

    /** Parses {@code <owner kind>:<owner id>/<label|property|member>/<id>}. */
    private static Owned owned(EntityRef ref, String field) {
        String nativeId = ref.getNativeId();
        String part = switch (ref.getKind()) {
            case "label" -> "/label/";
            case "group_member" -> "/member/";
            default -> "/property/";
        };
        int colon = nativeId.indexOf(':');
        int at = nativeId.indexOf(part);
        if (colon < 1 || at < colon + 2 || at + part.length() >= nativeId.length()) {
            throw invalid(field + " " + label(ref) + ": the id of a " + ref.getKind() + " is <owner kind>:<owner id>"
                    + part + "<id>");
        }
        String ownerKind = nativeId.substring(0, colon);
        String platformKind = ownerKind.equals("blogpost") ? "blog_post" : ownerKind;
        String ownerId = nativeId.substring(colon + 1, at);
        String id = nativeId.substring(at + part.length());
        if (!CREATED_UNDER.get(ref.getKind()).contains(platformKind) || ownerKind.equals("blog_post")
                || ownerId.indexOf('/') >= 0 || id.indexOf('/') >= 0) {
            throw invalid(field + " " + label(ref) + ": a " + ref.getKind() + " is written on a "
                    + CREATED_UNDER.get(ref.getKind()).stream().sorted().map(kind -> kind.equals("blog_post")
                            ? "blogpost" : kind).toList() + ", by an id of one path segment each");
        }
        return new Owned(platformKind, ownerId, id);
    }

    private static void expect(WriteHeader header, Entity current) {
        String expected = header.getExpectedRevisionId();
        if (!expected.isEmpty() && !expected.equals(current.getRevisionId())) {
            throw new Refused(Status.Code.FAILED_PRECONDITION, ConnectorErrors.WRITE_CONFLICT,
                    label(current.getRef()) + " is at revision " + current.getRevisionId() + ", not at the expected "
                            + expected);
        }
    }

    /** The entity a ref names as a pass reads it; a ref that names nothing is WRITE_TARGET_MISSING. */
    private Entity read(EntityRef ref, String field) throws IOException, InterruptedException {
        if (!ConfluenceKinds.FETCHED.contains(ref.getKind())) {
            throw unsupported(field + " kind " + ref.getKind() + " is not read by id, so a write cannot name it");
        }
        try {
            return read(ref.getKind(), ref.getNativeId());
        } catch (ConfluenceApiException e) {
            if (e.status() != 404) {
                throw e;
            }
            throw new Refused(Status.Code.NOT_FOUND, ConnectorErrors.WRITE_TARGET_MISSING,
                    "the " + field + " " + label(ref) + " does not exist: " + e.getMessage());
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                throw e;
            }
            throw new Refused(Status.Code.NOT_FOUND, ConnectorErrors.WRITE_TARGET_MISSING,
                    "the " + field + " " + label(ref) + " does not exist: " + e.getStatus().getDescription());
        }
    }

    private Entity read(String kind, String id) throws IOException, InterruptedException {
        return new ConfluenceFetch(session.config(), session.client(), clock).read(FetchRequest.newBuilder()
                .setConnection(ConnectionContext.newBuilder().setConnectionId(connectionId))
                .setRef(ref(kind, id)).build(), FetchOptions.getDefaultInstance());
    }

    private EntityRef ref(String kind, String id) {
        return EntityRef.newBuilder().setConnectorId(ConfluenceKinds.CONNECTOR_ID).setConnectionId(connectionId)
                .setKind(kind).setNativeId(id).build();
    }

    private Timestamp now() {
        Instant now = clock.instant();
        return ProtoTime.timestamp(now);
    }

    private static String label(EntityRef ref) {
        return ref.getKind() + " " + ref.getNativeId();
    }

    private static String first(String... values) {
        for (String value : values) {
            if (!value.isEmpty()) {
                return value;
            }
        }
        return "";
    }

    /** Whether a patch names a value other than the stored one. */
    private static boolean differs(String patched, String stored) {
        return !patched.isEmpty() && !patched.equals(stored);
    }

    private static boolean has(Message message, String field) {
        return message.getDescriptorForType().findFieldByName(field) != null;
    }

    private static Object field(Message message, String field) {
        return message.getField(message.getDescriptorForType().findFieldByName(field));
    }

    private static String text(Message message, String field) {
        return has(message, field) ? (String) field(message, field) : "";
    }

    private static void set(Message.Builder message, String field, String value) {
        FieldDescriptor descriptor = message.getDescriptorForType().findFieldByName(field);
        if (descriptor != null) {
            message.setField(descriptor, value);
        }
    }

    private static void requireEmpty(Message patch, String field) {
        if (!text(patch, field).isEmpty()) {
            throw invalidPatch(field + " must stay empty: the write's connection is the one it runs on");
        }
    }

    /** A patch field that names the target or the parent is empty or holds the same id. */
    private static void same(Message patch, String field, String id) {
        String named = text(patch, field);
        if (!named.isEmpty() && !named.equals(id)) {
            throw invalidPatch(field + " names " + named + ", but the write names " + id);
        }
    }

    private static boolean isA(Any any, Message prototype) {
        return any.getTypeUrl().endsWith("/" + prototype.getDescriptorForType().getFullName());
    }

    private static <T extends Message> T unpack(Any any, Class<T> type) {
        try {
            return any.unpack(type);
        } catch (InvalidProtocolBufferException e) {
            throw invalidPatch(any.getTypeUrl() + " does not parse as " + type.getSimpleName());
        }
    }

    private static Message unpackAs(Any any, Message prototype) {
        try {
            return prototype.getParserForType().parseFrom(any.getValue());
        } catch (InvalidProtocolBufferException e) {
            throw invalidPatch(any.getTypeUrl() + " does not parse as "
                    + prototype.getDescriptorForType().getFullName());
        }
    }

    private static Refused invalid(String message) {
        return new Refused(Status.Code.INVALID_ARGUMENT, "", message);
    }

    private static Refused invalidPatch(String message) {
        return new Refused(Status.Code.INVALID_ARGUMENT, ConnectorErrors.WRITE_INVALID_PATCH, message);
    }

    private static Refused unsupported(String message) {
        return new Refused(Status.Code.FAILED_PRECONDITION, ConnectorErrors.WRITE_UNSUPPORTED, message);
    }
}
