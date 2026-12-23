package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AddGroupMemberRequest;
import ai.pipestream.confluence.v1.AddLabelsRequest;
import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.AttachmentUpdate;
import ai.pipestream.confluence.v1.CommentCreate;
import ai.pipestream.confluence.v1.CommentUpdate;
import ai.pipestream.confluence.v1.ContentBody;
import ai.pipestream.confluence.v1.ContentStatus;
import ai.pipestream.confluence.v1.CreateBlogPostRequest;
import ai.pipestream.confluence.v1.CreateContentPropertyRequest;
import ai.pipestream.confluence.v1.CreateDatabaseRequest;
import ai.pipestream.confluence.v1.CreateFolderRequest;
import ai.pipestream.confluence.v1.CreateFooterCommentRequest;
import ai.pipestream.confluence.v1.CreateGroupRequest;
import ai.pipestream.confluence.v1.CreateInlineCommentRequest;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.CreateSmartLinkRequest;
import ai.pipestream.confluence.v1.CreateSpacePropertyRequest;
import ai.pipestream.confluence.v1.CreateSpaceRequest;
import ai.pipestream.confluence.v1.CreateWhiteboardRequest;
import ai.pipestream.confluence.v1.InlineCommentSelection;
import ai.pipestream.confluence.v1.LabelInput;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.PropertyKey;
import ai.pipestream.confluence.v1.PropertyValue;
import ai.pipestream.confluence.v1.StorageBody;
import ai.pipestream.confluence.v1.UpdateAttachmentPropertiesRequest;
import ai.pipestream.confluence.v1.UpdateBlogPostRequest;
import ai.pipestream.confluence.v1.UpdateContentPropertyRequest;
import ai.pipestream.confluence.v1.UpdateFooterCommentRequest;
import ai.pipestream.confluence.v1.UpdateInlineCommentRequest;
import ai.pipestream.confluence.v1.UpdatePageRequest;
import ai.pipestream.confluence.v1.UpdateSpacePropertyRequest;
import ai.pipestream.confluence.v1.UpdateSpaceRequest;
import ai.pipestream.confluence.v1.UploadAttachmentHeader;
import ai.pipestream.integration.v1.Content;
import ai.pipestream.integration.v1.DeleteMode;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.WriteContentChunk;
import ai.pipestream.integration.v1.WriteContentEnd;
import ai.pipestream.integration.v1.WriteHeader;
import ai.pipestream.integration.v1.WriteOperation;
import ai.pipestream.integration.v1.WriteReceipt;
import ai.pipestream.integration.v1.WriteRequest;
import ai.pipestream.integration.v1.WriteResponse;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.security.MessageDigest;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import ai.pipestream.integration.v1.FetchResponse;
import com.google.protobuf.InvalidProtocolBufferException;
import java.security.NoSuchAlgorithmException;

/**
 * The live proof of the connector platform's Write: makes, changes and
 * deletes one entity of each written kind in one space through the Write
 * stream alone, and checks after each write that the receipt carries the
 * revision the next read of the entity sends. Every outcome is a code that
 * names no value of the site.
 */
final class LiveWriteProof {

    private static final String OK = "OK";
    /** The kinds whose delete for good is a purge from the trash. */
    private static final List<String> PURGED = List.of("page", "blog_post", "attachment");
    /** What a delete says when the read before it does not find the entity. */
    private static final String NOT_SERVED = "does not exist";
    /** What a refused purge says when the same write had moved the entity to the trash. */
    private static final String IN_TRASH = "was moved to the trash, and deleting it from there failed";

    private final PlatformStack platform;
    private final String connectionId;
    private final EntityRef space;
    private final String run;
    private final boolean admin;
    private final Map<String, String> outcomes = new LinkedHashMap<>();
    /** What the run made and has not deleted yet, newest first, with whether it can be deleted for good. */
    private final Deque<EntityRef> made = new ArrayDeque<>();
    /** The revision of the last receipt of each entity the run wrote and has not deleted. */
    private final Map<EntityRef, String> revisions = new LinkedHashMap<>();
    /** Whether the account is no admin, so that each {@link AdminOnly} write must be refused. */
    private boolean nonAdmin;
    /** What a non-admin run has moved to the trash and may not delete from there. */
    private final Set<EntityRef> trashed = new HashSet<>();
    private int writes;
    /** What Fetch read right after the last receipt of each entity. */
    private final Map<EntityRef, Entity> readAtReceipt = new HashMap<>();
    /** Whether the last pass named comment among the kinds it listed in full for the run's space. */
    private boolean commentsListed;

    /**
     * Creates the proof.
     *
     * @param platform the platform the connector is registered in
     * @param connectionId the connection to write through
     * @param space the space the run stays in
     * @param run the prefix of every title the run makes; at most 40 characters
     * @param admin whether the run also makes, changes and deletes a space and a group of its own
     */
    LiveWriteProof(PlatformStack platform, String connectionId, EntityRef space, String run, boolean admin) {
        this.platform = platform;
        this.connectionId = connectionId;
        this.space = space;
        this.run = run;
        this.admin = admin;
    }

    /**
     * Names the account the connection signs in with.
     *
     * @param nonAdmin whether it is no admin, so that each {@link AdminOnly} write must be refused
     * @return this proof
     */
    LiveWriteProof withNonAdmin(boolean nonAdmin) {
        this.nonAdmin = nonAdmin;
        return this;
    }

    /**
     * Runs every step and deletes what the run made.
     *
     * @return the outcome of each step, by its label
     */
    Map<String, String> run() {
        try {
            steps();
        } catch (Exception e) {
            outcomes.put("the run", "ABORTED_" + (e instanceof StatusRuntimeException status
                    ? status.getStatus().getCode().name() : e.getClass().getSimpleName()));
        } finally {
            cleanUp();
        }
        return outcomes;
    }

    private void steps() throws Exception {
        // CREATE: a page in the space, then a folder under it and a page under that folder in one stream.
        WriteReceipt page = step("create a page under the space", create(space, CreatePageRequest.newBuilder()
                .setTitle(run + " page").setBody(storage("<p>Written by " + run + " inlinetarget</p>")).build()));
        if (page == null) {
            return;
        }
        EntityRef pageRef = page.getEntity();
        Map<String, WriteResponse> tree = send(
                frame(header("folder").setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParent(pageRef)
                        .setPatch(Any.pack(CreateFolderRequest.newBuilder().setTitle(run + " folder").build()))),
                frame(header("child").setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParentWriteId("folder")
                        .setPatch(Any.pack(CreatePageRequest.newBuilder().setTitle(run + " child")
                                .setBody(storage("<p>child</p>")).build()))));
        WriteReceipt folder = judge("create a folder under the page", tree.get("folder"));
        WriteReceipt child = judge("create a page under the folder an earlier write of the stream made"
                + " (parent_write_id)", tree.get("child"));
        if (child != null && folder != null) {
            Entity read = fetch(child.getEntity());
            if (!read.getParentsList().contains(folder.getEntity())) {
                outcomes.put("create a page under the folder an earlier write of the stream made (parent_write_id)",
                        "PARENT");
            }
        }

        // CREATE: the other kinds.
        WriteReceipt footer = step("create a footer comment on the page", create(pageRef, CommentCreate.newBuilder()
                .setFooter(CreateFooterCommentRequest.newBuilder().setBody(storage("<p>footer " + run + "</p>")))
                .build()));
        WriteReceipt inline = step("create an inline comment on the page", create(pageRef, CommentCreate.newBuilder()
                .setInline(CreateInlineCommentRequest.newBuilder().setBody(storage("<p>inline " + run + "</p>"))
                        .setSelection(InlineCommentSelection.newBuilder().setTextSelection("inlinetarget")
                                .setTextSelectionMatchCount(1).setTextSelectionMatchIndex(0))).build()));
        WriteReceipt blog = step("create a blog post in the space", create(space, CreateBlogPostRequest.newBuilder()
                .setTitle(run + " blog").setBody(storage("<p>blog " + run + "</p>")).build()));
        WriteReceipt whiteboard = step("create a whiteboard under the page", create(pageRef,
                CreateWhiteboardRequest.newBuilder().setTitle(run + " whiteboard").build()));
        WriteReceipt database = step("create a database under the page", create(pageRef,
                CreateDatabaseRequest.newBuilder().setTitle(run + " database").build()));
        WriteReceipt smartLink = step("create a Smart Link under the page", create(pageRef,
                CreateSmartLinkRequest.newBuilder().setTitle(run + " link")
                        .setEmbedUrl("https://www.atlassian.com/").build()));

        // CREATE with content: three chunks, the size and the digest declared.
        byte[] first = bytes(700_000, 7);
        WriteReceipt attachment = judge("create an attachment from three chunks with their size and digest",
                send(upload(header("attach").setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParent(pageRef)
                        .setPatch(Any.pack(UploadAttachmentHeader.newBuilder().setFileName(run + ".bin")
                                .setComment("live write proof").build())), first, true)).get("attach"));
        if (attachment != null) {
            outcomes.put("the attachment's bytes read back through Fetch are the bytes written",
                    content(attachment.getEntity(), first));
            outcomes.put("an attachment whose bytes do not match the digest of its end frame is refused",
                    refused(send(upload(header("bad").setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                            .setParent(pageRef).setPatch(Any.pack(UploadAttachmentHeader.newBuilder()
                                    .setFileName(run + "-bad.bin").build())), first, false)).get("bad"),
                            Status.Code.INVALID_ARGUMENT, ""));
        }

        // CREATE on the page and the space: a label, a property of the page, a property of the space.
        WriteReceipt label = step("create a label on the page", create(pageRef, AddLabelsRequest.newBuilder()
                .addLabels(LabelInput.newBuilder().setName(run.toLowerCase(Locale.ROOT))).build()));
        WriteReceipt property = step("create a property of the page", create(pageRef,
                CreateContentPropertyRequest.newBuilder().setKey(PropertyKey.PROPERTY_KEY_CUSTOM)
                        .setCustomKey(run + "-property").setValue(text("one")).build()));
        WriteResponse ofSpace = one(create(space,
                CreateSpacePropertyRequest.newBuilder().setKey(PropertyKey.PROPERTY_KEY_CUSTOM)
                        .setCustomKey(run + "-property").setValue(text("one")).build()));
        WriteReceipt spaceProperty = judge("create a property of the space", ofSpace);
        if (nonAdmin) {
            outcomes.put("create a property of the space", refused(ofSpace, AdminOnly.CREATE_SPACE_PROPERTY));
        }

        // UPDATE of the page.
        String created = page.getRevisionId();
        WriteReceipt retitled = step("change the title of the page alone", update(pageRef,
                UpdatePageRequest.newBuilder().setTitle(run + " page v2").build()));
        if (retitled != null && retitled.getRevisionId().equals(created)) {
            outcomes.put("change the title of the page alone", "SAME_REVISION");
        }
        WriteReceipt rewritten = step("change the body of the page; the version comes from the read",
                update(pageRef, UpdatePageRequest.newBuilder()
                        .setBody(storage("<p>Rewritten by " + run + " inlinetarget</p>"))
                        .setVersionMessage("live write proof").build()));
        if (rewritten != null) {
            WriteResponse same = one(update(pageRef, UpdatePageRequest.newBuilder().setTitle(run + " page v2")
                    .build()));
            outcomes.put("a patch that asks for what the page holds changes nothing", !same.hasAck()
                    ? code(same) : !same.getAck().getUnchanged() ? "NOT_UNCHANGED"
                    : same.getAck().getRevisionId().equals(rewritten.getRevisionId()) ? OK : "REVISION");
            outcomes.put("a stale expected_revision_id is WRITE_CONFLICT and changes nothing",
                    refused(one(frame(header("w").setTarget(pageRef).setExpectedRevisionId(created)
                            .setPatch(Any.pack(UpdatePageRequest.newBuilder().setTitle(run + " never").build())))),
                            Status.Code.FAILED_PRECONDITION, "WRITE_CONFLICT"));
            step("the current expected_revision_id lets the write through", frame(header("w").setTarget(pageRef)
                    .setExpectedRevisionId(rewritten.getRevisionId())
                    .setPatch(Any.pack(UpdatePageRequest.newBuilder().setTitle(run + " page v3").build()))));
            String before = fetch(pageRef).getRevisionId();
            WriteResponse dry = one(frame(header("w").setTarget(pageRef).setDryRun(true)
                    .setPatch(Any.pack(UpdatePageRequest.newBuilder().setTitle(run + " dry").build()))));
            outcomes.put("a dry run changes nothing", !dry.hasAck() ? code(dry)
                    : fetch(pageRef).getRevisionId().equals(before) ? OK : "CHANGED");
        }

        // Replies, after the changes of the page: its title is in the title of each comment on it.
        WriteReceipt footerReply = footer == null ? null : step("create a reply to the footer comment",
                create(footer.getEntity(), CommentCreate.newBuilder().setFooter(CreateFooterCommentRequest.newBuilder()
                        .setBody(storage("<p>footer reply " + run + "</p>"))).build()));
        WriteReceipt inlineReply = inline == null ? null : step("create a reply to the inline comment",
                create(inline.getEntity(), CommentCreate.newBuilder().setInline(CreateInlineCommentRequest.newBuilder()
                        .setBody(storage("<p>inline reply " + run + "</p>"))).build()));

        // UPDATE of the other kinds that Confluence changes.
        if (footer != null) {
            step("change the body of the footer comment", update(footer.getEntity(), CommentUpdate.newBuilder()
                    .setFooter(UpdateFooterCommentRequest.newBuilder().setBody(storage("<p>footer v2</p>")))
                    .build()));
        }
        if (inline != null) {
            step("resolve the inline comment", update(inline.getEntity(), CommentUpdate.newBuilder()
                    .setInline(UpdateInlineCommentRequest.newBuilder().setResolved(true)).build()));
        }
        if (blog != null) {
            step("change the title of the blog post", update(blog.getEntity(),
                    UpdateBlogPostRequest.newBuilder().setTitle(run + " blog v2").build()));
        }
        if (attachment != null) {
            byte[] second = bytes(300_000, 11);
            WriteReceipt replaced = judge("give the attachment new bytes as a new version",
                    send(upload(header("bytes").setTarget(attachment.getEntity()), second, true)).get("bytes"));
            if (replaced != null) {
                outcomes.put("the attachment's new bytes read back through Fetch", content(attachment.getEntity(),
                        second));
            }
            step("rename the attachment", update(attachment.getEntity(), AttachmentUpdate.newBuilder()
                    .setProperties(UpdateAttachmentPropertiesRequest.newBuilder().setTitle(run + "-v2.bin"))
                    .build()));
        }

        if (property != null) {
            WriteReceipt changed = step("change the value of the page's property; the key and version come from"
                    + " the read", update(property.getEntity(), UpdateContentPropertyRequest.newBuilder()
                            .setValue(text("two")).build()));
            if (changed != null && changed.getRevisionId().equals(property.getRevisionId())) {
                outcomes.put("change the value of the page's property; the key and version come from the read",
                        "SAME_REVISION");
            }
        }
        if (spaceProperty != null) {
            step("change the value of the space's property; the key and version come from the read",
                    update(spaceProperty.getEntity(), UpdateSpacePropertyRequest.newBuilder().setValue(text("two"))
                            .build()));
        }

        // Idempotency: the second write under one key makes nothing.
        WriteHeader.Builder keyed = header("w").setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParent(pageRef)
                .setIdempotencyKey(run + "-key")
                .setPatch(Any.pack(CreateFolderRequest.newBuilder().setTitle(run + " keyed").build()));
        WriteReceipt once = step("create a folder under an idempotency key", frame(keyed));
        if (once != null) {
            WriteResponse again = one(frame(keyed));
            outcomes.put("the same write under the same key is answered with the first receipt", !again.hasAck()
                    ? code(again) : again.getAck().getReplayed()
                            && again.getAck().getEntity().equals(once.getEntity()) ? OK : "NOT_REPLAYED");
        }

        // The echo rule on the pass path: one pass of the space sends the revision of every receipt.
        outcomes.put("the next Extract pass sends the revision of the last receipt of every entity written",
                pass());
        outcomes.put("that pass names comment among the kinds it listed in full for the space", commentsListed
                ? OK : "NOT_LISTED");

        // A space and a group of the run's own: tenant-level, so in an admin run alone.
        if (admin) {
            ownGroup(fetch(pageRef).getPayload().unpack(Page.class).getAuthorId());
            ownSpace();
        } else {
            System.out.println("[ConfluenceLiveWriteIT write] the steps on a space and a group of the run's own"
                    + " were not run: tenant-level");
        }

        // DELETE.
        if (label != null) {
            outcomes.put("a label has no trash: DELETE_MODE_RECYCLE is WRITE_UNSUPPORTED",
                    refused(one(delete(label.getEntity(), DeleteMode.DELETE_MODE_RECYCLE)),
                            Status.Code.FAILED_PRECONDITION, "WRITE_UNSUPPORTED"));
            gone("delete the label", label.getEntity(), DeleteMode.DELETE_MODE_PERMANENT);
            outcomes.put("the deleted label is no longer read", missing(label.getEntity()));
        }
        if (property != null) {
            gone("delete the page's property", property.getEntity(), DeleteMode.DELETE_MODE_PERMANENT);
            outcomes.put("the deleted property of the page is no longer read", missing(property.getEntity()));
        }
        if (spaceProperty != null) {
            gone("delete the space's property", spaceProperty.getEntity(), DeleteMode.DELETE_MODE_PERMANENT);
            outcomes.put("the deleted property of the space is no longer read", missing(spaceProperty.getEntity()));
        }
        for (WriteReceipt reply : new WriteReceipt[] {footerReply, inlineReply}) {
            if (reply != null) {
                gone("delete the reply to the " + (reply == footerReply ? "footer" : "inline") + " comment for good",
                        reply.getEntity(), DeleteMode.DELETE_MODE_PERMANENT);
            }
        }
        if (footer != null) {
            outcomes.put("a comment has no trash: DELETE_MODE_RECYCLE is WRITE_UNSUPPORTED",
                    refused(one(delete(footer.getEntity(), DeleteMode.DELETE_MODE_RECYCLE)),
                            Status.Code.FAILED_PRECONDITION, "WRITE_UNSUPPORTED"));
            gone("delete the footer comment for good", footer.getEntity(), DeleteMode.DELETE_MODE_PERMANENT);
        }
        if (inline != null) {
            gone("delete the inline comment for good", inline.getEntity(), DeleteMode.DELETE_MODE_PERMANENT);
        }
        if (attachment != null) {
            gone("move the attachment to the trash", attachment.getEntity(), DeleteMode.DELETE_MODE_RECYCLE);
            gone("delete the attachment from the trash for good", attachment.getEntity(),
                    DeleteMode.DELETE_MODE_PERMANENT);
        }
        for (WriteReceipt item : new WriteReceipt[] {whiteboard, database, smartLink}) {
            if (item != null) {
                outcomes.put("a " + item.getEntity().getKind() + " is not deleted for good: DELETE_MODE_PERMANENT"
                        + " is WRITE_UNSUPPORTED", refused(one(delete(item.getEntity(),
                                DeleteMode.DELETE_MODE_PERMANENT)), Status.Code.FAILED_PRECONDITION,
                                "WRITE_UNSUPPORTED"));
                gone("move the " + item.getEntity().getKind() + " to the trash", item.getEntity(),
                        DeleteMode.DELETE_MODE_RECYCLE);
            }
        }
        if (blog != null) {
            gone("delete the blog post for good, through the trash", blog.getEntity(),
                    DeleteMode.DELETE_MODE_PERMANENT);
        }
        if (child != null) {
            gone("move the child page to the trash", child.getEntity(), DeleteMode.DELETE_MODE_RECYCLE);
            gone("delete the child page from the trash for good", child.getEntity(),
                    DeleteMode.DELETE_MODE_PERMANENT);
            outcomes.put("a write to a page that is gone is WRITE_TARGET_MISSING",
                    refused(one(update(child.getEntity(), UpdatePageRequest.newBuilder().setTitle("x").build())),
                            Status.Code.NOT_FOUND, "WRITE_TARGET_MISSING"));
        }
    }

    /** Makes a group, adds the caller to it, then removes the member and deletes the group. */
    private void ownGroup(String me) throws Exception {
        WriteReceipt group = step("create a group, under nothing", frame(header("w")
                .setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                .setPatch(Any.pack(CreateGroupRequest.newBuilder().setName(run + "-group").build()))));
        if (group == null) {
            return;
        }
        WriteReceipt member = step("add the caller to the group", create(group.getEntity(),
                AddGroupMemberRequest.newBuilder().setAccountId(me).build()));
        if (member != null) {
            gone("remove the caller from the group", member.getEntity(), DeleteMode.DELETE_MODE_PERMANENT);
        }
        gone("delete the group", group.getEntity(), DeleteMode.DELETE_MODE_PERMANENT);
        outcomes.put("the deleted group is no longer read", missing(group.getEntity()));
    }

    /** Makes a space, renames it, and deletes it, which waits for the task Confluence starts. */
    private void ownSpace() throws Exception {
        String key = "PW" + run.substring(run.length() - 6).toUpperCase(Locale.ROOT);
        WriteReceipt made = step("create a space, under nothing", frame(header("w")
                .setOperation(WriteOperation.WRITE_OPERATION_CREATE)
                .setPatch(Any.pack(CreateSpaceRequest.newBuilder().setName(run).setKey(key)
                        .setDescription("Created by the live write run " + run).build()))));
        if (made == null) {
            return;
        }
        WriteReceipt renamed = step("rename the space", update(made.getEntity(),
                UpdateSpaceRequest.newBuilder().setName(run + " renamed").build()));
        if (renamed != null && renamed.getRevisionId().equals(made.getRevisionId())) {
            outcomes.put("rename the space", "SAME_REVISION");
        }
        outcomes.put("a space has no trash: DELETE_MODE_RECYCLE is WRITE_UNSUPPORTED",
                refused(one(delete(made.getEntity(), DeleteMode.DELETE_MODE_RECYCLE)),
                        Status.Code.FAILED_PRECONDITION, "WRITE_UNSUPPORTED"));
        gone("delete the space, waiting for its task", made.getEntity(), DeleteMode.DELETE_MODE_PERMANENT);
        outcomes.put("the deleted space is no longer read", missing(made.getEntity()));
    }

    /** Whether Fetch no longer finds an entity; Confluence may serve a deleted one for a few seconds. */
    private String missing(EntityRef ref) throws InterruptedException {
        String last = "STILL_READ";
        for (int attempt = 1; attempt <= 5; attempt++) {
            try {
                fetch(ref);
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                    return OK;
                }
                last = e.getStatus().getCode().name();
            }
            TimeUnit.SECONDS.sleep(2);
        }
        return last;
    }

    /** Deletes what is left of the run, newest first; what cannot be deleted is an outcome. */
    private void cleanUp() {
        List<String> left = new ArrayList<>();
        while (!made.isEmpty()) {
            EntityRef ref = made.pop();
            boolean trashOnly = List.of("whiteboard", "database", "folder", "smart_link").contains(ref.getKind());
            try {
                WriteResponse answer = one(delete(ref, trashOnly ? DeleteMode.DELETE_MODE_RECYCLE
                        : DeleteMode.DELETE_MODE_PERMANENT));
                if (nonAdmin && PURGED.contains(ref.getKind())) {
                    String refused = refusedPurge(ref, answer);
                    if (!refused.equals(OK)) {
                        left.add(ref.getKind() + ":" + refused);
                    }
                } else if (!answer.hasAck()) {
                    left.add(ref.getKind() + ":" + code(answer));
                }
            } catch (Exception e) {
                left.add(ref.getKind() + ":" + e.getClass().getSimpleName());
            }
        }
        outcomes.put("everything the run made is deleted through Write", left.isEmpty() ? OK
                : "LEFT_BEHIND " + left);
    }

    // ======================================================================
    // STEPS
    // ======================================================================

    /** One write in a stream of its own, judged as a step. */
    private WriteReceipt step(String label, WriteRequest frame) throws Exception {
        return judge(label, one(frame));
    }

    /**
     * The outcome of a write that must be made: its receipt must carry the
     * revision a read of the entity sends right after.
     *
     * @return the receipt; null when the write failed
     */
    private WriteReceipt judge(String label, WriteResponse answer) {
        if (answer == null) {
            outcomes.put(label, "UNANSWERED");
            return null;
        }
        if (!answer.hasAck()) {
            outcomes.put(label, code(answer));
            String message = answer.getError().getMessage();
            System.out.println("[ConfluenceLiveWriteIT write] " + label + " failed: "
                    + message.substring(0, Math.min(300, message.length())));
            return null;
        }
        WriteReceipt receipt = answer.getAck();
        List<String> problems = new ArrayList<>();
        if (!receipt.hasEntity()) {
            problems.add("NO_ENTITY");
        } else {
            if (!revisions.containsKey(receipt.getEntity())) {
                made.push(receipt.getEntity());
            }
            revisions.put(receipt.getEntity(), receipt.getRevisionId());
            if (receipt.getRevisionId().isEmpty()) {
                problems.add("NO_REVISION");
            } else {
                try {
                    Entity read = fetch(receipt.getEntity());
                    readAtReceipt.put(receipt.getEntity(), read);
                    if (!read.getRevisionId().equals(receipt.getRevisionId())) {
                        problems.add("REVISION");
                    }
                } catch (StatusRuntimeException e) {
                    problems.add("FETCH_" + e.getStatus().getCode().name());
                }
            }
        }
        if (receipt.getWarningsCount() > 0) {
            problems.add("WARNINGS");
        }
        String notes = receipt.getNotesList().stream()
                .map(note -> note.getNoteCase().name().replace("WRITE_NOTE_CASE_", "") + ":" + note.getTargetField())
                .toList().toString();
        outcomes.put(label, !problems.isEmpty() ? String.join(" ", problems)
                : receipt.getNotesCount() == 0 ? OK : OK + " NOTES " + notes);
        return receipt;
    }

    /** A delete that must be made and after which a recycled entity is still read and a purged one is not. */
    private void gone(String label, EntityRef ref, DeleteMode mode) throws Exception {
        WriteResponse answer = one(delete(ref, mode));
        if (nonAdmin && mode == DeleteMode.DELETE_MODE_PERMANENT && PURGED.contains(ref.getKind())) {
            revisions.remove(ref);
            outcomes.put(label, refusedPurge(ref, answer));
            return;
        }
        if (!answer.hasAck()) {
            outcomes.put(label, code(answer));
            return;
        }
        boolean forGood = mode == DeleteMode.DELETE_MODE_PERMANENT
                || List.of("whiteboard", "database", "folder", "smart_link").contains(ref.getKind());
        if (forGood) {
            made.remove(ref);
        }
        if (!forGood) {
            trashed.add(ref);
        }
        revisions.remove(ref);
        outcomes.put(label, answer.getAck().getUnchanged() ? "UNCHANGED" : OK);
    }

    /** The outcome of a write only an admin may make, which the non-admin account must be refused. */
    private static String refused(WriteResponse answer, AdminOnly expected) {
        return answer == null ? "UNANSWERED" : answer.hasAck() ? AdminOnly.NOT_REFUSED
                : expected.isRefusal(Status.fromCodeValue(answer.getError().getCode()).getCode(),
                        answer.getError().getMessage()) ? OK : code(answer);
    }

    /**
     * The outcome of a delete for good by the non-admin account. An entity this delete moved to
     * the trash must be refused there. One that was in the trash before is not served to the
     * account, except an attachment, which is served as trashed. A refusal that leaves the
     * entity out of the trash is none of these.
     */
    private String refusedPurge(EntityRef ref, WriteResponse answer) throws InvalidProtocolBufferException {
        if (trashed.contains(ref)) {
            String refused = refused(answer, Status.Code.NOT_FOUND, "WRITE_TARGET_MISSING");
            return refused.equals(OK) && !answer.getError().getMessage().contains(NOT_SERVED)
                    && !servedAsTrashed(ref) ? code(answer) : refused;
        }
        String refused = refused(answer, AdminOnly.PURGE);
        if (!refused.equals(OK)) {
            return refused;
        }
        if (!answer.getError().getMessage().contains(IN_TRASH)) {
            return code(answer);
        }
        trashed.add(ref);
        return OK;
    }

    /** Whether Fetch reads an attachment with the status trashed. */
    private boolean servedAsTrashed(EntityRef ref) throws InvalidProtocolBufferException {
        return ref.getKind().equals("attachment") && fetch(ref).getPayload().unpack(Attachment.class).getStatus()
                == ContentStatus.CONTENT_STATUS_TRASHED;
    }

    /** The outcome of a write that must be refused with a code and a reason. */
    private static String refused(WriteResponse answer, Status.Code code, String reason) {
        if (answer == null) {
            return "UNANSWERED";
        }
        if (answer.hasAck()) {
            return "NOT_REFUSED";
        }
        String got = code(answer);
        return got.equals(reason.isEmpty() ? code.name() : code.name() + " " + reason) ? OK : got;
    }

    /** One pass of the space: the revision each written entity is sent with against its last receipt. */
    private String pass() throws InterruptedException {
        Map<EntityRef, String> sent = new HashMap<>();
        Map<EntityRef, Entity> entities = new HashMap<>();
        List<EntityRef> missing = new ArrayList<>();
        // A listing can lag a write by a few seconds.
        for (int attempt = 1; attempt <= 3; attempt++) {
            sent.clear();
            commentsListed = false;
            platform.connector().withDeadlineAfter(30, TimeUnit.MINUTES).extract(ExtractRequest.newBuilder()
                    .setConnection(platform.context(connectionId)).build()).forEachRemaining(response -> {
                        if (response.getEvent().hasScopeCompleted()
                                && response.getEvent().getScopeCompleted().getScope().equals(space)) {
                            commentsListed = response.getEvent().getScopeCompleted().getEnumeratedKindsList()
                                    .contains("comment");
                        }
                        if (response.getEvent().hasChange()) {
                            Entity entity = response.getEvent().getChange().getEntity();
                            sent.put(entity.getRef(), entity.getRevisionId());
                            entities.put(entity.getRef(), entity);
                        }
                    });
            missing.clear();
            revisions.forEach((ref, revision) -> {
                if (!revision.equals(sent.get(ref))) {
                    missing.add(ref);
                }
            });
            if (missing.isEmpty()) {
                return OK;
            }
            TimeUnit.SECONDS.sleep(10);
        }
        return "OTHER_REVISION " + missing.stream()
                .map(ref -> ref.getKind() + (sent.containsKey(ref) ? differs(entities.get(ref)) + " since receipt "
                        + differs(entities.get(ref), readAtReceipt.get(ref)) : ":not-sent"))
                .sorted().toList();
    }

    /** The fields, by name alone, in which {@code passed} differs from what Fetch reads for it now. */
    private String differs(Entity passed) {
        try {
            return differs(passed, fetch(passed.getRef()));
        } catch (StatusRuntimeException e) {
            return ":fetch-" + e.getStatus().getCode();
        }
    }

    /** The fields, by name alone, in which {@code passed} differs from {@code fetched}. */
    private static String differs(Entity passed, Entity fetched) {
        if (fetched == null) {
            return "unread";
        }
        try {
            List<String> names = new ArrayList<>();
            differs("", passed.toBuilder().clearObservedAt().clearRevisionId().clearPayload().build(),
                    fetched.toBuilder().clearObservedAt().clearRevisionId().clearPayload().build(), names);
            if (passed.getPayload().is(ai.pipestream.confluence.v1.Comment.class)) {
                differs("payload.", passed.getPayload().unpack(ai.pipestream.confluence.v1.Comment.class),
                        fetched.getPayload().unpack(ai.pipestream.confluence.v1.Comment.class), names);
            } else if (!passed.getPayload().equals(fetched.getPayload())) {
                names.add("payload");
            }
            return names.toString();
        } catch (com.google.protobuf.InvalidProtocolBufferException e) {
            return ":payload-unreadable";
        }
    }

    /** Adds the paths of the fields in which {@code a} and {@code b} differ, one message level deep. */
    private static void differs(String prefix, Message a, Message b, List<String> names) {
        for (com.google.protobuf.Descriptors.FieldDescriptor field : a.getDescriptorForType().getFields()) {
            Object left = a.getField(field);
            Object right = b.getField(field);
            if (left.equals(right)) {
                continue;
            }
            if (field.getJavaType() == com.google.protobuf.Descriptors.FieldDescriptor.JavaType.MESSAGE
                    && !field.isRepeated() && prefix.chars().filter(c -> c == '.').count() < 2) {
                differs(prefix + field.getName() + ".", (Message) left, (Message) right, names);
            } else {
                names.add(prefix + field.getName());
            }
        }
    }

    /** Whether Fetch streams exactly these bytes for an attachment. */
    private String content(EntityRef ref, byte[] expected) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            long count = 0;
            String completed = "";
            Iterator<FetchResponse> frames = platform.connector()
                    .withDeadlineAfter(5, TimeUnit.MINUTES).fetch(FetchRequest.newBuilder()
                            .setConnection(platform.context(connectionId)).setRef(ref).setIncludeContent(true)
                            .build());
            while (frames.hasNext()) {
                FetchFrame frame = frames.next().getFrame();
                if (frame.getFrameCase() == FetchFrame.FrameCase.CONTENT_CHUNK) {
                    digest.update(frame.getContentChunk().toByteArray());
                    count += frame.getContentChunk().size();
                } else if (frame.hasCompleted()) {
                    completed = frame.getCompleted().getSha256();
                }
            }
            String read = HexFormat.of().formatHex(digest.digest());
            return count != expected.length ? "SIZE" : !read.equals(sha256(expected)) ? "BYTES"
                    : !read.equals(completed) ? "DIGEST" : OK;
        } catch (StatusRuntimeException e) {
            return e.getStatus().getCode().name();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    // ======================================================================
    // FRAMES AND CALLS
    // ======================================================================

    private Map<String, WriteResponse> send(WriteRequest... frames) throws Exception {
        try {
            return WriteCalls.send(platform.connectorAsync(), frames).get(10, TimeUnit.MINUTES);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof StatusRuntimeException status) {
                throw status;
            }
            throw e;
        }
    }

    /** The answer of the single write a stream carries. */
    private WriteResponse one(WriteRequest frame) throws Exception {
        return send(frame).get(frame.getHeader().getWriteId());
    }

    private WriteHeader.Builder header(String writeId) {
        writes++;
        return WriteHeader.newBuilder().setWriteId(writeId).setRunId(run)
                .setConnection(platform.context(connectionId));
    }

    private WriteRequest create(EntityRef parent, Message patch) {
        return frame(header("w").setOperation(WriteOperation.WRITE_OPERATION_CREATE).setParent(parent)
                .setPatch(Any.pack(patch)));
    }

    private WriteRequest update(EntityRef target, Message patch) {
        return frame(header("w").setTarget(target).setPatch(Any.pack(patch)));
    }

    private WriteRequest delete(EntityRef target, DeleteMode mode) {
        return frame(header("w").setOperation(WriteOperation.WRITE_OPERATION_DELETE).setTarget(target)
                .setDeleteMode(mode));
    }

    private static WriteRequest frame(WriteHeader.Builder header) {
        return WriteRequest.newBuilder().setHeader(header).build();
    }

    /** The frames of a write with content in three chunks; a wrong digest in the end frame when asked for. */
    private static WriteRequest[] upload(WriteHeader.Builder header, byte[] bytes, boolean rightDigest) {
        String id = header.getWriteId();
        int third = bytes.length / 3;
        return new WriteRequest[] {
                frame(header.setContent(Content.newBuilder().setMediaType("application/octet-stream")
                        .setSizeBytes(bytes.length))),
                chunk(id, bytes, 0, third), chunk(id, bytes, third, 2 * third), chunk(id, bytes, 2 * third,
                        bytes.length),
                WriteRequest.newBuilder().setEnd(WriteContentEnd.newBuilder().setWriteId(id)
                        .setSha256(rightDigest ? sha256(bytes) : sha256(new byte[] {1}))).build()};
    }

    private static WriteRequest chunk(String writeId, byte[] bytes, int from, int to) {
        return WriteRequest.newBuilder().setChunk(WriteContentChunk.newBuilder().setWriteId(writeId)
                .setData(ByteString.copyFrom(bytes, from, to - from))).build();
    }

    private Entity fetch(EntityRef ref) {
        return platform.connector().withDeadlineAfter(5, TimeUnit.MINUTES).fetch(FetchRequest.newBuilder()
                .setConnection(platform.context(connectionId)).setRef(ref).build()).next().getFrame().getEntity();
    }

    /**
     * A failed write as its status code and, when it carries one, the contract's reason;
     * {@value ScopeLeftOut#OUTCOME} for a scope the token was not granted.
     */
    private static String code(WriteResponse answer) {
        Status.Code failed = Status.fromCodeValue(answer.getError().getCode()).getCode();
        if (ScopeLeftOut.refused(failed, answer.getError().getMessage())) {
            return ScopeLeftOut.OUTCOME;
        }
        String code = failed.name();
        for (Any detail : answer.getError().getDetailsList()) {
            if (detail.is(ErrorInfo.class)) {
                try {
                    return code + " " + detail.unpack(ErrorInfo.class).getReason();
                } catch (InvalidProtocolBufferException e) {
                    return code + " UNREADABLE_REASON";
                }
            }
        }
        return code;
    }

    /**
     * What a non-admin run left in the trash of the site, as its purge is refused.
     *
     * @return the kind of each item
     */
    List<String> inTrash() {
        return !nonAdmin ? List.of() : trashed.stream().map(EntityRef::getKind).sorted().toList();
    }

    /** How many write headers the run sent. */
    int writes() {
        return writes;
    }

    private static PropertyValue text(String value) {
        return PropertyValue.newBuilder().setStringValue(value).build();
    }

    private static ContentBody storage(String xhtml) {
        return ContentBody.newBuilder().setStorage(StorageBody.newBuilder().setValue(xhtml)).build();
    }

    private static byte[] bytes(int length, int seed) {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) (i * seed + i / 251);
        }
        return bytes;
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
