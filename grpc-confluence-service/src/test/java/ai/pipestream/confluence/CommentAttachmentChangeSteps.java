package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import java.nio.charset.StandardCharsets;

/** The change steps of comments and attachments on a page. */
final class CommentAttachmentChangeSteps extends ChangeSteps {

    CommentAttachmentChangeSteps(ChangeSteps shared) {
        super(shared);
    }

    private Attachment attachment;
    private int attachmentVersion;

    String createComment() {
        fixture.comment = stub().createFooterComment(CreateFooterCommentRequest.newBuilder()
                .setPageId(fixture.page.getId()).setBody(storage("<p>comment " + run + "</p>")).build())
                .getComment();
        return "comment " + fixture.comment.getId();
    }

    String updateComment() {
        stub().updateFooterComment(UpdateFooterCommentRequest.newBuilder().setId(fixture.comment.getId())
                .setBody(storage("<p>comment " + run + " edited</p>"))
                .setExpectedVersion(fixture.comment.getVersion().getNumber()).build());
        return "comment " + fixture.comment.getId() + " edited";
    }

    String deleteComment() {
        stub().deleteFooterComment(DeleteFooterCommentRequest.newBuilder().setId(fixture.comment.getId())
                .build());
        return "comment " + fixture.comment.getId() + " deleted";
    }

    /** A comment event re-reads the page it is on; the comment comes back at {@code version}. */
    String commentEvent(ConfluenceEventAction action, int version) throws Exception {
        ConfluenceChange change = expect(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_COMMENT, action, null)
                && onContainer(event, fixture.page.getId(), fixture.comment.getId()),
                c -> c.getEntity().hasComment() && c.getEntity().getEntityId().equals(fixture.comment.getId()));
        int read = change.getEntity().getComment().getVersion().getNumber();
        check(read >= version, "re-read comment version " + read);
        return event(change) + " -> comment upsert from the page re-read, version " + read;
    }

    String commentDeletedEvent() throws Exception {
        ConfluenceChange change = expect(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_COMMENT,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED, null)
                && onContainer(event, fixture.page.getId(), fixture.comment.getId()),
                c -> c.getEntity().getEntityId().equals(fixture.comment.getId())
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE);
        return event(change) + " -> comment delete";
    }

    String uploadAttachment() throws Exception {
        byte[] bytes = ("change feed attachment " + run + "\n").getBytes(StandardCharsets.UTF_8);
        attachment = upload(fixture.page.getId(), run + ".txt", bytes);
        return "attachment " + attachment.getId();
    }

    String attachmentCreatedEvent() throws Exception {
        ConfluenceChange change = expect(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_ATTACHMENT,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, null)
                && onContainer(event, fixture.page.getId(), attachment.getId()),
                c -> c.getEntity().hasAttachment()
                        && c.getEntity().getEntityId().equals(attachment.getId()));
        return event(change) + " -> attachment upsert from the page re-read";
    }

    String deleteAttachment(boolean purge) {
        stub().deleteAttachment(DeleteAttachmentRequest.newBuilder().setId(attachment.getId())
                .setPurge(purge).build());
        return purge ? "purged" : "trashed";
    }

    String attachmentGoneEvent(ConfluenceEventAction action) throws Exception {
        ConfluenceChange change = expect(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_ATTACHMENT, action, attachment.getId()),
                c -> c.getEntity().getEntityId().equals(attachment.getId())
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE);
        return event(change) + " -> attachment delete";
    }

    // --- a new version of an attachment ----------------------------------------------------

    String updateAttachment() throws Exception {
        byte[] bytes = ("change feed attachment " + run + ", second version\n")
                .getBytes(StandardCharsets.UTF_8);
        Attachment updated = upload(fixture.page.getId(), run + ".txt", bytes, true);
        String first = attachment.getId();
        if (!updated.getId().isEmpty()) {
            attachment = updated;
        }
        attachmentVersion = updated.getVersion().getNumber();
        return "attachment " + attachment.getId() + (attachment.getId().equals(first) ? ""
                : " (the first upload answered " + first + ")") + ", version " + attachmentVersion;
    }

    /** A new version of an attachment arrives as an updated or a created attachment event. */
    String attachmentUpdatedEvent() throws Exception {
        ConfluenceChange change = expectUnsure(event -> event.getObject()
                == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_ATTACHMENT
                && (event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED
                        || event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED)
                && onContainer(event, fixture.page.getId(), attachment.getId()), "attachment updated",
                c -> c.getEntity().hasAttachment()
                        && c.getEntity().getEntityId().equals(attachment.getId()));
        int read = change.getEntity().getAttachment().getVersion().getNumber();
        check(read >= Math.max(2, attachmentVersion), "re-read attachment version " + read);
        return event(change) + " -> attachment upsert from the page re-read, version " + read;
    }
}
