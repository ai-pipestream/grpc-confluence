package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ConfluenceEventAction;
import ai.pipestream.confluence.v1.ConfluenceEventObject;
import ai.pipestream.confluence.v1.Group;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.UnresolvedReason;
import java.time.Instant;
import java.util.UUID;
import ai.pipestream.confluence.v1.Database;
import ai.pipestream.confluence.v1.Folder;
import ai.pipestream.confluence.v1.SmartLink;
import ai.pipestream.confluence.v1.Whiteboard;

import static ai.pipestream.confluence.ProtoTime.timestamp;

/**
 * Turns one queued Confluence event into changes: re-reads the object the
 * event names and emits what it holds, or a delete when it is gone.
 */
final class EventResolver {

    /** The source of every change an event resolves to. */
    private static final ChangeSource SOURCE = ChangeSource.CHANGE_SOURCE_WEBHOOK;

    /** Takes what one event resolves to. */
    interface Output extends ChangeSink {

        /**
         * The event names nothing that is read again.
         *
         * @param reason why
         */
        void unresolved(UnresolvedReason reason);
    }

    private EventResolver() {
    }

    /**
     * Re-reads what one event names and emits it.
     *
     * @param event the event
     * @param crawler the crawler that reads the site and emits into {@code sink}
     * @param sink takes the changes
     * @param passEnvelope whether a space is read the way a pass reads it
     *        (its view description); otherwise as the change service reads it
     * @throws Exception when a read fails
     */
    static void resolve(ConfluenceEvent event, ConfluenceCrawler crawler, Output sink, boolean passEnvelope)
            throws Exception {
        boolean gone = event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_TRASHED
                || event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED;
        switch (event.getObject()) {
            case CONFLUENCE_EVENT_OBJECT_PAGE, CONFLUENCE_EVENT_OBJECT_BLOG_POST ->
                    resolveContent(event, crawler, sink, gone);
            case CONFLUENCE_EVENT_OBJECT_ATTACHMENT, CONFLUENCE_EVENT_OBJECT_COMMENT,
                    CONFLUENCE_EVENT_OBJECT_LABEL -> resolveAttached(event, crawler, sink, gone);
            case CONFLUENCE_EVENT_OBJECT_SPACE -> resolveSpace(event, crawler, sink, gone, passEnvelope);
            case CONFLUENCE_EVENT_OBJECT_TASK -> resolveTask(event, crawler, sink);
            case CONFLUENCE_EVENT_OBJECT_WHITEBOARD, CONFLUENCE_EVENT_OBJECT_DATABASE,
                    CONFLUENCE_EVENT_OBJECT_FOLDER, CONFLUENCE_EVENT_OBJECT_EMBED ->
                    resolveTreeItem(event, crawler, sink, gone);
            case CONFLUENCE_EVENT_OBJECT_GROUP -> resolveGroup(event, crawler, sink, gone);
            default -> sink.unresolved(UnresolvedReason.UNRESOLVED_REASON_NOT_REREAD);
        }
    }

    /** Reads again, or deletes, the page or blog post an event names. */
    private static void resolveContent(ConfluenceEvent event, ConfluenceCrawler crawler, Output sink,
            boolean gone) throws Exception {
        String id = event.getContentId();
        String cursor = event.getEventId();
        boolean blog = event.getObject()
                == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST;
        if (gone) {
            sink.emit(delete(blog ? ConfluenceEntity.newBuilder().setEntityId(id)
                    .setBlogPost(BlogPost.newBuilder().setId(id))
                    : ConfluenceEntity.newBuilder().setEntityId(id)
                            .setPage(Page.newBuilder().setId(id)), cursor));
        } else {
            rereadOrDelete(() -> crawler.reread(blog, id, SOURCE, cursor), sink,
                    blog ? ConfluenceEntity.newBuilder().setEntityId(id)
                            .setBlogPost(BlogPost.newBuilder().setId(id))
                            : ConfluenceEntity.newBuilder().setEntityId(id)
                                    .setPage(Page.newBuilder().setId(id)), cursor);
        }
    }

    /** Deletes the attachment, comment or label an event names when it is gone, and reads its page or blog post again. */
    private static void resolveAttached(ConfluenceEvent event, ConfluenceCrawler crawler, Output sink,
            boolean gone) throws Exception {
        String id = event.getContentId();
        String cursor = event.getEventId();
        boolean attachment = event.getObject()
                == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_ATTACHMENT;
        boolean comment = event.getObject()
                == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_COMMENT;
        String owner = labelOwner(event);
        if (owner != null) {
            sink.emit(delete(ConfluenceEntity.newBuilder()
                    .setEntityId(owner + "/label/" + event.getLabelId())
                    .setLabel(Label.newBuilder()
                            .setId(event.getLabelId()).setName(event.getLabelName())),
                    cursor));
        }
        if (gone && attachment) {
            sink.emit(delete(ConfluenceEntity.newBuilder().setEntityId(id)
                    .setAttachment(Attachment.newBuilder().setId(id)), cursor));
        } else if (gone && comment) {
            sink.emit(delete(ConfluenceEntity.newBuilder().setEntityId(id)
                    .setComment(Comment.newBuilder().setId(id)), cursor));
        }
        String container = container(event);
        if (container.isBlank()) {
            sink.unresolved(UnresolvedReason.UNRESOLVED_REASON_NOT_REREAD);
        } else {
            boolean blog = event.getContentType().equals("blogpost")
                    || containerType(event).equals("blogpost");
            rereadOrDelete(() -> crawler.reread(blog, container, SOURCE, cursor), sink,
                    null, cursor);
        }
    }

    /** Reads again, or deletes, the space an event names. */
    private static void resolveSpace(ConfluenceEvent event, ConfluenceCrawler crawler, Output sink,
            boolean gone, boolean passEnvelope) throws Exception {
        String id = event.getContentId();
        String cursor = event.getEventId();
        String spaceId = event.getSpaceId().isBlank() ? id : event.getSpaceId();
        if (gone) {
            sink.emit(delete(ConfluenceEntity.newBuilder().setEntityId(spaceId)
                    .setSpace(Space.newBuilder().setId(spaceId)), cursor));
        } else {
            rereadOrDelete(() -> {
                if (passEnvelope) {
                    crawler.readOne("space", spaceId);
                } else {
                    crawler.rereadSpace(spaceId, SOURCE, cursor);
                }
            }, sink,
                    ConfluenceEntity.newBuilder().setEntityId(spaceId)
                            .setSpace(Space.newBuilder().setId(spaceId)), cursor);
        }
    }

    /** Reads again the page or blog post that holds the task an event names. */
    private static void resolveTask(ConfluenceEvent event, ConfluenceCrawler crawler, Output sink) throws Exception {
        String cursor = event.getEventId();
        String container = container(event);
        if (container.isBlank()) {
            sink.unresolved(UnresolvedReason.UNRESOLVED_REASON_NOT_REREAD);
        } else {
            boolean blog = containerType(event).equals("blogpost");
            rereadOrDelete(() -> crawler.reread(blog, container, SOURCE, cursor), sink,
                    null, cursor);
        }
    }

    /** Reads again, or deletes, the whiteboard, database, folder or Smart Link an event names. */
    private static void resolveTreeItem(ConfluenceEvent event, ConfluenceCrawler crawler, Output sink,
            boolean gone) throws Exception {
        String id = event.getContentId();
        String cursor = event.getEventId();
        String type = switch (event.getObject()) {
            case CONFLUENCE_EVENT_OBJECT_WHITEBOARD -> "whiteboard";
            case CONFLUENCE_EVENT_OBJECT_DATABASE -> "database";
            case CONFLUENCE_EVENT_OBJECT_FOLDER -> "folder";
            default -> "embed";
        };
        ConfluenceEntity.Builder item = treeItem(type, id);
        if (id.isBlank()) {
            sink.unresolved(UnresolvedReason.UNRESOLVED_REASON_NOT_REREAD);
        } else if (gone) {
            sink.emit(delete(item, cursor));
        } else {
            rereadOrDelete(() -> crawler.rereadTreeItem(type, id, SOURCE, cursor), sink,
                    item, cursor);
        }
    }

    /** Reads again, or deletes, the group an event names. */
    private static void resolveGroup(ConfluenceEvent event, ConfluenceCrawler crawler, Output sink,
            boolean gone) throws Exception {
        String id = event.getContentId();
        String cursor = event.getEventId();
        ConfluenceEntity.Builder group = ConfluenceEntity.newBuilder().setEntityId(id)
                .setGroup(Group.newBuilder().setId(id).setName(event.getTitle()));
        if (id.isBlank()) {
            sink.unresolved(UnresolvedReason.UNRESOLVED_REASON_NOT_REREAD);
        } else if (gone) {
            sink.emit(delete(group, cursor));
        } else {
            try {
                crawler.rereadGroup(id, SOURCE, cursor);
            } catch (ConfluenceApiException e) {
                if (e.status() != 400 && e.status() != 404) {
                    throw e;
                }
                sink.emit(delete(group, cursor));
            }
        }
    }

    /** An entity naming one whiteboard, database, folder or Smart Link by id. */
    private static ConfluenceEntity.Builder treeItem(String type, String id) {
        ConfluenceEntity.Builder entity = ConfluenceEntity.newBuilder().setEntityId(id);
        return switch (type) {
            case "whiteboard" -> entity.setWhiteboard(
                    Whiteboard.newBuilder().setId(id));
            case "database" -> entity.setDatabase(
                    Database.newBuilder().setId(id));
            case "folder" -> entity.setFolder(Folder.newBuilder().setId(id));
            default -> entity.setSmartLink(SmartLink.newBuilder().setId(id));
        };
    }

    /**
     * The owner prefix ({@code page:<id>} or {@code blogpost:<id>}) of the
     * label record a {@code removed:label} event takes away, as the crawl keys
     * it; {@code null} for any other event, and for a label removed from
     * anything else (the crawl emits labels of pages and blog posts only).
     */
    private static String labelOwner(ConfluenceEvent event) {
        if (event.getObject() != ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_LABEL
                || event.getAction() != ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_REMOVED
                || event.getLabelId().isBlank()) {
            return null;
        }
        String type = containerType(event);
        String id = container(event);
        return id.isBlank() || !(type.equals("page") || type.equals("blogpost")) ? null
                : type + ":" + id;
    }

    /** The page or blog post an attachment, comment or label event belongs to. */
    private static String container(ConfluenceEvent event) {
        if (!event.getContainerId().isBlank()) {
            return event.getContainerId();
        }
        String type = event.getContentType();
        return type.equals("page") || type.equals("blogpost") ? event.getContentId() : "";
    }

    private static String containerType(ConfluenceEvent event) {
        return event.getContainerId().isBlank() ? event.getContentType() : event.getContainerType();
    }

    @FunctionalInterface
    private interface Read {
        void run() throws Exception;
    }

    /** Runs a re-read; a 404 means the object is gone, so emits a delete instead. */
    private static void rereadOrDelete(Read read, ChangeSink sink, ConfluenceEntity.Builder gone,
            String cursor) throws Exception {
        try {
            read.run();
        } catch (ConfluenceApiException e) {
            if (e.status() != 404 || gone == null) {
                throw e;
            }
            sink.emit(delete(gone, cursor));
        }
    }

    private static ConfluenceChange delete(ConfluenceEntity.Builder entity, String cursor) {
        return ConfluenceChange.newBuilder().setChangeId(UUID.randomUUID().toString())
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setEntity(entity.setIngestedAt(timestamp(Instant.now())))
                .setCursor(cursor).setSource(ChangeSource.CHANGE_SOURCE_WEBHOOK)
                .setOccurredAt(timestamp(Instant.now())).build();
    }
}
