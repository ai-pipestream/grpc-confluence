package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.StatusRuntimeException;
import java.util.function.Predicate;

/**
 * The change steps of blog posts: create, update, comment, restrictions, trash, restore and purge.
 */
final class BlogChangeSteps extends ChangeSteps {

    BlogChangeSteps(ChangeSteps shared) {
        super(shared);
    }

    private boolean blogRestricted;
    private boolean blogUnrestricted;

    String createBlog() {
        fixture.blog = stub().createBlogPost(CreateBlogPostRequest.newBuilder().setSpaceId(fixture.space.getId())
                .setTitle(run).setBody(storage("<p>Change feed blog " + run + ".</p>")).build())
                .getBlogPost();
        String blogId = fixture.blog.getId();
        cleanups.add(() -> purgeBlog(blogId));
        return "blog post " + fixture.blog.getId();
    }

    String updateBlog() {
        fixture.blog = stub().updateBlogPost(UpdateBlogPostRequest.newBuilder().setId(fixture.blog.getId())
                .setTitle(run).setBody(storage("<p>Change feed blog " + run + ", edited.</p>"))
                .setExpectedVersion(fixture.blog.getVersion().getNumber()).build()).getBlogPost();
        return "version " + fixture.blog.getVersion().getNumber();
    }

    String blogComment() {
        fixture.comment = stub().createFooterComment(CreateFooterCommentRequest.newBuilder()
                .setBlogPostId(fixture.blog.getId()).setBody(storage("<p>blog comment " + run + "</p>"))
                .build()).getComment();
        return "comment " + fixture.comment.getId();
    }

    String blogCommentEvent() throws Exception {
        ConfluenceChange change = expect(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_COMMENT,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, null)
                && onContainer(event, fixture.blog.getId(), fixture.comment.getId()),
                c -> c.getEntity().hasComment() && c.getEntity().getEntityId().equals(fixture.comment.getId()));
        return event(change) + " -> comment upsert from the blog post re-read";
    }

    String deleteBlog(boolean purge) {
        stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder().setId(fixture.blog.getId()).setPurge(purge)
                .build());
        return purge ? "purged" : "trashed";
    }

    // --- restrictions on a blog post -------------------------------------------------------

    private ContentRef blogRef() {
        return ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_BLOG_POST).setId(fixture.blog.getId())
                .build();
    }

    String restrictBlog() {
        stub().addContentPermissions(AddContentPermissionsRequest.newBuilder().setContent(blogRef())
                .addPermissions(ContentPermissionGrant.newBuilder()
                        .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UPDATE)
                        .addPrincipals(self()))
                .build());
        stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(blogRef())
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_EDIT_RESTRICTED).build());
        blogRestricted = true;
        return "update permission for the author; edit restricted";
    }

    private Predicate<ConfluenceEvent> blogPermissionsEvent() {
        return event -> isAbout(event, ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PERMISSIONS_UPDATED, fixture.blog.getId());
    }

    String blogRestrictedEvent() throws Exception {
        if (!blogRestricted) {
            throw new Skip("the blog post was not restricted");
        }
        String owner = "blogpost:" + fixture.blog.getId() + "/permission/";
        ConfluenceChange change = expectUnsure(blogPermissionsEvent(), "blog post permissions",
                c -> c.getEntity().hasContentPermission()
                        && c.getEntity().getEntityId().startsWith(owner)
                        && c.getEntity().getContentPermission().getPrincipal().getPrincipalId()
                                .equals(fixture.page.getAuthorId()));
        return event(change) + " -> " + change.getEntity().getContentPermission().getOperation()
                + " permission for the author";
    }

    String unrestrictBlog() throws Skip {
        if (!blogRestricted) {
            throw new Skip("the blog post was not restricted");
        }
        stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(blogRef())
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN).build());
        stub().deleteContentPermissions(DeleteContentPermissionsRequest.newBuilder()
                .setContent(blogRef()).setAllowSelfLockout(true).build());
        blogUnrestricted = true;
        return "open; direct permissions removed";
    }

    String blogUnrestrictedEvent() throws Exception {
        if (!blogUnrestricted) {
            throw new Skip("the blog post restrictions were not removed");
        }
        String state = "blogpost:" + fixture.blog.getId() + "/restriction-state";
        String owner = "blogpost:" + fixture.blog.getId() + "/permission/";
        Predicate<ConfluenceChange> isState = c -> c.getEntity().getEntityId().equals(state);
        awaitUnsure(blogPermissionsEvent(), "blog post permissions");
        Drained drained = drain(blogPermissionsEvent(), isState);
        ConfluenceChange restriction = find(drained, blogPermissionsEvent(), isState);
        String eventId = restriction.getEvent().getEventId();
        for (WatchedChanges.Streamed message : drained.streamed()) {
            if (message.hasChange() && message.getChange().getEvent().getEventId().equals(eventId)) {
                check(!message.getChange().getEntity().getEntityId().startsWith(owner),
                        "a direct permission is still streamed: "
                                + message.getChange().getEntity().getEntityId());
            }
        }
        return event(restriction) + " -> restriction state "
                + restriction.getEntity().getRestrictionState().getState() + ", no direct permission";
    }

    // --- a blog post back from the trash ---------------------------------------------------

    String restoreBlog() throws Skip {
        try {
            fixture.blog = stub().getBlogPost(GetBlogPostRequest.newBuilder().setId(fixture.blog.getId()).build())
                    .getBlogPost();
            fixture.blog = stub().updateBlogPost(UpdateBlogPostRequest.newBuilder().setId(fixture.blog.getId())
                    .setTitle(run).setStatus(ContentStatus.CONTENT_STATUS_CURRENT)
                    .setBody(storage("<p>Change feed blog " + run + ", restored.</p>"))
                    .setExpectedVersion(fixture.blog.getVersion().getNumber()).build()).getBlogPost();
        } catch (StatusRuntimeException e) {
            throw new Skip("the site refused the restore: " + e.getStatus().getCode() + " "
                    + e.getStatus().getDescription());
        }
        fixture.blogRestored = true;
        return "restored at version " + fixture.blog.getVersion().getNumber();
    }

    String blogRestoredEvent() throws Exception {
        if (!fixture.blogRestored) {
            throw new Skip("the blog post was not restored");
        }
        ConfluenceChange change = expectUnsure(event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_RESTORED, fixture.blog.getId()),
                "blog post restored",
                c -> c.getEntity().hasBlogPost() && c.getEntity().getEntityId().equals(fixture.blog.getId()));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        return event(change) + " -> blog post upsert, version "
                + change.getEntity().getBlogPost().getVersion().getNumber();
    }
}
