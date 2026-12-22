package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AddLabelsRequest;
import ai.pipestream.confluence.v1.AddSpaceLabelsRequest;
import ai.pipestream.confluence.v1.AddWatcherRequest;
import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.ContentProperty;
import ai.pipestream.confluence.v1.ContentRef;
import ai.pipestream.confluence.v1.ContentStateInput;
import ai.pipestream.confluence.v1.ContentStateTarget;
import ai.pipestream.confluence.v1.ContentStatus;
import ai.pipestream.confluence.v1.ContentType;
import ai.pipestream.confluence.v1.CreateBlogPostRequest;
import ai.pipestream.confluence.v1.CreateBlogPostResponse;
import ai.pipestream.confluence.v1.CreateContentPropertyRequest;
import ai.pipestream.confluence.v1.CreateContentPropertyResponse;
import ai.pipestream.confluence.v1.CreateDatabaseRequest;
import ai.pipestream.confluence.v1.CreateFolderRequest;
import ai.pipestream.confluence.v1.CreateFooterCommentRequest;
import ai.pipestream.confluence.v1.CreateFooterCommentResponse;
import ai.pipestream.confluence.v1.CreateInlineCommentRequest;
import ai.pipestream.confluence.v1.CreateInlineCommentResponse;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.CreatePageResponse;
import ai.pipestream.confluence.v1.CreateRelationRequest;
import ai.pipestream.confluence.v1.CreateSmartLinkRequest;
import ai.pipestream.confluence.v1.CreateSpacePropertyRequest;
import ai.pipestream.confluence.v1.CreateSpacePropertyResponse;
import ai.pipestream.confluence.v1.CreateUserPropertyRequest;
import ai.pipestream.confluence.v1.CreateWhiteboardRequest;
import ai.pipestream.confluence.v1.DeleteAttachmentRequest;
import ai.pipestream.confluence.v1.DeleteBlogPostRequest;
import ai.pipestream.confluence.v1.DeleteContentPropertyRequest;
import ai.pipestream.confluence.v1.DeleteContentVersionRequest;
import ai.pipestream.confluence.v1.DeleteDatabaseRequest;
import ai.pipestream.confluence.v1.DeleteFolderRequest;
import ai.pipestream.confluence.v1.DeleteFooterCommentRequest;
import ai.pipestream.confluence.v1.DeleteInlineCommentRequest;
import ai.pipestream.confluence.v1.DeletePageRequest;
import ai.pipestream.confluence.v1.DeleteRelationRequest;
import ai.pipestream.confluence.v1.DeleteSmartLinkRequest;
import ai.pipestream.confluence.v1.DeleteSpacePropertyRequest;
import ai.pipestream.confluence.v1.DeleteUserPropertyRequest;
import ai.pipestream.confluence.v1.DeleteWhiteboardRequest;
import ai.pipestream.confluence.v1.GetUserPropertyRequest;
import ai.pipestream.confluence.v1.GetUserPropertyResponse;
import ai.pipestream.confluence.v1.InlineCommentSelection;
import ai.pipestream.confluence.v1.LabelInput;
import ai.pipestream.confluence.v1.PropertyKey;
import ai.pipestream.confluence.v1.PublishBlueprintDraftRequest;
import ai.pipestream.confluence.v1.RelationEntity;
import ai.pipestream.confluence.v1.RelationEntityType;
import ai.pipestream.confluence.v1.RemoveContentStateRequest;
import ai.pipestream.confluence.v1.RemoveLabelRequest;
import ai.pipestream.confluence.v1.RemoveSpaceLabelRequest;
import ai.pipestream.confluence.v1.RemoveWatcherRequest;
import ai.pipestream.confluence.v1.RestoreContentVersionRequest;
import ai.pipestream.confluence.v1.SetContentStateRequest;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceProperty;
import ai.pipestream.confluence.v1.UpdateAttachmentPropertiesRequest;
import ai.pipestream.confluence.v1.UpdateBlogPostRequest;
import ai.pipestream.confluence.v1.UpdateContentPropertyRequest;
import ai.pipestream.confluence.v1.UpdateFooterCommentRequest;
import ai.pipestream.confluence.v1.UpdateInlineCommentRequest;
import ai.pipestream.confluence.v1.UpdatePageTitleRequest;
import ai.pipestream.confluence.v1.UpdateSpacePropertyRequest;
import ai.pipestream.confluence.v1.UpdateUserPropertyRequest;
import ai.pipestream.confluence.v1.WatchTarget;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.InvokeActionRequest;
import ai.pipestream.integration.v1.WriteReceipt;
import java.util.Locale;

/**
 * The action steps on content of the test space: comments, blog posts, tree items, attachments,
 * content states, labels, properties, favourites, user properties and drafts.
 */
final class ContentActionSteps extends ActionProofSteps {

    ContentActionSteps(ActionProofSteps shared) {
        super(shared);
    }

    /** The custom content state of the live write suite: the run adds no state of its own to the site. */
    private static final String STATE_NAME = "pipestream-live";

    /** Comments. */
    void commentSteps(EntityRef page, String pageId) throws Exception {
        Acted footerMade = act("create_footer_comment", CreateFooterCommentRequest.newBuilder().setPageId(pageId)
                .setBody(storage("<p>footer " + run + "</p>")).build(), "");
        EntityRef footer = written("create_footer_comment makes a footer comment", footerMade, null);
        if (footer != null) {
            remember(footer, del("delete_footer_comment",
                    DeleteFooterCommentRequest.newBuilder().setId(footer.getNativeId()).build()));
            CreateFooterCommentResponse made = footerMade.result(CreateFooterCommentResponse.class);
            String before = revisions.get(footer);
            written("update_footer_comment changes its body", act("update_footer_comment",
                    UpdateFooterCommentRequest.newBuilder().setId(footer.getNativeId())
                            .setBody(storage("<p>footer v2 " + run + "</p>"))
                            .setExpectedVersion(made == null ? 0 : made.getComment().getVersion().getNumber())
                            .build(), ""), footer);
            another("update_footer_comment changes its body", before, footer);
        }
        // The comment's marker goes into the body of the page: a second receipt, of the page.
        String marked = "create_inline_comment makes an inline comment and sends the page's receipt too";
        String unmarked = revisions.get(page);
        Acted inlineMade = act("create_inline_comment",
                CreateInlineCommentRequest.newBuilder().setPageId(pageId)
                        .setBody(storage("<p>inline " + run + "</p>"))
                        .setSelection(InlineCommentSelection.newBuilder().setTextSelection("inlinetarget")
                                .setTextSelectionMatchCount(1).setTextSelectionMatchIndex(0)).build(), "");
        EntityRef inline = written(marked, inlineMade, null);
        another(marked, unmarked, page);
        if (inline != null) {
            remember(inline, del("delete_inline_comment",
                    DeleteInlineCommentRequest.newBuilder().setId(inline.getNativeId()).build()));
            CreateInlineCommentResponse made = inlineMade.result(CreateInlineCommentResponse.class);
            String before = revisions.get(inline);
            String resolved = "update_inline_comment changes its body and resolves it";
            written(resolved, act("update_inline_comment",
                    UpdateInlineCommentRequest.newBuilder().setId(inline.getNativeId())
                            .setBody(storage("<p>inline v2 " + run + "</p>"))
                            .setExpectedVersion(made == null ? 0 : made.getComment().getVersion().getNumber())
                            .setResolved(true).build(), ""), inline);
            another(resolved, before, inline);
        }
    }

    /** A blog post. */
    void blogPostSteps(String spaceId) throws Exception {
        Acted blogMade = act("create_blog_post", CreateBlogPostRequest.newBuilder().setSpaceId(spaceId)
                .setTitle(run + " blog").setBody(storage("<p>blog " + run + "</p>")).build(), "");
        EntityRef blog = written("create_blog_post makes a blog post", blogMade, null);
        if (blog != null) {
            String blogId = blog.getNativeId();
            remember(blog, del("delete_blog_post", DeleteBlogPostRequest.newBuilder().setId(blogId).build()),
                    del("delete_blog_post", DeleteBlogPostRequest.newBuilder().setId(blogId).setPurge(true).build()));
            CreateBlogPostResponse made = blogMade.result(CreateBlogPostResponse.class);
            String before = revisions.get(blog);
            written("update_blog_post changes its title and body", act("update_blog_post",
                    UpdateBlogPostRequest.newBuilder().setId(blogId).setTitle(run + " blog v2")
                            .setBody(storage("<p>blog v2 " + run + "</p>"))
                            .setExpectedVersion(made == null ? 0 : made.getBlogPost().getVersion().getNumber())
                            .build(), ""), blog);
            another("update_blog_post changes its title and body", before, blog);
        }
    }

    /** The items of the page tree. */
    void treeItemSteps(String spaceId, String pageId) throws Exception {
        EntityRef folder = written("create_folder makes a folder under the page", act("create_folder",
                CreateFolderRequest.newBuilder().setSpaceId(spaceId).setParentId(pageId).setTitle(run + " folder")
                        .build(), ""), null);
        if (folder != null) {
            remember(folder, del("delete_folder", DeleteFolderRequest.newBuilder().setId(folder.getNativeId()).build()));
        }
        EntityRef whiteboard = written("create_whiteboard makes a whiteboard under the page",
                act("create_whiteboard", CreateWhiteboardRequest.newBuilder().setSpaceId(spaceId)
                        .setParentId(pageId).setTitle(run + " whiteboard").build(), ""), null);
        if (whiteboard != null) {
            remember(whiteboard, del("delete_whiteboard",
                    DeleteWhiteboardRequest.newBuilder().setId(whiteboard.getNativeId()).build()));
        }
        EntityRef database = written("create_database makes a database under the page", act("create_database",
                CreateDatabaseRequest.newBuilder().setSpaceId(spaceId).setParentId(pageId)
                        .setTitle(run + " database").build(), ""), null);
        if (database != null) {
            remember(database, del("delete_database",
                    DeleteDatabaseRequest.newBuilder().setId(database.getNativeId()).build()));
        }
        EntityRef link = written("create_smart_link makes a Smart Link under the page", act("create_smart_link",
                CreateSmartLinkRequest.newBuilder().setSpaceId(spaceId).setParentId(pageId).setTitle(run + " link")
                        .setEmbedUrl("https://www.atlassian.com/").build(), ""), null);
        if (link != null) {
            remember(link, del("delete_smart_link",
                    DeleteSmartLinkRequest.newBuilder().setId(link.getNativeId()).build()));
        }
    }

    /** An attachment, made through Write: no action uploads one. */
    void attachmentSteps(EntityRef page, String pageId) throws Exception {
        EntityRef attachment = upload(page);
        if (attachment != null) {
            String attachmentId = attachment.getNativeId();
            remember(attachment, del("delete_attachment",
                    DeleteAttachmentRequest.newBuilder().setId(attachmentId).build()),
                    del("delete_attachment",
                            DeleteAttachmentRequest.newBuilder().setId(attachmentId).setPurge(true).build()));
            String before = revisions.get(attachment);
            int attachmentVersion = read(attachment).getPayload().unpack(Attachment.class).getVersion().getNumber();
            String label = "update_attachment_properties renames the attachment";
            written(label, act("update_attachment_properties", UpdateAttachmentPropertiesRequest.newBuilder()
                    .setContentId(pageId).setAttachmentId(attachmentId).setExpectedVersion(attachmentVersion)
                    .setTitle(run + "-renamed.bin").build(), ""), attachment);
            another(label, before, attachment);
        }
    }

    /** An idempotency key: the second call makes nothing and answers the first one's frames. */
    void idempotencySteps(String spaceId) throws Exception {
        InvokeActionRequest keyed = request("create_page", CreatePageRequest.newBuilder().setSpaceId(spaceId)
                .setTitle(run + " keyed").setBody(storage("<p>keyed</p>")).build(), run + "-key");
        Acted once = act(keyed);
        EntityRef keyedPage = written("create_page under an idempotency key makes a page", once, null);
        if (keyedPage != null) {
            String keyedId = keyedPage.getNativeId();
            remember(keyedPage, del("delete_page", DeletePageRequest.newBuilder().setId(keyedId).build()),
                    del("delete_page", DeletePageRequest.newBuilder().setId(keyedId).setPurge(true).build()));
            Acted twice = act(keyed);
            WriteReceipt again = twice.receipt();
            CreatePageResponse second2 = twice.result(CreatePageResponse.class);
            outcomes.put("the same call under the same key makes no second page and replays the receipt",
                    twice.failure() != null ? twice.failure()
                            : again == null || second2 == null ? "FRAMES_" + twice.frames().size()
                            : !second2.getPage().getId().equals(keyedId) ? "ANOTHER_PAGE"
                            : !again.getReplayed() ? "NOT_REPLAYED"
                            : !again.getRevisionId().equals(once.receipt().getRevisionId()) ? "OTHER_REVISION" : OK);

            // Versions of that page: a restore changes the page, and so does the delete of an old version.
            written("update_page_title gives the keyed page a second version", act("update_page_title",
                    UpdatePageTitleRequest.newBuilder().setId(keyedId).setTitle(run + " keyed v2").build(), ""),
                    keyedPage);
            String unrestored = revisions.get(keyedPage);
            written("restore_content_version restores version 1 and sends the page's receipt",
                    act("restore_content_version", RestoreContentVersionRequest.newBuilder()
                            .setContentId(keyedId).setVersionNumber(1).setMessage("restored by " + run).build(), ""),
                    keyedPage);
            notes.add("a version restore " + (unrestored.equals(revisions.get(keyedPage)) ? "left" : "changed")
                    + " the page's revision");
            String unpruned = revisions.get(keyedPage);
            String pruned = "delete_content_version deletes version 2 and sends the page's receipt";
            Acted pruning = act("delete_content_version", DeleteContentVersionRequest.newBuilder()
                    .setContentId(keyedId).setVersionNumber(2).build(), "");
            if (fixture.nonAdmin) {
                outcomes.put(pruned, pruning.refused(AdminOnly.DELETE_CONTENT_VERSION));
            } else {
                written(pruned, pruning, keyedPage);
            }
            notes.add("the delete of an old version " + (unpruned.equals(revisions.get(keyedPage)) ? "left"
                    : "changed") + " the page's revision");
        }
    }

    /** Content states: each changes the page, so each sends the page's receipt. */
    void contentStateSteps(EntityRef page, String pageId) throws Exception {
        String stated = "set_content_state sets a state and sends the page's receipt";
        String unstated = revisions.get(page);
        written(stated, act("set_content_state", SetContentStateRequest.newBuilder().setContentId(pageId)
                .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_CURRENT)
                .setNewState(ContentStateInput.newBuilder().setName(STATE_NAME).setColor("#2684ff"))
                .build(), ""), page);
        another(stated, unstated, page);
        String withState = revisions.get(page);
        written("remove_content_state removes the state and sends the page's receipt",
                act("remove_content_state", RemoveContentStateRequest.newBuilder().setContentId(pageId)
                        .setTarget(ContentStateTarget.CONTENT_STATE_TARGET_CURRENT).build(), ""), page);
        notes.add("the removal of a content state " + (withState.equals(revisions.get(page)) ? "left" : "changed")
                + " the page's revision");
    }

    /** A favourite of the caller: a result and no receipt. */
    void favouriteSteps(String pageId) throws Exception {
        RelationEntity caller = RelationEntity.newBuilder().setType(RelationEntityType.RELATION_ENTITY_TYPE_USER)
                .setKey("current").build();
        RelationEntity favourite = RelationEntity.newBuilder()
                .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT).setKey(pageId).build();
        outcomes.put("create_relation answers its result and no receipt", resultOnly(act("create_relation",
                CreateRelationRequest.newBuilder().setRelationName("favourite").setSource(caller)
                        .setTarget(favourite).build(), "")));
        outcomes.put("delete_relation answers its result and no receipt", resultOnly(act("delete_relation",
                DeleteRelationRequest.newBuilder().setRelationName("favourite").setSource(caller)
                        .setTarget(favourite).build(), "")));
    }

    /** A label and a property of the page: each is an entity of its own under the page. */
    void labelAndPropertySteps(String spaceId, String pageId) throws Exception {
        String tag = "pipestream-" + run.substring(run.length() - 6).toLowerCase(Locale.ROOT);
        String labelled = "add_labels adds a label and sends the label's receipt";
        EntityRef pageLabel = under(labelled, written(labelled, act("add_labels", AddLabelsRequest.newBuilder()
                .setContentId(pageId).addLabels(LabelInput.newBuilder().setName(tag)).build(), ""), null),
                "label", "page:" + pageId + "/label/");
        if (pageLabel != null) {
            remember(pageLabel, del("remove_label",
                    RemoveLabelRequest.newBuilder().setContentId(pageId).setName(tag).build()));
        }
        ContentRef onPage = ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE).setId(pageId).build();
        String propertyKey = "pipestream-act-" + run.substring(run.length() - 6);
        String propertied = "create_content_property makes a property and sends its receipt";
        Acted pageProperty = act("create_content_property", CreateContentPropertyRequest.newBuilder()
                .setContent(onPage).setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey(propertyKey)
                .setValue(value(1)).build(), "");
        EntityRef contentProperty = under(propertied, written(propertied, pageProperty, null), "content_property",
                "page:" + pageId + "/property/");
        if (contentProperty != null) {
            ContentProperty made = pageProperty.result(CreateContentPropertyResponse.class).getProperty();
            remember(contentProperty, del("delete_content_property", DeleteContentPropertyRequest.newBuilder()
                    .setContent(onPage).setPropertyId(made.getId()).build()));
            String before = revisions.get(contentProperty);
            String changed = "update_content_property changes the property and sends its receipt";
            written(changed, act("update_content_property", UpdateContentPropertyRequest.newBuilder()
                    .setContent(onPage).setPropertyId(made.getId()).setKey(PropertyKey.PROPERTY_KEY_CUSTOM)
                    .setCustomKey(propertyKey).setValue(value(2))
                    .setExpectedVersion(made.getVersion().getNumber()).build(), ""), contentProperty);
            another(changed, before, contentProperty);
        }

        // A property of the space: an entity under the space.
        String spaced = "create_space_property makes a property and sends its receipt";
        Acted ofSpace = act("create_space_property", CreateSpacePropertyRequest.newBuilder().setSpaceId(spaceId)
                .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey(propertyKey).setValue(value(1)).build(), "");
        EntityRef spaceProperty = under(spaced, written(spaced, ofSpace, null), "space_property",
                "space:" + spaceId + "/property/");
        if (spaceProperty != null) {
            SpaceProperty made = ofSpace.result(CreateSpacePropertyResponse.class).getProperty();
            remember(spaceProperty, del("delete_space_property", DeleteSpacePropertyRequest.newBuilder()
                    .setSpaceId(spaceId).setPropertyId(made.getId()).build()));
            String before = revisions.get(spaceProperty);
            String changed = "update_space_property changes the property and sends its receipt";
            written(changed, act("update_space_property", UpdateSpacePropertyRequest.newBuilder()
                    .setSpaceId(spaceId).setPropertyId(made.getId()).setKey(PropertyKey.PROPERTY_KEY_CUSTOM)
                    .setCustomKey(propertyKey).setValue(value(2))
                    .setExpectedVersion(made.getVersion().getNumber()).build(), ""), spaceProperty);
            another(changed, before, spaceProperty);
        }
        if (fixture.nonAdmin) {
            outcomes.put(spaced, ofSpace.refused(AdminOnly.CREATE_SPACE_PROPERTY));
        }

        // A label of the space: no pass reads one, so a result and no receipt, and the space stays as it is.
        Entity unlabelled = read(space);
        String testSpaceKey = unlabelled.getPayload().unpack(Space.class).getKey();
        Delete unlabel = del("remove_space_label",
                RemoveSpaceLabelRequest.newBuilder().setSpaceKey(testSpaceKey).setName(tag).build());
        Acted labelling = act("add_space_labels", AddSpaceLabelsRequest.newBuilder()
                .setSpaceKey(testSpaceKey).addLabels(LabelInput.newBuilder().setName(tag)).build(), "");
        String spaceLabelled = resultOnly(labelling);
        outcomes.put("add_space_labels answers its result and no receipt", spaceLabelled);
        if (spaceLabelled.equals(OK)) {
            fixture.spaceLabel = unlabel;
            outcomes.put("a label of the space leaves the space as Fetch sends it",
                    read(space).getRevisionId().equals(unlabelled.getRevisionId()) ? OK
                            : "CHANGED " + differing(unlabelled, read(space)));
            String removed = resultOnly(act(unlabel.actionId(), unlabel.request(), ""));
            outcomes.put("remove_space_label answers its result and no receipt", removed);
            if (removed.equals(OK)) {
                fixture.spaceLabel = null;
            }
        }
        if (fixture.nonAdmin) {
            outcomes.put("add_space_labels answers its result and no receipt",
                    labelling.refused(AdminOnly.ADD_SPACE_LABELS));
            notes.add("add_space_labels was answered: " + labelling.message()
                    .substring(0, Math.min(400, labelling.message().length())));
        }
    }

    /** Actions that write nothing the platform keeps: a result and no receipt. */
    void resultOnlySteps(String pageId) throws Exception {
        outcomes.put("add_watcher answers its result and no receipt", resultOnly(act("add_watcher",
                AddWatcherRequest.newBuilder().setTarget(WatchTarget.newBuilder().setContentId(pageId)).build(),
                "")));
        outcomes.put("remove_watcher answers its result and no receipt", resultOnly(act("remove_watcher",
                RemoveWatcherRequest.newBuilder().setTarget(WatchTarget.newBuilder().setContentId(pageId)).build(),
                "")));
    }

    /**
     * The caller's own user properties: results and no receipts; the value is read back through
     * its action.
     */
    String userPropertySteps(Acted created) throws Exception {
        CreatePageResponse firstPage = created.result(CreatePageResponse.class);
        String me = firstPage == null ? "" : firstPage.getPage().getAuthorId();
        String key = "pipestream-act-" + run.substring(run.length() - 6);
        Delete unset = del("delete_user_property",
                DeleteUserPropertyRequest.newBuilder().setUserId(me).setKey(key).build());
        String set = resultOnly(act("create_user_property", CreateUserPropertyRequest.newBuilder().setUserId(me)
                .setKey(key).setValue(value(1)).build(), ""));
        outcomes.put("create_user_property answers its result and no receipt", set);
        if (set.equals(OK)) {
            fixture.property = unset;
            String changed = resultOnly(act("update_user_property", UpdateUserPropertyRequest.newBuilder()
                    .setUserId(me).setKey(key).setValue(value(2)).build(), ""));
            if (changed.equals(OK)) {
                GetUserPropertyResponse stored = act("get_user_property", GetUserPropertyRequest.newBuilder()
                        .setUserId(me).setKey(key).build(), "").result(GetUserPropertyResponse.class);
                changed = stored != null && entries(stored.getProperty().getValue()).equals(entries(value(2)))
                        ? OK : "NOT_STORED";
            }
            outcomes.put("update_user_property answers its result and no receipt, and the new value is read",
                    changed);
            String removed = resultOnly(act(unset.actionId(), unset.request(), ""));
            outcomes.put("delete_user_property answers its result and no receipt", removed);
            if (removed.equals(OK)) {
                fixture.property = null;
            }
        }
        return me;
    }

    /** A draft, published through the blueprint route: the page it becomes has the receipt. */
    void draftSteps(String spaceId, String pageId) throws Exception {
        String draftMade = "create_page makes a draft";
        Acted drafted = act("create_page", CreatePageRequest.newBuilder().setSpaceId(spaceId).setParentId(pageId)
                .setStatus(ContentStatus.CONTENT_STATUS_DRAFT).setTitle(run + " draft")
                .setBody(storage("<p>a draft to publish</p>")).build(), "");
        WriteReceipt draftReceipt = drafted.receipt();
        if (drafted.failure() != null || draftReceipt == null || draftReceipt.getEntity().getNativeId().isEmpty()) {
            outcomes.put(draftMade, drafted.failure() != null ? "FAILED_" + drafted.failure()
                    : "FRAMES_" + drafted.frames().size());
        } else {
            outcomes.put(draftMade, OK);
            EntityRef draft = draftReceipt.getEntity();
            String draftId = draft.getNativeId();
            notes.add(draftReceipt.getRevisionId().isEmpty()
                    ? "the receipt of a draft has no revision and " + draftReceipt.getWarningsCount() + " warning(s)"
                    : "the receipt of a draft has a revision");
            remember(draft, del("delete_page", DeletePageRequest.newBuilder().setId(draftId).setDraft(true).build()));
            String spaceKey = read(space).getPayload().unpack(Space.class).getKey();
            EntityRef published = written("publish_blueprint_draft publishes the draft as a page",
                    act("publish_blueprint_draft", PublishBlueprintDraftRequest.newBuilder().setDraftId(draftId)
                            .setTitle(run + " published").setSpaceKey(spaceKey).setParentId(pageId).build(), ""),
                    null);
            if (published != null) {
                // The draft is the page now.
                made.pop();
                String publishedId = published.getNativeId();
                remember(published, del("delete_page", DeletePageRequest.newBuilder().setId(publishedId).build()),
                        del("delete_page", DeletePageRequest.newBuilder().setId(publishedId).setPurge(true).build()));
            }
        }
    }
}
