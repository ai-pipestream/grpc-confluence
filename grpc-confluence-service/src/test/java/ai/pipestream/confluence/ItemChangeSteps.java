package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * The change steps of the non-page content tree: whiteboards, databases, folders and smart links,
 * created, restricted and unrestricted.
 */
final class ItemChangeSteps extends ChangeSteps {

    ItemChangeSteps(ChangeSteps shared) {
        super(shared);
    }

    private final Map<Item, String> items = new EnumMap<>(Item.class);
    private final Set<Item> restricted = EnumSet.noneOf(Item.class);
    private final Set<Item> unrestricted = EnumSet.noneOf(Item.class);

    // --- restrictions on folders, whiteboards and databases --------------------------------

    private ContentRef ref(Item item) {
        return ContentRef.newBuilder().setType(item.type).setId(items.get(item)).build();
    }

    String createItem(Item item) {
        String title = run + " " + item.kind;
        String id = switch (item) {
            case FOLDER -> stub().createFolder(CreateFolderRequest.newBuilder().setSpaceId(fixture.space.getId())
                    .setParentId(fixture.parent.getId()).setTitle(title).build()).getFolder().getId();
            case WHITEBOARD -> stub().createWhiteboard(CreateWhiteboardRequest.newBuilder()
                    .setSpaceId(fixture.space.getId()).setParentId(fixture.parent.getId()).setTitle(title).build())
                    .getWhiteboard().getId();
            case DATABASE -> stub().createDatabase(CreateDatabaseRequest.newBuilder()
                    .setSpaceId(fixture.space.getId()).setParentId(fixture.parent.getId()).setTitle(title).build())
                    .getDatabase().getId();
            case SMART_LINK -> stub().createSmartLink(CreateSmartLinkRequest.newBuilder()
                    .setSpaceId(fixture.space.getId()).setParentId(fixture.parent.getId()).setTitle(title)
                    .setEmbedUrl("https://www.atlassian.com/").build()).getSmartLink().getId();
        };
        check(!id.isEmpty(), "the " + item.kind + " answered no id");
        items.put(item, id);
        cleanups.add(() -> {
            try {
                switch (item) {
                    case FOLDER -> stub().deleteFolder(DeleteFolderRequest.newBuilder().setId(id).build());
                    case WHITEBOARD -> stub().deleteWhiteboard(DeleteWhiteboardRequest.newBuilder()
                            .setId(id).build());
                    case DATABASE -> stub().deleteDatabase(DeleteDatabaseRequest.newBuilder().setId(id)
                            .build());
                    case SMART_LINK -> stub().deleteSmartLink(DeleteSmartLinkRequest.newBuilder()
                            .setId(id).build());
                }
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                    throw e;
                }
            }
        });
        return item.kind + " " + id;
    }

    /** A created folder, whiteboard, database or Smart Link is read and sent. */
    String itemCreatedEvent(Item item) throws Exception {
        String id = items.get(item);
        if (id == null) {
            throw new Skip("the " + item.kind + " was not created");
        }
        ConfluenceChange change = expectUnsure(event -> isAbout(event, item.object,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, id), item.kind + " created",
                c -> c.getEntity().getEntityId().equals(id) && holds(c.getEntity(), item));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        return event(change) + " -> " + item.kind + " upsert";
    }

    private static boolean holds(ConfluenceEntity entity, Item item) {
        return switch (item) {
            case FOLDER -> entity.hasFolder();
            case WHITEBOARD -> entity.hasWhiteboard();
            case DATABASE -> entity.hasDatabase();
            case SMART_LINK -> entity.hasSmartLink();
        };
    }

    String restrictItem(Item item) throws Skip {
        String id = items.get(item);
        if (id == null) {
            throw new Skip("the " + item.kind + " was not created");
        }
        stub().addContentPermissions(AddContentPermissionsRequest.newBuilder().setContent(ref(item))
                .addPermissions(ContentPermissionGrant.newBuilder()
                        .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UPDATE)
                        .addPrincipals(self()))
                .build());
        stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(ref(item))
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_EDIT_RESTRICTED).build());
        restricted.add(item);
        return item.kind + " " + id + ", update permission for the author; edit restricted";
    }

    private Predicate<ConfluenceEvent> itemEvent(Item item) {
        return event -> isAbout(event, item.object,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PERMISSIONS_UPDATED, items.get(item));
    }

    String itemRestrictedEvent(Item item) throws Exception {
        if (!restricted.contains(item)) {
            throw new Skip("the " + item.kind + " was not restricted");
        }
        String owner = item.kind + ":" + items.get(item) + "/permission/";
        ConfluenceChange change = expect(itemEvent(item), c -> c.getEntity().hasContentPermission()
                && c.getEntity().getEntityId().startsWith(owner)
                && c.getEntity().getContentPermission().getPrincipal().getPrincipalId()
                        .equals(fixture.page.getAuthorId()));
        return event(change) + " -> " + change.getEntity().getContentPermission().getOperation()
                + " permission for the author";
    }

    String unrestrictItem(Item item) throws Exception {
        if (!restricted.contains(item)) {
            throw new Skip("the " + item.kind + " was not restricted");
        }
        stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(ref(item))
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN).build());
        stub().deleteContentPermissions(DeleteContentPermissionsRequest.newBuilder()
                .setContent(ref(item)).setAllowSelfLockout(true).build());
        unrestricted.add(item);
        return "open; direct permissions removed";
    }

    String itemUnrestrictedEvent(Item item) throws Exception {
        if (!unrestricted.contains(item)) {
            throw new Skip("the " + item.kind + " restrictions were not removed");
        }
        String state = item.kind + ":" + items.get(item) + "/restriction-state";
        String owner = item.kind + ":" + items.get(item) + "/permission/";
        Predicate<ConfluenceChange> isState = c -> c.getEntity().getEntityId().equals(state);
        Drained drained = drainUntil(itemEvent(item), isState);
        ConfluenceChange restriction = find(drained, itemEvent(item), isState);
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
}
