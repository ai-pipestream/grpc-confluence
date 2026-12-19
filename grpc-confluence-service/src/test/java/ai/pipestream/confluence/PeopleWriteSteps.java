package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;

/** The write steps of watches, favourites, user properties and drafts. */
final class PeopleWriteSteps extends WriteSteps {

    PeopleWriteSteps(WriteSteps shared) {
        super(shared);
    }

    /**
     * The caller's watches, relations and user properties on a page of the run, and the
     * publish of a draft through the blueprint routes.
     */
    void people(Space space, Page parent) {
        String me = parent.getAuthorId();
        String suffix = run.substring(run.length() - 8);
        AtomicReference<String> pageId = new AtomicReference<>();
        step("AddWatcher", "AddWatcher (page)", () -> {
            Page created = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(run + " watched")
                    .setBody(storage("<p>watches and relations</p>")).build()).getPage();
            trackPage(created.getId());
            pageId.set(created.getId());
            WatchTarget target = WatchTarget.newBuilder().setContentId(created.getId()).build();
            boolean before = watching(target);
            stub().addWatcher(AddWatcherRequest.newBuilder().setTarget(target).build());
            check(watching(target), "the caller does not watch the page after the add");
            List<String> watchers = new ArrayList<>();
            stub().listContentWatches(ListContentWatchesRequest.newBuilder()
                    .setContentId(created.getId()).build())
                    .forEachRemaining(row -> watchers.add(row.getWatch().getWatcher().getAccountId()));
            check(watchers.contains(me), "the page's watches do not name the caller");
            return "watching before: " + before + "; " + watchers.size() + " watch(es) on the page";
        });
        step("RemoveWatcher", "RemoveWatcher (page)", () -> {
            WatchTarget target = WatchTarget.newBuilder()
                    .setContentId(require(pageId.get(), "no page was created")).build();
            stub().removeWatcher(RemoveWatcherRequest.newBuilder().setTarget(target).build());
            check(!watching(target), "the caller still watches the page");
            return "no longer watching";
        });
        String label = "live-watch-" + suffix;
        WatchTarget labelTarget = WatchTarget.newBuilder().setLabelName(label).build();
        boolean labelWatched = step("AddWatcher", "AddWatcher (label)", () -> {
            stub().addLabels(AddLabelsRequest.newBuilder()
                    .setContentId(require(pageId.get(), "no page was created"))
                    .addLabels(LabelInput.newBuilder().setName(label)).build());
            stub().addWatcher(AddWatcherRequest.newBuilder().setTarget(labelTarget).build());
            check(watching(labelTarget), "the caller does not watch the label after the add");
            return "watching label " + label;
        });
        step("RemoveWatcher", "RemoveWatcher (label)", () -> {
            if (!labelWatched) {
                throw new Skip("no label was watched");
            }
            stub().removeWatcher(RemoveWatcherRequest.newBuilder().setTarget(labelTarget).build());
            check(!watching(labelTarget), "the caller still watches the label");
            return "no longer watching";
        });
        WatchTarget spaceTarget = WatchTarget.newBuilder().setSpaceKey(space.getKey()).build();
        AtomicReference<Boolean> spaceWatchedBefore = new AtomicReference<>();
        step("AddWatcher", "AddWatcher (space)", () -> {
            boolean before = watching(spaceTarget);
            if (before) {
                stub().removeWatcher(RemoveWatcherRequest.newBuilder().setTarget(spaceTarget).build());
                check(!watching(spaceTarget), "the caller still watches the space");
            }
            spaceWatchedBefore.set(before);
            cleanups.add(() -> {
                if (Boolean.TRUE.equals(spaceWatchedBefore.get())) {
                    remove("space watch of the caller", () -> stub().addWatcher(
                            AddWatcherRequest.newBuilder().setTarget(spaceTarget).build()));
                }
            });
            stub().addWatcher(AddWatcherRequest.newBuilder().setTarget(spaceTarget).build());
            check(watching(spaceTarget), "the caller does not watch the space after the add");
            List<SpaceWatch> bySpace = new ArrayList<>();
            stub().listSpaceWatches(ListSpaceWatchesRequest.newBuilder()
                    .setSpaceKey(space.getKey()).build())
                    .forEachRemaining(row -> bySpace.add(row.getWatch()));
            check(bySpace.stream().anyMatch(watch -> watch.getWatcher().getAccountId().equals(me)),
                    "the space's watches do not name the caller");
            List<SpaceWatch> byContent = new ArrayList<>();
            stub().listSpaceWatches(ListSpaceWatchesRequest.newBuilder()
                    .setContentId(require(pageId.get(), "no page was created")).build())
                    .forEachRemaining(row -> byContent.add(row.getWatch()));
            check(byContent.stream().anyMatch(watch -> watch.getWatcher().getAccountId().equals(me)),
                    "the watches of the page's space do not name the caller");
            return "watching before: " + before + "; " + bySpace.size() + " watch(es) by space key, "
                    + byContent.size() + " by content id";
        });
        step("RemoveWatcher", "RemoveWatcher (space)", () -> {
            boolean before = require(spaceWatchedBefore.get(), "the space was not watched");
            stub().removeWatcher(RemoveWatcherRequest.newBuilder().setTarget(spaceTarget).build());
            check(!watching(spaceTarget), "the caller still watches the space");
            if (before) {
                stub().addWatcher(AddWatcherRequest.newBuilder().setTarget(spaceTarget).build());
                check(watching(spaceTarget), "the caller's earlier watch was not put back");
            }
            spaceWatchedBefore.set(false);
            return before ? "removed, then put back as it was before the run" : "no longer watching";
        });

        RelationEntity caller = RelationEntity.newBuilder()
                .setType(RelationEntityType.RELATION_ENTITY_TYPE_USER).setKey("current").build();
        boolean related = step("CreateRelation", "CreateRelation (favourite, caller to page)", () -> {
            String id = require(pageId.get(), "no page was created");
            RelationEntity target = RelationEntity.newBuilder()
                    .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT).setKey(id).build();
            Relation made = stub().createRelation(CreateRelationRequest.newBuilder()
                    .setRelationName("favourite").setSource(caller).setTarget(target).build())
                    .getRelation();
            check(made.getName().equals("favourite"), "the relation answered is " + made.getName());
            Relation read = stub().getRelation(GetRelationRequest.newBuilder()
                    .setRelationName("favourite").setSource(caller).setTarget(target)
                    .addExpand(RelationExpansion.RELATION_EXPANSION_RELATION_DATA)
                    .addExpand(RelationExpansion.RELATION_EXPANSION_SOURCE)
                    .addExpand(RelationExpansion.RELATION_EXPANSION_TARGET).build()).getRelation();
            check(read.getTarget().getContent().getId().equals(id),
                    "the target read back is " + read.getTarget().getContent().getId());
            check(read.getSource().getUser().getAccountId().equals(me),
                    "the source read back is not the caller");
            return "read back with its data (created " + (read.getData().hasCreatedAt() ? "at a time"
                    : "with no time") + ")";
        });
        optional("ListRelationTargets", "ListRelationTargets (the caller's favourites)", () -> {
            String id = require(pageId.get(), "no page was created");
            if (!related) {
                throw new Skip("no relation was created");
            }
            check(favourites().contains(id), "the caller's favourites do not hold the page");
            return "the caller's favourites hold the page";
        });
        optional("ListRelationSources", "ListRelationSources (who holds the page as a favourite)",
                () -> {
                    String id = require(pageId.get(), "no page was created");
                    if (!related) {
                        throw new Skip("no relation was created");
                    }
                    List<String> sources = new ArrayList<>();
                    stub().listRelationSources(ListRelationSourcesRequest.newBuilder()
                            .setRelationName("favourite")
                            .setTarget(RelationEntity.newBuilder()
                                    .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT)
                                    .setKey(id))
                            .setSourceType(RelationEntityType.RELATION_ENTITY_TYPE_USER)
                            .addExpand(RelationExpansion.RELATION_EXPANSION_SOURCE).build())
                            .forEachRemaining(row -> sources.add(
                                    row.getRelation().getSource().getUser().getAccountId()));
                    check(sources.contains(me),
                            "the page's favourite sources do not name the caller");
                    return "the sources name the caller";
                });
        step("DeleteRelation", "DeleteRelation", () -> {
            if (!related) {
                throw new Skip("no relation was created");
            }
            String id = require(pageId.get(), "no page was created");
            stub().deleteRelation(DeleteRelationRequest.newBuilder().setRelationName("favourite")
                    .setSource(caller).setTarget(RelationEntity.newBuilder()
                            .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT).setKey(id))
                    .build());
            try {
                stub().getRelation(GetRelationRequest.newBuilder().setRelationName("favourite")
                        .setSource(caller).setTarget(RelationEntity.newBuilder()
                                .setType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT).setKey(id))
                        .build());
            } catch (StatusRuntimeException e) {
                check(e.getStatus().getCode() == Status.Code.NOT_FOUND, "the read after the delete "
                        + "answered " + describe(e));
                return "the relation is gone (NOT_FOUND)";
            }
            throw new AssertionError("the relation still reads back after the delete");
        });

        String key = "pipestream-live-" + suffix;
        AtomicReference<Boolean> stored = new AtomicReference<>(false);
        step("CreateUserProperty", "CreateUserProperty", () -> {
            stub().createUserProperty(CreateUserPropertyRequest.newBuilder().setUserId(me)
                    .setKey(key).setValue(userPropertyValue(1)).build());
            stored.set(true);
            cleanups.add(() -> {
                if (stored.get()) {
                    remove("user property " + key, () -> stub().deleteUserProperty(
                            DeleteUserPropertyRequest.newBuilder().setUserId(me).setKey(key).build()));
                }
            });
            UserProperty read = stub().getUserProperty(GetUserPropertyRequest.newBuilder()
                    .setUserId(me).setKey(key).build()).getProperty();
            check(entries(read.getValue()).equals(entries(userPropertyValue(1))),
                    "the value read back is " + read.getValue());
            check(userPropertyKeys(me).contains(key), "the user's property keys do not hold " + key);
            return "read back and listed";
        });
        step("UpdateUserProperty", "UpdateUserProperty", () -> {
            if (!stored.get()) {
                throw new Skip("no user property was created");
            }
            stub().updateUserProperty(UpdateUserPropertyRequest.newBuilder().setUserId(me)
                    .setKey(key).setValue(userPropertyValue(2)).build());
            UserProperty read = stub().getUserProperty(GetUserPropertyRequest.newBuilder()
                    .setUserId(me).setKey(key).build()).getProperty();
            check(entries(read.getValue()).equals(entries(userPropertyValue(2))),
                    "the value read back is " + read.getValue());
            return "new value read back";
        });
        step("DeleteUserProperty", "DeleteUserProperty", () -> {
            if (!stored.get()) {
                throw new Skip("no user property was created");
            }
            stub().deleteUserProperty(DeleteUserPropertyRequest.newBuilder().setUserId(me)
                    .setKey(key).build());
            stored.set(false);
            check(!userPropertyKeys(me).contains(key), "the user's property keys still hold " + key);
            return "the key is no longer listed";
        });

        optional("PublishBlueprintDraft", "PublishBlueprintDraft (shared draft)",
                () -> publishDraft(space, parent, false));
        optional("PublishBlueprintDraft", "PublishBlueprintDraft (legacy draft)",
                () -> publishDraft(space, parent, true));
    }

    private boolean watching(WatchTarget target) {
        return stub().getWatchStatus(GetWatchStatusRequest.newBuilder().setTarget(target).build())
                .getWatching();
    }

    /** The ids of the content the caller holds as a favourite. */
    private List<String> favourites() {
        List<String> ids = new ArrayList<>();
        stub().listRelationTargets(ListRelationTargetsRequest.newBuilder()
                .setRelationName("favourite")
                .setSource(RelationEntity.newBuilder()
                        .setType(RelationEntityType.RELATION_ENTITY_TYPE_USER).setKey("current"))
                .setTargetType(RelationEntityType.RELATION_ENTITY_TYPE_CONTENT)
                .addExpand(RelationExpansion.RELATION_EXPANSION_TARGET).build())
                .forEachRemaining(row -> ids.add(row.getRelation().getTarget().getContent().getId()));
        return ids;
    }

    private List<String> userPropertyKeys(String userId) {
        List<String> keys = new ArrayList<>();
        stub().listUserPropertyKeys(ListUserPropertyKeysRequest.newBuilder().setUserId(userId)
                .build()).forEachRemaining(row -> keys.add(row.getKey()));
        return keys;
    }

    private PropertyValue userPropertyValue(int step) {
        return PropertyValue.newBuilder().setObjectValue(PropertyObject.newBuilder()
                .addEntries(PropertyEntry.newBuilder().setKey("run")
                        .setValue(PropertyValue.newBuilder().setStringValue(run)))
                .addEntries(PropertyEntry.newBuilder().setKey("step")
                        .setValue(PropertyValue.newBuilder().setIntegerValue(step)))).build();
    }

    private static Map<String, PropertyValue> entries(PropertyValue object) {
        Map<String, PropertyValue> entries = new TreeMap<>();
        object.getObjectValue().getEntriesList().forEach(entry ->
                entries.put(entry.getKey(), entry.getValue()));
        return entries;
    }

    /** Publishes a draft page of the run through a blueprint route and reads it back. */
    private String publishDraft(Space space, Page parent, boolean legacy) {
        String title = run + (legacy ? " legacy draft" : " shared draft");
        Page draft = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                .setParentId(parent.getId()).setStatus(ContentStatus.CONTENT_STATUS_DRAFT)
                .setTitle(title).setBody(storage("<p>a draft to publish</p>")).build()).getPage();
        trackPage(draft.getId());
        Page published = stub().publishBlueprintDraft(PublishBlueprintDraftRequest.newBuilder()
                .setDraftId(draft.getId()).setTitle(title + ", published")
                .setSpaceKey(space.getKey()).setParentId(parent.getId()).setLegacyDraft(legacy)
                .build()).getPage();
        check(published.getStatus() == ContentStatus.CONTENT_STATUS_CURRENT,
                "the page answered is " + published.getStatus());
        Page read = stub().getPage(GetPageRequest.newBuilder().setId(published.getId()).build())
                .getPage();
        check(read.getStatus() == ContentStatus.CONTENT_STATUS_CURRENT,
                "the page read back is " + read.getStatus());
        check(read.getTitle().equals(title + ", published"), "the title read back is "
                + read.getTitle());
        return "draft " + draft.getId() + " published as page " + published.getId();
    }
}
