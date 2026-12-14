package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.TimeUnit;
import com.google.protobuf.Timestamp;

/**
 * The steps that run extract passes on the run's own space: the CQL step, deletes by absence and
 * their repair, and search.
 */
final class PassChangeSteps extends ChangeSteps {

    PassChangeSteps(ChangeSteps shared) {
        super(shared);
    }

    /** How long a step waits for one pass of a stream. */
    static final Duration PASS_WAIT = Duration.ofMinutes(5);
    /** Most passes a step runs while the site's search index or listings catch up. */
    private static final int MAX_PASSES = 12;
    private static final Duration PASS_PAUSE = Duration.ofSeconds(10);
    private Page keptPage;
    private Page purgedPage;
    private Page trashedPage;
    private Comment keptComment;
    private Comment removedComment;
    private Attachment keptAttachment;
    private Attachment removedAttachment;
    private String removedFolderId;
    private String passCursor;
    private boolean absenceChecked;
    private boolean absenceDeleted;

    // --- passes without the event queue ----------------------------------------------------

    /** What one pass sent. */
    private record PassResult(List<ConfluenceChange> changes, PassCompleted completed) {

        /** The first change about {@code entityId}, or {@code null}. */
        ConfluenceChange change(String entityId) {
            for (ConfluenceChange change : changes) {
                if (change.getEntity().getEntityId().equals(entityId)) {
                    return change;
                }
            }
            return null;
        }
    }

    /** The client end of a stream that is read until its first pass ends. */
    private static final class PassObserver implements StreamObserver<WatchChangesResponse> {
        private final List<ConfluenceChange> changes = new ArrayList<>();
        private final CompletableFuture<PassCompleted> done = new CompletableFuture<>();

        @Override
        public void onNext(WatchChangesResponse value) {
            if (value.hasChange() && !done.isDone()) {
                synchronized (changes) {
                    changes.add(value.getChange());
                }
            } else if (value.hasPassCompleted()) {
                done.complete(value.getPassCompleted());
            }
        }

        @Override
        public void onError(Throwable t) {
            done.completeExceptionally(t);
        }

        @Override
        public void onCompleted() {
            done.completeExceptionally(new IllegalStateException("the stream ended before its pass"));
        }

        List<ConfluenceChange> changes() {
            synchronized (changes) {
                return List.copyOf(changes);
            }
        }
    }

    /**
     * Runs one pass over the own space from {@code cursor}, on a new stream
     * of the service that has no event queue. The stream is ended after the
     * pass; the next one goes on with what this one learned to exist. The
     * pass reads concurrently, so its exchanges are one unordered group.
     */
    PassResult pass(String cursor) throws Exception {
        PassObserver observer = new PassObserver();
        WatchChangesRequest request = WatchChangesRequest.newBuilder()
                .setSync(SyncRequest.newBuilder().addSpaceKeys(ownSpaceKey))
                .setResumeCursor(cursor)
                .setPollInterval(com.google.protobuf.Duration.newBuilder().setSeconds(86_400))
                .build();
        Context.CancellableContext context = Context.current().withCancellation();
        tape.unordered(true);
        Thread stream = Thread.ofVirtual().name("pass-stream").start(
                () -> context.run(() -> passes.watchChanges(request, observer)));
        try {
            PassCompleted completed = observer.done.get(PASS_WAIT.toSeconds(), TimeUnit.SECONDS);
            return new PassResult(observer.changes(), completed);
        } catch (ExecutionException e) {
            throw new AssertionError("the pass failed: " + Status.fromThrowable(e.getCause()));
        } catch (TimeoutException e) {
            throw new AssertionError("the pass did not end within " + PASS_WAIT);
        } finally {
            context.cancel(null);
            stream.interrupt();
            stream.join(Duration.ofSeconds(30));
            tape.unordered(false);
        }
    }

    private Page ownPage(String name) {
        return stub().createPage(CreatePageRequest.newBuilder().setSpaceId(fixture.ownSpace.getId())
                .setTitle(run + " " + name)
                .setBody(storage("<p>The " + name + " page of " + run + ".</p>")).build()).getPage();
    }

    private Comment ownComment(String text) {
        return stub().createFooterComment(CreateFooterCommentRequest.newBuilder()
                .setPageId(keptPage.getId()).setBody(storage("<p>" + text + " " + run + "</p>"))
                .build()).getComment();
    }

    private static Instant instant(Timestamp at) {
        return Instant.ofEpochSecond(at.getSeconds(), at.getNanos());
    }

    /**
     * Fills the own space: a page that stays, with a comment, an attachment
     * and a folder that will be removed, a page that will be purged and a
     * page that will be trashed. The passes start from a cursor one second
     * after the last of them was created, so none is crawled in full.
     */
    String passSetup() throws Exception {
        if (fixture.ownSpace == null) {
            throw new Skip("the own space was not created");
        }
        keptPage = ownPage("kept");
        purgedPage = ownPage("purged");
        removedComment = ownComment("removed comment");
        removedAttachment = upload(keptPage.getId(), run + "-removed.txt",
                ("removed attachment " + run + "\n").getBytes(StandardCharsets.UTF_8));
        removedFolderId = stub().createFolder(CreateFolderRequest.newBuilder()
                .setSpaceId(fixture.ownSpace.getId()).setParentId(keptPage.getId())
                .setTitle(run + " removed folder").build()).getFolder().getId();
        trashedPage = ownPage("trashed");
        check(trashedPage.getVersion().hasCreatedAt(), "the last page answered no version time");
        passCursor = instant(trashedPage.getVersion().getCreatedAt()).plusSeconds(1).toString();
        return "pages " + keptPage.getId() + " (kept), " + purgedPage.getId() + ", "
                + trashedPage.getId() + "; comment " + removedComment.getId() + ", attachment "
                + removedAttachment.getId() + ", folder " + removedFolderId + "; cursor " + passCursor;
    }

    private void requirePassSetup() throws Skip {
        if (passCursor == null) {
            throw new Skip("the own space was not filled");
        }
    }

    /**
     * A comment and an attachment added to a page do not change its version.
     * A pass from a cursor after the page's last version sends them from its
     * CQL search and does not send the page again. The search index lags, so
     * the pass is run again until it does.
     */
    String cqlPass() throws Exception {
        requirePassSetup();
        events.pause(Duration.ofSeconds(5));
        keptComment = ownComment("added comment");
        keptAttachment = upload(keptPage.getId(), run + "-added.txt",
                ("added attachment " + run + "\n").getBytes(StandardCharsets.UTF_8));
        String missing = "";
        for (int number = 1; number <= MAX_PASSES; number++) {
            if (number > 1) {
                events.pause(PASS_PAUSE);
            }
            PassResult result = pass(passCursor);
            ConfluenceChange comment = result.change(keptComment.getId());
            ConfluenceChange file = result.change(keptAttachment.getId());
            if (comment == null || file == null) {
                missing = (comment == null ? "the comment" : "") + (comment == null && file == null
                        ? " and " : "") + (file == null ? "the attachment" : "");
                continue;
            }
            for (ConfluenceChange change : List.of(comment, file)) {
                check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                        "operation " + change.getOperation());
                check(change.getSource() == ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL,
                        "source " + change.getSource());
                check(change.hasModifiedAt(), change.getEntity().getEntityId()
                        + " carries no modified_at, so it did not come from the CQL search");
            }
            check(comment.getEntity().hasComment(), "the comment change holds no comment");
            check(file.getEntity().hasAttachment(), "the attachment change holds no attachment");
            check(result.change(keptPage.getId()) == null,
                    "the page was sent again, so the pass crawled it in full");
            check(result.change(removedComment.getId()) == null,
                    "the comment from before the cursor was sent");
            check(!result.completed().getAbsenceDeletesOff(), "deletes by absence are off");
            return "pass " + number + " sent the comment and the attachment from the CQL search,"
                    + " not the page; " + result.changes().size() + " change(s) in the pass";
        }
        throw new AssertionError("after " + MAX_PASSES + " passes the CQL step had not sent "
                + missing);
    }

    private Map<String, String> removedItems() {
        Map<String, String> removed = new LinkedHashMap<>();
        removed.put(purgedPage.getId(), "the purged page");
        removed.put(trashedPage.getId(), "the trashed page");
        removed.put(removedComment.getId(), "the comment");
        removed.put(removedAttachment.getId(), "the attachment");
        removed.put(removedFolderId, "the folder");
        return removed;
    }

    /** Removes five items; the first pass that does not list them deletes nothing. */
    String absenceFirstMiss() throws Exception {
        requirePassSetup();
        purgePage(purgedPage.getId());
        stub().deletePage(DeletePageRequest.newBuilder().setId(trashedPage.getId()).build());
        stub().deleteFooterComment(DeleteFooterCommentRequest.newBuilder()
                .setId(removedComment.getId()).build());
        stub().deleteAttachment(DeleteAttachmentRequest.newBuilder()
                .setId(removedAttachment.getId()).build());
        stub().deleteAttachment(DeleteAttachmentRequest.newBuilder()
                .setId(removedAttachment.getId()).setPurge(true).build());
        stub().deleteFolder(DeleteFolderRequest.newBuilder().setId(removedFolderId).build());
        absenceChecked = true;
        PassResult result = pass(passCursor);
        Map<String, String> removed = removedItems();
        List<String> early = new ArrayList<>();
        for (ConfluenceChange change : result.changes()) {
            if (change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE) {
                early.add(removed.getOrDefault(change.getEntity().getEntityId(),
                        change.getEntity().getEntityId()));
            }
        }
        check(early.isEmpty(), "the first pass after the removal already deleted " + early);
        return "a page purged, a page trashed, a comment, an attachment and a folder removed; the"
                + " pass sent no delete (" + result.changes().size() + " change(s))";
    }

    /**
     * The passes after the first miss delete what is still not listed, once
     * a direct read confirms each; nothing else is deleted. A listing can
     * show a removed item a little longer, so the pass is run again until
     * all five deletes were sent.
     */
    String absenceDeletes() throws Exception {
        if (!absenceChecked) {
            throw new Skip("nothing was removed");
        }
        Map<String, String> removed = removedItems();
        Set<String> deleted = new LinkedHashSet<>();
        PassResult result = null;
        int number = 0;
        while (deleted.size() < removed.size() && number < MAX_PASSES) {
            if (number > 0) {
                events.pause(PASS_PAUSE);
            }
            number++;
            result = pass(passCursor);
            for (ConfluenceChange change : result.changes()) {
                if (change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE) {
                    String id = change.getEntity().getEntityId();
                    check(removed.containsKey(id), "pass " + number + " deleted " + id
                            + ", which was not removed");
                    deleted.add(id);
                }
            }
        }
        List<String> missing = new ArrayList<>();
        removed.forEach((id, name) -> {
            if (!deleted.contains(id)) {
                missing.add(name);
            }
        });
        check(missing.isEmpty(), "after " + number + " more pass(es) no delete was sent for "
                + missing);
        check(result.completed().getHeldDeleteCount() == 0, result.completed().getHeldDeleteCount()
                + " delete(s) are still held");
        absenceDeleted = true;
        return "after " + number + " more pass(es) deletes were sent for the purged page, the"
                + " trashed page, the comment, the attachment and the folder, and for nothing else";
    }

    /**
     * Restores the trashed page. A pass from a cursor after the restore does
     * not find it changed; it lists a page it no longer knows, reads it and
     * sends it.
     */
    String absenceRepair() throws Exception {
        if (!absenceDeleted) {
            throw new Skip("the trashed page was not deleted by absence");
        }
        Page restoredPage;
        try {
            Page current = stub().getPage(GetPageRequest.newBuilder().setId(trashedPage.getId())
                    .build()).getPage();
            restoredPage = update(current, UpdatePageRequest.newBuilder()
                    .setTitle(trashedPage.getTitle()).setStatus(ContentStatus.CONTENT_STATUS_CURRENT)
                    .setBody(storage("<p>The trashed page of " + run + ", restored.</p>")));
        } catch (StatusRuntimeException e) {
            throw new Skip("the site refused the restore: " + e.getStatus().getCode() + " "
                    + e.getStatus().getDescription());
        }
        check(restoredPage.getVersion().hasCreatedAt(), "the restored page answered no version time");
        String cursor = instant(restoredPage.getVersion().getCreatedAt()).plusSeconds(1).toString();
        for (int number = 1; number <= MAX_PASSES; number++) {
            if (number > 1) {
                events.pause(PASS_PAUSE);
            }
            PassResult result = pass(cursor);
            ConfluenceChange change = result.change(trashedPage.getId());
            if (change == null) {
                continue;
            }
            check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT
                    && change.getEntity().hasPage(), "the page was streamed as "
                    + change.getOperation());
            check(result.completed().getHeldRepairCount() == 0,
                    result.completed().getHeldRepairCount() + " repair(s) are still held");
            return "pass " + number + " from a cursor after the restore listed the page, read it"
                    + " and sent it at version "
                    + change.getEntity().getPage().getVersion().getNumber();
        }
        throw new AssertionError("after " + MAX_PASSES + " passes the restored page was not sent");
    }

    // --- CQL search ------------------------------------------------------------------------

    /** Searches the own space for its pages and the site's users for the caller; the index lags. */
    String search() throws Exception {
        requirePassSetup();
        SearchResult found = null;
        SearchPage answered = null;
        int searches = 0;
        while (found == null && searches < MAX_PASSES) {
            if (searches > 0) {
                events.pause(PASS_PAUSE);
            }
            searches++;
            Iterator<SearchContentResponse> results = stub().searchContent(
                    SearchContentRequest.newBuilder()
                            .setCql("space = \"" + ownSpaceKey + "\" and type = page")
                            .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_SPACE)
                            .addExpand(SearchContentExpansion.SEARCH_CONTENT_EXPANSION_VERSION)
                            .build());
            while (results.hasNext()) {
                SearchContentResponse next = results.next();
                if (next.hasPage()) {
                    answered = next.getPage();
                } else if (next.getResult().getContent().getId().equals(keptPage.getId())) {
                    found = next.getResult();
                }
            }
        }
        check(found != null, "after " + searches + " search(es) SearchContent did not answer the"
                + " kept page");
        check(found.getContent().getTitle().equals(keptPage.getTitle()),
                "the title answered is " + found.getContent().getTitle());
        check(found.getContent().getSpaceKey().equals(ownSpaceKey),
                "the space key answered is " + found.getContent().getSpaceKey());
        check(found.getContent().getVersion().getNumber() == keptPage.getVersion().getNumber(),
                "the version answered is " + found.getContent().getVersion().getNumber());
        check(answered != null && answered.getTotalSize() >= 1, "no page of results was answered");
        String account = fixture.page.getAuthorId();
        int users = 0;
        boolean caller = false;
        Iterator<SearchUsersResponse> people = stub().searchUsers(SearchUsersRequest.newBuilder()
                .setCql("type = user").build());
        while (people.hasNext()) {
            SearchUsersResponse next = people.next();
            if (next.hasResult()) {
                users++;
                caller |= next.getResult().getUser().getAccountId().equals(account);
            }
        }
        check(caller, "SearchUsers answered " + users + " user(s) without the caller");
        return "SearchContent answered the kept page after " + searches + " search(es), "
                + answered.getTotalSize() + " result(s) in all; SearchUsers answered the caller among "
                + users + " user(s)";
    }
}
