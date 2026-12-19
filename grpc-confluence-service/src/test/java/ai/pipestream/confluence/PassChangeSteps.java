package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import com.google.protobuf.Timestamp;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Iterator;
import java.util.List;

/**
 * The steps that run crawl passes on the run's own space, as Extract and the watch run them: the
 * CQL step, and search.
 */
final class PassChangeSteps extends ChangeSteps {

    PassChangeSteps(ChangeSteps shared) {
        super(shared);
    }

    /** Most passes a step runs while the site's search index or listings catch up. */
    private static final int MAX_PASSES = 12;
    private static final Duration PASS_PAUSE = Duration.ofSeconds(10);
    private Page keptPage;
    private Comment earlierComment;
    private Comment keptComment;
    private Attachment keptAttachment;
    private String passCursor;

    /** The first change about {@code entityId} in {@code changes}, or {@code null}. */
    private static ConfluenceChange change(List<ConfluenceChange> changes, String entityId) {
        for (ConfluenceChange change : changes) {
            if (change.getEntity().getEntityId().equals(entityId)) {
                return change;
            }
        }
        return null;
    }

    /**
     * Runs one pass over the own space from {@code cursor}, with the CQL step. The pass reads
     * concurrently, so its exchanges are one unordered group.
     */
    private List<ConfluenceChange> pass(String cursor) {
        tape.unordered(true);
        try {
            return CrawlPass.since(config, client, List.of(ownSpaceKey), cursor, true).changes();
        } finally {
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
     * Fills the own space: a page with a comment, then a last page. The passes start from a
     * cursor one second after the last page was created, so neither page is crawled in full.
     */
    String passSetup() throws Exception {
        if (fixture.ownSpace == null) {
            throw new Skip("the own space was not created");
        }
        keptPage = ownPage("kept");
        earlierComment = ownComment("earlier comment");
        Page last = ownPage("last");
        check(last.getVersion().hasCreatedAt(), "the last page answered no version time");
        passCursor = instant(last.getVersion().getCreatedAt()).plusSeconds(1).toString();
        return "pages " + keptPage.getId() + " (kept), " + last.getId() + " (last); comment "
                + earlierComment.getId() + "; cursor " + passCursor;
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
            List<ConfluenceChange> changes = pass(passCursor);
            ConfluenceChange comment = change(changes, keptComment.getId());
            ConfluenceChange file = change(changes, keptAttachment.getId());
            if (comment == null || file == null) {
                missing = (comment == null ? "the comment" : "") + (comment == null && file == null
                        ? " and " : "") + (file == null ? "the attachment" : "");
                continue;
            }
            for (ConfluenceChange sent : List.of(comment, file)) {
                check(sent.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                        "operation " + sent.getOperation());
                check(sent.getSource() == ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL,
                        "source " + sent.getSource());
                check(sent.hasModifiedAt(), sent.getEntity().getEntityId()
                        + " carries no modified_at, so it did not come from the CQL search");
            }
            check(comment.getEntity().hasComment(), "the comment change holds no comment");
            check(file.getEntity().hasAttachment(), "the attachment change holds no attachment");
            check(change(changes, keptPage.getId()) == null,
                    "the page was sent again, so the pass crawled it in full");
            check(change(changes, earlierComment.getId()) == null,
                    "the comment from before the cursor was sent");
            return "pass " + number + " sent the comment and the attachment from the CQL search,"
                    + " not the page; " + changes.size() + " change(s) in the pass";
        }
        throw new AssertionError("after " + MAX_PASSES + " passes the CQL step had not sent "
                + missing);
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
