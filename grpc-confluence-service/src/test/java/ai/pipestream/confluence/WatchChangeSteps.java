package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * The steps of the change stream itself: opening and closing a watch, the event expiry, the
 * backlog and two collectors on one queue.
 */
final class WatchChangeSteps extends ChangeSteps {

    WatchChangeSteps(ChangeSteps shared) {
        super(shared);
    }

    private static final int MAX_BACKLOG_DRAINS = 40;
    private Page backlogPage;

    // --- steps -----------------------------------------------------------------------------

    String watchStart() throws Exception {
        fixture.space = stub().getSpace(GetSpaceRequest.newBuilder().setKey(spaceKey).build()).getSpace();
        fixture.watched = open(collector);
        return "first drain took " + awaitDrain().size() + " event(s)";
    }

    /** A watch of the run's spaces that drains when it opens and after that only when told to. */
    private WatchedChanges open(Collector on) {
        return WatchedChanges.open(on.service(), on.clock(), on.platform(), on.connectionId(),
                List.of(spaceKey, ownSpaceKey));
    }

    String eventExpiry() {
        check(fixture.createdDrain != null, "the created event was not drained");
        for (ForgeEventQueue.Queued queued : fixture.createdDrain.taken()) {
            ConfluenceEvent event = queued.event();
            if (!event.getContentId().equals(fixture.page.getId())
                    || event.getAction() != ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED) {
                continue;
            }
            check(queued.expiresAt() != null, "the queue answered no expiry time");
            check(event.hasOccurredAt(), "the event has no time");
            Instant occurred = Instant.ofEpochSecond(event.getOccurredAt().getSeconds());
            Duration kept = Duration.between(occurred, queued.expiresAt());
            check(kept.minus(EVENT_TTL).abs().compareTo(Duration.ofMinutes(15)) <= 0,
                    "kept for " + kept);
            return "expires " + kept.toHours() + " h after the event";
        }
        throw new AssertionError("the created event was not in its drain");
    }

    /**
     * Queues {@link #BACKLOG} updates of one page, then drains until the
     * last is streamed: the first take answers the 100-event cap, later takes
     * the rest, and each drain re-reads the page once. Forge may send fewer
     * events than edits.
     */
    String backlog() throws Exception {
        backlogPage = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(fixture.space.getId())
                .setTitle(run + " backlog").setBody(storage("<p>backlog 0</p>")).build()).getPage();
        String id = backlogPage.getId();
        cleanups.add(() -> purgePage(id));
        for (int i = 1; i <= BACKLOG; i++) {
            backlogPage = update(backlogPage, UpdatePageRequest.newBuilder().setTitle(run + " backlog")
                    .setBody(storage("<p>backlog " + i + "</p>")));
        }
        int last = backlogPage.getVersion().getNumber();
        events.awaitQueued(ForgeEventQueue.DEFAULT_TAKE);
        List<Integer> sizes = new ArrayList<>();
        int updates = 0;
        int upserts = 0;
        boolean done = false;
        boolean drained = false;
        for (int round = 0; round < MAX_BACKLOG_DRAINS && !drained; round++) {
            fixture.watched.drainNow();
            List<ForgeEventQueue.Queued> taken = awaitDrain();
            sizes.add(taken.size());
            int here = 0;
            for (ForgeEventQueue.Queued queued : taken) {
                ConfluenceEvent event = queued.event();
                if (event.getContentId().equals(id)
                        && event.getAction() == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED) {
                    here++;
                    done |= event.getVersionNumber() == last;
                }
            }
            updates += here;
            List<WatchedChanges.Streamed> streamed = new ArrayList<>();
            fixture.watched.drainTo(streamed);
            long pageUpserts = streamed.stream().filter(m -> m.hasChange()
                    && m.getChange().getEntity().hasPage()
                    && m.getChange().getEntity().getEntityId().equals(id)
                    && m.getChange().getEvent().getAction()
                            == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED).count();
            check(pageUpserts == (here > 0 ? 1 : 0), "drain " + (round + 1) + " took " + here
                    + " update event(s) of the page but streamed " + pageUpserts + " page upsert(s)");
            upserts += (int) pageUpserts;
            drained = done && here == 0;
            if (!drained && taken.isEmpty()) {
                events.pause(Duration.ofSeconds(5));
            }
        }
        check(done, "the last update (version " + last + ") was not drained; takes " + sizes);
        check(sizes.getFirst() == ForgeEventQueue.DEFAULT_TAKE, "the first take answered "
                + sizes.getFirst() + " events");
        check(updates > ForgeEventQueue.DEFAULT_TAKE, "only " + updates
                + " update events were queued for " + BACKLOG + " edits; takes " + sizes);
        check(upserts >= 2, "the backlog was read in " + upserts + " drain(s); takes " + sizes);
        return updates + " update events for " + BACKLOG + " edits over takes " + sizes + ", "
                + upserts + " page re-read(s)";
    }

    String watchStop() throws Exception {
        fixture.watched.close();
        Instant until = Instant.now().plus(Duration.ofSeconds(10));
        while (fixture.watched.error() == null && Instant.now().isBefore(until)) {
            TimeUnit.MILLISECONDS.sleep(50);
        }
        check(fixture.watched.error() != null, "the stream did not end on cancel");
        return "stream ended: " + fixture.watched.error().getCode();
    }

    // --- two collectors --------------------------------------------------------------------

    /**
     * Two collectors that take before either acknowledges both get an event;
     * once one has acknowledged it, the other no longer gets it, and a late
     * acknowledgement of it is accepted.
     */
    String twoCollectors() throws Exception {
        fixture.secondWatched = open(second);
        int opening = fixture.secondWatched.awaitDrain(STREAM_WAIT).size();

        Page made = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(fixture.space.getId())
                .setParentId(fixture.parent.getId()).setTitle(run + " collectors")
                .setBody(storage("<p>Two collectors, " + run + ".</p>")).build()).getPage();
        String id = made.getId();
        cleanups.add(() -> purgePage(id));
        Predicate<ConfluenceEvent> created = event -> isAbout(event,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE,
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED, id);
        events.await(created);

        String key = null;
        for (int collector = 1; collector <= 2; collector++) {
            String taken = null;
            for (ForgeEventQueue.Queued queued : queue.take(ForgeEventQueue.DEFAULT_TAKE)) {
                if (created.test(queued.event())) {
                    taken = queued.key();
                }
            }
            check(taken != null, "take " + collector + " did not answer the event");
            check(key == null || key.equals(taken), "the two takes answered different keys");
            key = taken;
        }

        ConfluenceChange change = find(drain(created, c -> c.getEntity().getEntityId().equals(id)),
                created, c -> c.getEntity().getEntityId().equals(id));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());

        queue.ack(List.of(key));

        fixture.secondWatched.drainNow();
        List<ForgeEventQueue.Queued> later = fixture.secondWatched.awaitDrain(STREAM_WAIT);
        check(later.stream().noneMatch(queued -> created.test(queued.event())),
                "the second collector took the acknowledged event");
        List<WatchedChanges.Streamed> streamed = new ArrayList<>();
        fixture.secondWatched.drainTo(streamed);
        check(streamed.stream().noneMatch(message -> message.hasChange()
                && message.getChange().getEntity().getEntityId().equals(id)),
                "the second collector streamed the acknowledged event");
        return "two takes answered the event; the first collector streamed and acknowledged it;"
                + " a second acknowledgement was accepted; the second collector then took "
                + later.size() + " event(s) and streamed nothing about it (its opening drain took "
                + opening + ")";
    }
}
