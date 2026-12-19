package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

/**
 * The state one change run shares across its steps, and the drains, event matching, writes and
 * checks every step uses.
 */
abstract class ChangeSteps {

    /** How long a live step waits for Forge to queue an event. */
    static final Duration EVENT_WAIT = Duration.ofMinutes(6);
    /** How long a live step waits for an event whose delivery is not known; none ends the step as LOST. */
    static final Duration UNSURE_WAIT = Duration.ofMinutes(3);
    /** How long a step waits for a drain or a streamed change. */
    static final Duration STREAM_WAIT = Duration.ofMinutes(2);
    /** Page updates queued at once by the backlog step; more than one take answers. */
    static final int BACKLOG = 105;
    /** How long the Forge app keeps an uncollected event. */
    static final Duration EVENT_TTL = Duration.ofDays(7);
    /** How long after its expiry Forge may still answer an event. */
    static final Duration EXPIRY_LAG = Duration.ofHours(48);
    /** Set to {@code 1} for the live step that adds the caller to the throwaway group and removes it. */
    static final String ENV_GROUP_MEMBER = "CONFLUENCE_LIVE_CHANGES_GROUP_MEMBER";
    static final long CALL_DEADLINE_SECONDS = 120;
    /** How the name of every live run, and so of its throwaway group, starts. */
    static final String RUN_PREFIX = "pipestream-live-change-";

    /** What earlier steps of the run made or found, for the steps after them. */
    static final class Fixture {
        Space space;
        Page page;
        Page parent;
        Comment comment;
        BlogPost blog;
        Space ownSpace;
        Drained createdDrain;
        boolean restored;
        boolean blogRestored;
        WatchedChanges watched;
        WatchedChanges secondWatched;
    }

    /**
     * One connector platform whose watch reads the run's Forge queue.
     *
     * @param service the connector, over the run's tape
     * @param clock the connector's clock, which {@link WatchedChanges#drainNow} moves
     * @param platform the platform the connection is saved in
     * @param connectionId the connection, with the queue
     */
    record Collector(ConfluenceConnectorGrpcService service, ShiftedClock clock, PlatformStack platform,
            String connectionId) implements AutoCloseable {

        /**
         * Starts a platform whose connector reads the site and the queue through {@code tape},
         * and saves the run's connection in it.
         *
         * @param tape the tape every REST and queue request goes through
         * @param limits the connector's request budget
         * @param settings the connection's settings, with the queue
         * @param secrets the connection's secrets
         * @return the platform
         * @throws Exception when it does not start
         */
        static Collector start(ExchangeTape tape, ConfluenceLimits limits, ConnectorSettings settings,
                ConnectorSecrets secrets) throws Exception {
            ShiftedClock clock = new ShiftedClock();
            ConfluenceConnectorGrpcService service = new ConfluenceConnectorGrpcService(limits, clock,
                    RereadRetry.DEFAULTS, tape);
            PlatformStack platform = PlatformStack.start(service);
            return new Collector(service, clock, platform, platform.connect(settings, secrets).getConnectionId());
        }

        /** Stops the platform; the tape stays open. */
        @Override
        public void close() {
            platform.close();
        }
    }

    final ManagedChannel channel;
    final ConfluenceServiceGrpc.ConfluenceServiceBlockingStub confluence;
    final ConfluenceConnectorConfig config;
    final ConfluenceClient client;
    final Collector collector;
    final String spaceKey;
    final String ownSpaceKey;
    final String run;
    final Events events;
    final ForgeEventQueue queue;
    final Collector second;
    final ExchangeTape tape;
    final List<Row> rows;
    final List<Runnable> cleanups;
    final Map<String, ForgeEventQueue.Queued> allTaken;
    final boolean memberSteps;
    final String groupName;
    final String labelName;
    final Fixture fixture;

    /**
     * The state of a new run.
     *
     * @param channel the channel to the Confluence service the steps write through
     * @param config the connection's config, for the crawl passes
     * @param client the connection's client over {@code tape}, for the crawl passes
     * @param collector the platform whose watch the steps read
     * @param spaceKey the space the run writes in
     * @param run the name of the run, unique to it
     * @param memberSteps whether the run adds the caller to its throwaway group
     * @param events where queued events come from
     * @param queue the run's event queue, over {@code tape}
     * @param second a second platform that collects from the same queue
     * @param tape the tape the exchanges go through
     */
    ChangeSteps(ManagedChannel channel, ConfluenceConnectorConfig config, ConfluenceClient client,
            Collector collector, String spaceKey, String run, boolean memberSteps, Events events,
            ForgeEventQueue queue, Collector second, ExchangeTape tape) {
        this.channel = channel;
        this.config = config;
        this.client = client;
        this.memberSteps = memberSteps;
        this.groupName = run + "-group";
        this.labelName = "lc-" + run.substring(run.length() - 8).toLowerCase(Locale.ROOT);
        this.tape = tape;
        this.confluence = ConfluenceServiceGrpc.newBlockingStub(channel);
        this.collector = collector;
        this.spaceKey = spaceKey;
        this.ownSpaceKey = "LC" + run.substring(run.length() - 8).toUpperCase(Locale.ROOT);
        this.run = run;
        this.events = events;
        this.queue = queue;
        this.second = second;
        this.rows = new ArrayList<>();
        this.cleanups = new ArrayList<>();
        this.allTaken = new LinkedHashMap<>();
        this.fixture = new Fixture();
    }

    /** Steps over the state of {@code shared}'s run. */
    ChangeSteps(ChangeSteps shared) {
        this.channel = shared.channel;
        this.confluence = shared.confluence;
        this.config = shared.config;
        this.client = shared.client;
        this.collector = shared.collector;
        this.spaceKey = shared.spaceKey;
        this.ownSpaceKey = shared.ownSpaceKey;
        this.run = shared.run;
        this.events = shared.events;
        this.queue = shared.queue;
        this.second = shared.second;
        this.tape = shared.tape;
        this.rows = shared.rows;
        this.cleanups = shared.cleanups;
        this.allTaken = shared.allTaken;
        this.memberSteps = shared.memberSteps;
        this.groupName = shared.groupName;
        this.labelName = shared.labelName;
        this.fixture = shared.fixture;
    }

    /** Where queued events come from: live waits for Forge, replay does nothing. */
    interface Events {
        /** Live: waits until an event matching {@code match} is queued, at most {@link #EVENT_WAIT}. */
        default void await(Predicate<ConfluenceEvent> match) throws Exception {
            await(match, EVENT_WAIT);
        }

        /** Live: waits until an event matching {@code match} is queued, at most {@code wait}. */
        void await(Predicate<ConfluenceEvent> match, Duration wait) throws Exception;

        /** Live: waits until at least {@code count} events are queued. */
        void awaitQueued(int count) throws Exception;

        /** Live: sleeps; replay: returns at once. */
        void pause(Duration time) throws InterruptedException;
    }

    /** One step body; answers the detail of a PASS. */
    @FunctionalInterface
    interface Body {
        String run() throws Exception;
    }

    /** One step. */
    record Scenario(String id, String label, Body body) {
    }

    /** Ends a step as LOST: Forge never delivered the event the step waits for. */
    static final class Lost extends Exception {
        static final long serialVersionUID = 1L;

        Lost(String reason) {
            super(reason);
        }
    }

    /** One report row. */
    record Row(String id, String label, String outcome, String detail) {
    }

    /** Ends a step as SKIPPED with a reason. */
    static final class Skip extends Exception {
        static final long serialVersionUID = 1L;

        Skip(String reason) {
            super(reason);
        }
    }

    /** What drains took and streamed. */
    record Drained(List<ForgeEventQueue.Queued> taken, List<WatchedChanges.Streamed> streamed) {
    }

    /** A content tree item whose restrictions the run changes. */
    enum Item {
        FOLDER("folder", ContentType.CONTENT_TYPE_FOLDER,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_FOLDER),
        WHITEBOARD("whiteboard", ContentType.CONTENT_TYPE_WHITEBOARD,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_WHITEBOARD),
        DATABASE("database", ContentType.CONTENT_TYPE_DATABASE,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_DATABASE),
        SMART_LINK("Smart Link", ContentType.CONTENT_TYPE_SMART_LINK,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_EMBED);

        final String kind;
        final ContentType type;
        final ConfluenceEventObject object;

        Item(String kind, ContentType type, ConfluenceEventObject object) {
            this.kind = kind;
            this.type = type;
            this.object = object;
        }
    }

    String purgePage() {
        if (fixture.restored) {
            stub().deletePage(DeletePageRequest.newBuilder().setId(fixture.page.getId()).build());
        }
        stub().deletePage(DeletePageRequest.newBuilder().setId(fixture.page.getId()).setPurge(true).build());
        return fixture.restored ? "trashed and purged" : "purged";
    }

    /** Polls a long-running task until it ends without an error. */
    void awaitTask(String taskId) throws InterruptedException {
        check(!taskId.isEmpty(), "no task id was answered");
        for (int attempt = 0; attempt < 60; attempt++) {
            LongRunningTask task = stub().getLongRunningTask(GetLongRunningTaskRequest.newBuilder()
                    .setTaskId(taskId).build()).getTask();
            if (task.getFinished()) {
                check(task.getSuccessful(), "the task ended with errors " + task.getErrorsList());
                return;
            }
            events.pause(Duration.ofSeconds(2));
        }
        throw new AssertionError("the task did not finish in two minutes");
    }

    String purgeBlog() {
        if (fixture.blogRestored) {
            stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder().setId(fixture.blog.getId()).build());
        }
        stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder().setId(fixture.blog.getId()).setPurge(true)
                .build());
        return fixture.blogRestored ? "trashed and purged" : "purged";
    }

    // --- event checks ----------------------------------------------------------------------

    /** A page or blog post event streamed as a re-read upsert at {@code minVersion} or later. */
    String contentEvent(ConfluenceEventObject object, ConfluenceEventAction action,
            int minVersion) throws Exception {
        boolean isBlog = object == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST;
        String id = isBlog ? fixture.blog.getId() : fixture.page.getId();
        Predicate<ConfluenceEvent> match = event -> isAbout(event, object, action, id);
        Predicate<ConfluenceChange> wanted = c -> (isBlog ? c.getEntity().hasBlogPost()
                : c.getEntity().hasPage()) && c.getEntity().getEntityId().equals(id);
        Drained drained = drainUntil(match, wanted);
        if (!isBlog && action == ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED) {
            fixture.createdDrain = drained;
        }
        ConfluenceChange change = find(drained, match, wanted);
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        int version = isBlog ? change.getEntity().getBlogPost().getVersion().getNumber()
                : change.getEntity().getPage().getVersion().getNumber();
        String title = isBlog ? change.getEntity().getBlogPost().getTitle()
                : change.getEntity().getPage().getTitle();
        check(version >= minVersion, "re-read version " + version);
        check(title.equals(run), "re-read title differs");
        return event(change) + " -> " + (isBlog ? "blog post" : "page") + " upsert, version " + version;
    }

    /** A trashed or deleted page or blog post is streamed as a delete. */
    String goneEvent(ConfluenceEventObject object, ConfluenceEventAction action)
            throws Exception {
        String id = object == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST
                ? fixture.blog.getId() : fixture.page.getId();
        ConfluenceChange change = expect(event -> isAbout(event, object, action, id),
                c -> c.getEntity().getEntityId().equals(id)
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE);
        return event(change) + " -> delete";
    }

    static boolean isAbout(ConfluenceEvent event, ConfluenceEventObject object,
            ConfluenceEventAction action, String id) {
        return event.getObject() == object && event.getAction() == action
                && (id == null || event.getContentId().equals(id));
    }

    static boolean onContainer(ConfluenceEvent event, String container, String id) {
        return event.getContainerId().equals(container) || event.getContentId().equals(id);
    }

    boolean isSpace(ConfluenceEvent event, ConfluenceEventAction action) {
        return event.getObject() == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_SPACE
                && event.getAction() == action && event.getSpaceKey().equals(ownSpaceKey);
    }

    /** Waits for the event, drains, and answers the first matching change streamed. */
    ConfluenceChange expect(Predicate<ConfluenceEvent> event,
            Predicate<ConfluenceChange> wanted) throws Exception {
        return find(drainUntil(event, wanted), event, wanted);
    }

    /**
     * Waits for an event Forge is not known to send for the change just
     * made; none within {@link #UNSURE_WAIT} ends the step as LOST.
     */
    void awaitUnsure(Predicate<ConfluenceEvent> event, String what) throws Exception {
        try {
            events.await(event, UNSURE_WAIT);
        } catch (AssertionError e) {
            throw new Lost("Forge delivered no " + what + " event: " + e.getMessage());
        }
    }

    /** As {@link #expect}, for an event Forge is not known to send. */
    ConfluenceChange expectUnsure(Predicate<ConfluenceEvent> event, String what,
            Predicate<ConfluenceChange> wanted) throws Exception {
        awaitUnsure(event, what);
        return find(drain(event, wanted), event, wanted);
    }

    /** One line about an event, for a failure message. */
    static String brief(ConfluenceEvent event) {
        return event.getEventType() + " content=" + event.getContentId() + "/" + event.getContentType()
                + (event.getContentSubType().isEmpty() ? "" : "/" + event.getContentSubType())
                + (event.getContainerId().isEmpty() ? "" : " container=" + event.getContainerId() + "/"
                        + event.getContainerType())
                + (event.getLabelId().isEmpty() && event.getLabelName().isEmpty() ? ""
                        : " label=" + event.getLabelId() + "/" + event.getLabelName());
    }

    /**
     * Waits for the event, then drains until a change matching {@code wanted}
     * and stamped with a matching event is streamed, at most three drains.
     */
    Drained drainUntil(Predicate<ConfluenceEvent> event, Predicate<ConfluenceChange> wanted)
            throws Exception {
        events.await(event);
        return drain(event, wanted);
    }

    /**
     * Drains until a change matching {@code wanted} and stamped with a
     * matching event is streamed, at most three drains.
     */
    Drained drain(Predicate<ConfluenceEvent> event, Predicate<ConfluenceChange> wanted)
            throws Exception {
        List<ForgeEventQueue.Queued> taken = new ArrayList<>();
        List<WatchedChanges.Streamed> streamed = new ArrayList<>();
        for (int round = 0; round < 3; round++) {
            fixture.watched.drainNow();
            taken.addAll(awaitDrain());
            fixture.watched.drainTo(streamed);
            Drained drained = new Drained(taken, streamed);
            if (findOrNull(drained, event, wanted) != null) {
                return drained;
            }
        }
        List<String> seen = new ArrayList<>();
        for (WatchedChanges.Streamed message : streamed) {
            if (message.hasChange()) {
                seen.add(message.getChange().getEntity().getEntityId() + " "
                        + message.getChange().getEvent().getEventType());
            } else if (message.hasUnresolvedEvent()) {
                ConfluenceEvent unresolved = message.getUnresolvedEvent();
                seen.add("unresolved " + unresolved.getEventType() + " content="
                        + unresolved.getContentId() + " type=" + unresolved.getContentType()
                        + " container=" + unresolved.getContainerId() + "/"
                        + unresolved.getContainerType());
            }
        }
        List<String> events = new ArrayList<>();
        for (ForgeEventQueue.Queued queued : taken) {
            if (events.size() < 30) {
                events.add(brief(queued.event()));
            }
        }
        throw new AssertionError("the drains took " + taken.size() + " event(s) " + events
                + " but streamed no matching change; streamed: " + seen);
    }

    static ConfluenceChange find(Drained drained, Predicate<ConfluenceEvent> event,
            Predicate<ConfluenceChange> wanted) {
        ConfluenceChange change = findOrNull(drained, event, wanted);
        check(change != null, "no matching change was streamed");
        check(change.getSource() == ChangeSource.CHANGE_SOURCE_WEBHOOK, "source " + change.getSource());
        return change;
    }

    static ConfluenceChange findOrNull(Drained drained, Predicate<ConfluenceEvent> event,
            Predicate<ConfluenceChange> wanted) {
        for (WatchedChanges.Streamed message : drained.streamed()) {
            if (message.hasChange() && wanted.test(message.getChange())
                    && event.test(message.getChange().getEvent())) {
                return message.getChange();
            }
        }
        return null;
    }

    List<ForgeEventQueue.Queued> awaitDrain() throws Exception {
        List<ForgeEventQueue.Queued> drained = fixture.watched.awaitDrain(STREAM_WAIT);
        drained.forEach(queued -> allTaken.putIfAbsent(queued.key(), queued));
        return drained;
    }

    // --- delivery --------------------------------------------------------------------------

    /**
     * How long Forge took to queue the events the run drained, one line per
     * event type: the count and the shortest, median and longest delay.
     */
    List<String> deliveries() {
        Map<String, List<Duration>> byType = new TreeMap<>();
        for (ForgeEventQueue.Queued queued : allTaken.values()) {
            Duration delay = delay(queued);
            if (delay != null) {
                byType.computeIfAbsent(queued.event().getEventType(), type -> new ArrayList<>())
                        .add(delay);
            }
        }
        List<String> lines = new ArrayList<>();
        byType.forEach((type, delays) -> {
            delays.sort(null);
            lines.add(type + ": " + delays.size() + " event(s), queued " + seconds(delays.getFirst())
                    + " / " + seconds(delays.get(delays.size() / 2)) + " / " + seconds(delays.getLast())
                    + " after they happened (shortest / median / longest)");
        });
        return lines;
    }

    /** When the Forge app stored an event, read from its queue key; null when the key holds no time. */
    static Instant stored(ForgeEventQueue.Queued queued) {
        String key = queued.key();
        int start = key.indexOf(':');
        int end = key.indexOf(':', start + 1);
        if (start < 0 || end < 0) {
            return null;
        }
        try {
            return Instant.ofEpochMilli(Long.parseLong(key.substring(start + 1, end)));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** The time between an event and the moment the Forge app queued it; null when either is unknown. */
    static Duration delay(ForgeEventQueue.Queued queued) {
        Instant stored = stored(queued);
        if (stored == null || !queued.event().hasOccurredAt()) {
            return null;
        }
        Instant occurred = Instant.ofEpochSecond(queued.event().getOccurredAt().getSeconds(),
                queued.event().getOccurredAt().getNanos());
        return Duration.between(occurred, stored);
    }

    static String lag(ForgeEventQueue.Queued queued) {
        Duration delay = delay(queued);
        return delay == null ? "an unknown time" : seconds(delay);
    }

    static String seconds(Duration delay) {
        return String.format(Locale.ROOT, "%.1f s", delay.toMillis() / 1000.0);
    }

    // --- helpers ---------------------------------------------------------------------------

    /** Updates a page; a conflict re-reads the version and retries, at most five times. */
    Page update(Page current, UpdatePageRequest.Builder request) throws InterruptedException {
        int version = current.getVersion().getNumber();
        for (int attempt = 1; ; attempt++) {
            try {
                return stub().updatePage(request.setId(current.getId()).setExpectedVersion(version)
                        .build()).getPage();
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.ABORTED || attempt == 5) {
                    throw e;
                }
                events.pause(Duration.ofSeconds(attempt));
                version = stub().getPage(GetPageRequest.newBuilder().setId(current.getId()).build())
                        .getPage().getVersion().getNumber();
            }
        }
    }

    ContentPermissionPrincipal self() {
        return ContentPermissionPrincipal.newBuilder()
                .setPrincipalType(ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_USER)
                .setPrincipalId(fixture.page.getAuthorId()).build();
    }

    String pageBody(String suffix) {
        return "<p>Change feed run " + run + suffix + ".</p><ac:task-list><ac:task><ac:task-id>1"
                + "</ac:task-id><ac:task-status>incomplete</ac:task-status><ac:task-body>check the"
                + " change feed</ac:task-body></ac:task></ac:task-list>";
    }

    void purgePage(String id) {
        try {
            stub().deletePage(DeletePageRequest.newBuilder().setId(id).build());
        } catch (StatusRuntimeException e) {
            // Already trashed or gone.
        }
        try {
            stub().deletePage(DeletePageRequest.newBuilder().setId(id).setPurge(true).build());
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                throw e;
            }
        }
    }

    void purgeBlog(String id) {
        try {
            stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder().setId(id).build());
        } catch (StatusRuntimeException e) {
            // Already trashed or gone.
        }
        try {
            stub().deleteBlogPost(DeleteBlogPostRequest.newBuilder().setId(id).setPurge(true).build());
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                throw e;
            }
        }
    }

    Attachment upload(String contentId, String fileName, byte[] bytes) throws Exception {
        return upload(contentId, fileName, bytes, false);
    }

    /** Uploads a file; with {@code replace} a file of that name gets a new version. */
    Attachment upload(String contentId, String fileName, byte[] bytes, boolean replace)
            throws Exception {
        List<UploadAttachmentResponse> answers = new ArrayList<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        StreamObserver<UploadAttachmentRequest> frames = ConfluenceServiceGrpc.newStub(channel)
                .uploadAttachment(new StreamObserver<>() {
                    @Override
                    public void onNext(UploadAttachmentResponse value) {
                        synchronized (answers) {
                            answers.add(value);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        failure.set(t);
                        done.countDown();
                    }

                    @Override
                    public void onCompleted() {
                        done.countDown();
                    }
                });
        frames.onNext(UploadAttachmentRequest.newBuilder().setHeader(UploadAttachmentHeader.newBuilder()
                .setContentId(contentId).setFileName(fileName).setMediaType("text/plain")
                .setComment("live change run").setMinorEdit(true).setReplaceExisting(replace))
                .build());
        frames.onNext(UploadAttachmentRequest.newBuilder().setChunk(ByteString.copyFrom(bytes)).build());
        frames.onNext(UploadAttachmentRequest.newBuilder()
                .setEnd(UploadAttachmentEnd.getDefaultInstance()).build());
        frames.onCompleted();
        check(done.await(2, TimeUnit.MINUTES), "the upload did not finish in time");
        if (failure.get() != null) {
            throw Status.fromThrowable(failure.get()).asRuntimeException();
        }
        synchronized (answers) {
            check(!answers.isEmpty() && answers.getLast().hasAttachment(),
                    "the upload did not end with the attachment");
            return answers.getLast().getAttachment();
        }
    }

    static String event(ConfluenceChange change) {
        return change.getEvent().getEventType();
    }

    ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub() {
        return confluence.withDeadlineAfter(CALL_DEADLINE_SECONDS, TimeUnit.SECONDS);
    }

    static ContentBody storage(String xhtml) {
        return ContentBody.newBuilder().setStorage(StorageBody.newBuilder().setValue(xhtml)).build();
    }

    static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
