package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ConfluenceEventAction;
import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.ExtractOptions;
import ai.pipestream.confluence.v1.PassTrigger;
import ai.pipestream.confluence.v1.WatchOptions;
import ai.pipestream.confluence.v1.WatchPassDetail;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.SourceEvent;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WatchOpen;
import com.google.protobuf.ByteString;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import ai.pipestream.integration.v1.ExtractRequest;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The connector platform's WatchChanges against a fake Confluence site and a
 * fake Forge event queue, through the platform's catalog, with the passes
 * and the events recorded into its ledger.
 */
class ConfluenceWatchTest {

    private static final String V2 = "/wiki/api/v2/";
    private static final com.google.protobuf.Duration HOUR =
            com.google.protobuf.Duration.newBuilder().setSeconds(3600).build();
    private static final com.google.protobuf.Duration SOON =
            com.google.protobuf.Duration.newBuilder().setNanos(20_000_000).build();

    /** The spaces the fake lists, as id, key and name. */
    private final List<String[]> spaces = new CopyOnWriteArrayList<>();
    private final List<WatchCall> calls = new ArrayList<>();
    private FakeConfluenceServer fake;
    private FakeForgeQueue queue;
    private ConfluenceConnectorGrpcService service;
    private PlatformStack platform;
    private PassRecorder recorder;
    private String connectionId;

    @BeforeEach
    void startStack() throws Exception {
        fake = FakeConfluenceServer.start();
        queue = FakeForgeQueue.start();
        service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO),
                InstantSource.system(), new RereadRetry(Duration.ofSeconds(1), Duration.ofSeconds(1), 2));
        platform = PlatformStack.start(service);
        recorder = new PassRecorder(platform.ledgerWrite());
        EngSite.stub(fake, spaces);
        // What the lists of the site hold, by id.
        fake.stub(V2 + "spaces/100", ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"));
        fake.stub(V2 + "pages/200", ConfluenceFixtures.pageJson("200", "100", "Design Doc", EngSite.T2.toString()));
        fake.stub(V2 + "pages/201", EngSite.childPage());
        // What a pass from a cursor asks beside the lists.
        fake.stub("/wiki/rest/api/user/current", "{\"type\":\"known\",\"timeZone\":\"UTC\"}");
        fake.stub("/wiki/rest/api/search", CqlSearchFixtures.page(null));
        connectionId = platform.connect(settings().setForgeQueueUrl(queue.url()).build(), secrets()).getConnectionId();
    }

    @AfterEach
    void stopStack() {
        calls.forEach(WatchCall::close);
        platform.close();
        service.close();
        queue.close();
        fake.close();
    }

    // ======================================================================
    // DESCRIBE
    // ======================================================================

    @Test
    void describeDeclaresTheWatchItsOptionsAndTheEventTypes() {
        ConnectorDescriptor descriptor = platform.connector().describe(DescribeRequest.getDefaultInstance())
                .getConnector();

        assertThat(descriptor.getEventTypesList()).containsExactly("ai.pipestream.confluence.v1.ConfluenceEvent",
                "ai.pipestream.confluence.v1.WatchPassDetail");
        for (EntityKind kind : descriptor.getKindsList()) {
            boolean extracted = kind.getActionsList().stream()
                    .anyMatch(action -> action.getAction() == Action.ACTION_EXTRACT);
            assertThat(kind.getActionsList().stream().filter(action -> action.getAction() == Action.ACTION_WATCH))
                    .as("%s is watched when a pass sends it", kind.getKind())
                    .hasSize(extracted ? 1 : 0)
                    .allSatisfy(action -> assertThat(action.getOptionsType())
                            .isEqualTo("ai.pipestream.confluence.v1.WatchOptions"));
        }
        List<String> files = descriptor.getTypes().getFileList().stream().map(file -> file.getName()).toList();
        assertThat(files).contains("ai/pipestream/confluence/v1/events.proto",
                "ai/pipestream/confluence/v1/connector.proto");
    }

    // ======================================================================
    // PASSES
    // ======================================================================

    @Test
    void aWatchWithNoCursorStartsWithAFullPassAndNumbersEveryFrame() throws Exception {
        WatchCall call = open(watch().setPollInterval(HOUR));

        List<WatchChangesResponse> pass = call.awaitPass(1);

        for (int i = 0; i < pass.size(); i++) {
            assertThat(pass.get(i).getSequence()).as("frame %d", i).isEqualTo(i + 1);
        }
        PassCompleted completed = pass.getLast().getEvent().getPassCompleted();
        assertThat(completed.getPass()).isEqualTo(1);
        assertThat(completed.getFull()).isTrue();
        assertThat(WatchCall.cursors(pass)).extracting(ScopeCursor::getScope).containsExactly(ref("space", "100"));
        assertThat(completed.getDetail().unpack(WatchPassDetail.class).getTrigger())
                .isEqualTo(PassTrigger.PASS_TRIGGER_START);
        assertThat(pass).filteredOn(frame -> frame.getEvent().hasChange())
                .allSatisfy(frame -> assertThat(frame.getEvent().getChange().getSource())
                        .isEqualTo(ChangeSource.CHANGE_SOURCE_CRAWL));
        assertThat(pass).filteredOn(frame -> frame.getEvent().hasScopeCompleted()).hasSize(2);
        // The pass is what Extract sends: the ledger takes it and a second full pass writes nothing.
        PassRecorder.Pass recorded = recorder.record(connectionId, WatchCall.asExtract(pass));
        assertThat(recorded.written()).isPositive();
        assertThat(recorder.record(connectionId, platform.connector().extract(
                ExtractRequest.newBuilder()
                        .setConnection(platform.context(connectionId)).build())).written())
                .as("an Extract pass after the watch's pass writes no row").isZero();
    }

    @Test
    void theNextPassRunsAfterThePollIntervalFromTheCursorsOfTheLast() throws Exception {
        WatchCall call = open(watch().setPollInterval(com.google.protobuf.Duration.newBuilder()
                .setNanos(200_000_000)));

        List<WatchChangesResponse> first = call.awaitPass(1);
        List<WatchChangesResponse> pass = call.awaitPass(2);

        PassCompleted second = pass.getLast().getEvent().getPassCompleted();
        assertThat(second.getFull()).isFalse();
        assertThat(second.getDetail().unpack(WatchPassDetail.class).getTrigger())
                .isEqualTo(PassTrigger.PASS_TRIGGER_TIMER);
        assertThat(pass).filteredOn(frame -> frame.getEvent().hasChange())
                .as("a pass from the cursors sends the spaces and no content that did not change")
                .extracting(frame -> frame.getEvent().getChange().getEntity().getRef().getKind())
                .contains("space").doesNotContain("page", "blog_post", "comment", "attachment", "label");
        assertThat(fake.requestsTo("/wiki/rest/api/search")).as("a pass from a cursor runs the CQL step").isNotEmpty();
        assertThat(ProtoTime.instant(SpaceCursors.decode(WatchCall.cursors(pass).getFirst().getCursor()).getSince()))
                .isAfter(ProtoTime.instant(
                        SpaceCursors.decode(WatchCall.cursors(first).getFirst().getCursor()).getSince()));
        assertThat(pass.getFirst().getSequence()).as("sequences go on across passes")
                .isGreaterThan(call.awaitPass(1).getLast().getSequence());
    }

    @Test
    void aWatchOpenedWithCursorsStartsFromThem() throws Exception {
        String cursor = SpaceCursors.encode(timestamp(Instant.now().minus(Duration.ofMinutes(5))), Map.of(),
                ByteString.EMPTY);
        WatchCall call = open(watch().setPollInterval(HOUR)
                .addSince(ScopeCursor.newBuilder().setScope(ref("space", "100")).setCursor(cursor)));

        PassCompleted completed = call.awaitPass(1).getLast().getEvent().getPassCompleted();

        assertThat(completed.getFull()).isFalse();
        assertThat(completed.getDetail().unpack(WatchPassDetail.class).getTrigger())
                .isEqualTo(PassTrigger.PASS_TRIGGER_START);
        assertThat(fake.requestsTo(EngSite.PAGES)).anySatisfy(request ->
                assertThat(request.query()).contains("sort=-modified-date"));
    }

    @Test
    void aSpaceIsSweptInFullWhenItsLastFullSweepIsOlderThanTheFullPassInterval() throws Exception {
        String cursor = SpaceCursors.encode(timestamp(Instant.now().minus(Duration.ofMinutes(5))), Map.of(),
                ByteString.EMPTY);
        WatchOpen.Builder open = watch().setPollInterval(HOUR).setFullPassInterval(HOUR);
        ScopeCursor since = ScopeCursor.newBuilder().setScope(ref("space", "100")).setCursor(cursor).build();

        PassCompleted recent = open(open.clone().addSince(since.toBuilder().setFullSweepAt(
                timestamp(Instant.now().minusSeconds(60))))).awaitPass(1).getLast().getEvent().getPassCompleted();
        PassCompleted old = open(open.clone().addSince(since.toBuilder().setFullSweepAt(
                timestamp(Instant.now().minusSeconds(7200))))).awaitPass(1).getLast().getEvent().getPassCompleted();
        PassCompleted never = open(open.clone().addSince(since)).awaitPass(1).getLast().getEvent()
                .getPassCompleted();

        assertThat(recent.getFull()).as("the space's full sweep counts from a minute ago").isFalse();
        assertThat(old.getFull()).as("the space's full sweep counts from two hours ago").isTrue();
        assertThat(never.getFull()).as("the space's cursor holds no time of a full sweep").isTrue();
    }

    @Test
    void theFullPassIntervalStartsAFullPassWithinTheStream() throws Exception {
        WatchCall call = open(watch().setPollInterval(com.google.protobuf.Duration.newBuilder()
                .setNanos(200_000_000)).setFullPassInterval(com.google.protobuf.Duration.newBuilder().setNanos(1)));

        PassCompleted second = call.awaitPass(2).getLast().getEvent().getPassCompleted();

        assertThat(second.getFull()).isTrue();
        assertThat(second.getDetail().unpack(WatchPassDetail.class).getTrigger())
                .isEqualTo(PassTrigger.PASS_TRIGGER_FULL_INTERVAL);
    }

    @Test
    void aWatchThatSkipsTheInitialPassBeginsWithEvents() throws Exception {
        queue.add("evt:1", pageEvent("updated", "200"));
        WatchCall call = open(watch().setPollInterval(HOUR).setSkipInitialPass(true));

        List<WatchChangesResponse> frames = call.await("the page of the event",
                all -> all.stream().anyMatch(frame -> isUpsert(frame, "page", "200")));

        assertThat(frames).noneMatch(frame -> frame.getEvent().hasPassCompleted()
                || frame.getEvent().hasScopeCompleted());
        assertThat(frames.getFirst().getSequence()).isEqualTo(1);
    }

    // ======================================================================
    // EVENTS
    // ======================================================================

    @Test
    void anEventIsSentAsTheEnvelopesAPassSendsWithTheEventAsTheirCause() throws Exception {
        WatchCall call = open(watch().setPollInterval(HOUR).setIncludeSecurity(true));
        List<WatchChangesResponse> pass = call.awaitPass(1);
        recorder.record(connectionId, WatchCall.asExtract(pass));

        queue.add("evt:1", pageEvent("updated", "200"));
        call.await("the attachment of the page", all -> after(pass, all).stream()
                .anyMatch(frame -> isUpsert(frame, "attachment", "a1")));
        List<WatchChangesResponse> frames = after(pass, settled(call));

        assertThat(frames).allSatisfy(frame -> {
            Change change = frame.getEvent().getChange();
            assertThat(change.getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_UPSERT);
            assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_EVENT);
            assertThat(change.getCursor()).isEqualTo("evt:1");
            ConfluenceEvent cause = change.getCause().unpack(ConfluenceEvent.class);
            assertThat(cause.getEventType()).isEqualTo("avi:confluence:updated:page");
            assertThat(cause.getAction()).isEqualTo(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UPDATED);
            assertThat(cause.getContentId()).isEqualTo("200");
            Entity entity = change.getEntity();
            assertThat(entity.getRevisionId()).isEqualTo(ConfluenceEntities.revision(entity));
            assertThat(recorder.recordOne(entity).getWritten())
                    .as("%s %s is the envelope the pass sent", entity.getRef().getKind(),
                            entity.getRef().getNativeId())
                    .isFalse();
        });
        assertThat(frames).extracting(frame -> frame.getEvent().getChange().getEntity().getRef().getKind())
                .contains("page", "comment", "attachment", "label", "content_property", "access_chain");
        assertThat(frames).filteredOn(frame -> isUpsert(frame, "page", "200")).singleElement()
                .satisfies(frame -> assertThat(frame.getEvent().getChange().getEntity().hasAccess()).isTrue());
    }

    @Test
    void anEventAboutAnyObjectAPassReadsSendsThePassesEnvelopes() throws Exception {
        fake.stub(V2 + "blogposts/300",
                ConfluenceFixtures.blogPostJson("300", "100", "Release notes", EngSite.T1.toString()));
        fake.stub("/wiki/rest/api/group/by-id?id=g1", "{\"type\":\"group\",\"name\":\"staff\",\"id\":\"g1\"}");
        WatchCall call = open(watch().setPollInterval(HOUR).setIncludeSecurity(true));
        List<WatchChangesResponse> pass = call.awaitPass(1);
        recorder.record(connectionId, WatchCall.asExtract(pass));

        queue.add("evt:space", "{\"eventType\":\"avi:confluence:updated:space\",\"space\":{\"id\":\"100\","
                + "\"key\":\"ENG\"}}");
        queue.add("evt:blog", "{\"eventType\":\"avi:confluence:updated:blogpost\",\"content\":{\"id\":\"300\","
                + "\"type\":\"blogpost\",\"space\":{\"id\":\"100\",\"key\":\"ENG\"}}}");
        queue.add("evt:comment", "{\"eventType\":\"avi:confluence:created:comment\",\"comment\":{\"id\":\"c1\","
                + "\"type\":\"comment\",\"container\":{\"id\":\"200\",\"type\":\"page\"},"
                + "\"space\":{\"id\":\"100\",\"key\":\"ENG\"}}}");
        for (String[] item : List.of(new String[] {"folder", "f1"}, new String[] {"whiteboard", "w1"},
                new String[] {"database", "d1"}, new String[] {"embed", "e1"})) {
            queue.add("evt:" + item[0], "{\"eventType\":\"avi:confluence:updated:" + item[0] + "\",\"content\":{"
                    + "\"id\":\"" + item[1] + "\",\"type\":\"" + item[0] + "\",\"space\":{\"id\":\"100\","
                    + "\"key\":\"ENG\"}}}");
        }
        queue.add("evt:group", "{\"eventType\":\"avi:confluence:created:group\",\"group\":{\"id\":\"g1\","
                + "\"name\":\"staff\"}}");
        call.await("the group", all -> after(pass, all).stream().anyMatch(frame -> isUpsert(frame, "group", "g1")));
        List<WatchChangesResponse> frames = after(pass, settled(call));

        assertThat(frames).allSatisfy(frame -> {
            Change change = frame.getEvent().getChange();
            assertThat(frame.getEvent().hasChange()).as("%s", frame.getEvent()).isTrue();
            assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_EVENT);
            Entity entity = change.getEntity();
            assertThat(recorder.recordOne(entity).getWritten())
                    .as("%s %s from %s is the envelope the pass sent", entity.getRef().getKind(),
                            entity.getRef().getNativeId(), change.getCursor())
                    .isFalse();
        });
        assertThat(frames).extracting(frame -> frame.getEvent().getChange().getEntity().getRef().getKind())
                .contains("space", "blog_post", "comment", "folder", "whiteboard", "database", "smart_link",
                        "group", "group_member");
    }

    @Test
    void anEventLeavesTheQueueOnlyOnceItsFramesAreAcknowledged() throws Exception {
        WatchCall call = open(watch().setPollInterval(HOUR).setSkipInitialPass(true));
        queue.add("evt:1", pageEvent("updated", "200"));
        queue.add("evt:2", pageEvent("updated", "201"));

        List<WatchChangesResponse> frames = call.await("the second page",
                all -> all.stream().anyMatch(frame -> isUpsert(frame, "page", "201")));
        int takes = queue.takes();
        while (queue.takes() < takes + 3) {
            Thread.sleep(10);
        }

        assertThat(queue.acknowledged()).as("nothing is acknowledged yet").isEmpty();
        assertThat(call.frames()).as("an event waiting for its ack is not sent again").hasSameSizeAs(frames);
        long firstPage = frames.stream().filter(frame -> isUpsert(frame, "page", "201")).findFirst().orElseThrow()
                .getSequence() - 1;

        call.ack(firstPage);
        awaitAcknowledged("evt:1");
        assertThat(queue.held()).containsExactly("evt:2");

        call.ack(frames.getLast().getSequence());
        awaitAcknowledged("evt:1", "evt:2");
        assertThat(queue.held()).isEmpty();
    }

    @Test
    void eventsNotAcknowledgedWhenTheStreamEndsComeAgainOnTheNext() throws Exception {
        queue.add("evt:1", pageEvent("updated", "201"));
        WatchCall first = open(watch().setPollInterval(HOUR).setSkipInitialPass(true));
        first.await("the page", all -> all.stream().anyMatch(frame -> isUpsert(frame, "page", "201")));
        first.close();

        WatchCall second = open(watch().setPollInterval(HOUR).setSkipInitialPass(true));
        List<WatchChangesResponse> frames = second.await("the page again",
                all -> all.stream().anyMatch(frame -> isUpsert(frame, "page", "201")));

        assertThat(frames.getFirst().getSequence()).as("a new stream numbers its frames from 1").isEqualTo(1);
        assertThat(queue.acknowledged()).isEmpty();
        second.ack(second.frames().getLast().getSequence());
        awaitAcknowledged("evt:1");
    }

    @Test
    void anEarlierEventOfTheSameTypeAboutTheSameObjectIsNotReadOnItsOwn() throws Exception {
        queue.add("evt:1", pageEvent("updated", "201"));
        queue.add("evt:2", pageEvent("updated", "201"));
        WatchCall call = open(watch().setPollInterval(HOUR).setSkipInitialPass(true));

        List<WatchChangesResponse> frames = call.await("the page",
                all -> all.stream().anyMatch(frame -> isUpsert(frame, "page", "201")));
        call.ack(frames.getLast().getSequence());
        awaitAcknowledged("evt:1", "evt:2");

        assertThat(fake.requestsTo(V2 + "pages/201")).hasSize(1);
        assertThat(call.frames()).filteredOn(frame -> isUpsert(frame, "page", "201")).singleElement()
                .satisfies(frame -> assertThat(frame.getEvent().getChange().getCursor()).isEqualTo("evt:2"));
    }

    @Test
    void aDeleteEventIsADeleteOfTheEntity() throws Exception {
        queue.add("evt:1", pageEvent("deleted", "201"));
        WatchCall call = open(watch().setPollInterval(HOUR).setSkipInitialPass(true));

        Change change = call.await("the delete", all -> !all.isEmpty()).getFirst().getEvent().getChange();

        assertThat(change.getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_DELETE);
        assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_EVENT);
        assertThat(change.getEntity()).isEqualTo(Entity.newBuilder().setRef(ref("page", "201")).build());
        assertThat(change.getCause().unpack(ConfluenceEvent.class).getAction())
                .isEqualTo(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED);
        assertThat(fake.requestsTo(V2 + "pages/201")).as("a delete is not read again").isEmpty();
    }

    @Test
    void aPageThatIsGoneWhenItsEventIsReadIsADelete() throws Exception {
        fake.stub(V2 + "pages/201", new FakeConfluenceServer.Stub(404, "{\"message\":\"gone\"}", Map.of()));
        queue.add("evt:1", pageEvent("updated", "201"));
        WatchCall call = open(watch().setPollInterval(HOUR).setSkipInitialPass(true));

        Change change = call.await("the delete", all -> !all.isEmpty()).getFirst().getEvent().getChange();

        assertThat(change.getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_DELETE);
        assertThat(change.getEntity().getRef()).isEqualTo(ref("page", "201"));
    }

    @Test
    void anEventThatNamesNothingReadAgainIsPassedOnAsItArrived() throws Exception {
        queue.add("evt:1", "{\"eventType\":\"avi:confluence:created:user\",\"user\":{\"id\":\"u1\"}}");
        WatchCall call = open(watch().setPollInterval(HOUR).setSkipInitialPass(true));

        WatchChangesResponse frame = call.await("the event", all -> !all.isEmpty()).getFirst();

        SourceEvent event = frame.getEvent().getSourceEvent();
        assertThat(event.hasUnresolved()).as("passed on by design").isFalse();
        assertThat(event.getEvent().unpack(ConfluenceEvent.class).getEventType())
                .isEqualTo("avi:confluence:created:user");
        call.ack(frame.getSequence());
        awaitAcknowledged("evt:1");
    }

    @Test
    void aReadConfluenceRefusesForGoodSendsTheEventUnresolvedAndTheQueueMovesOn() throws Exception {
        fake.stub(V2 + "pages/200", new FakeConfluenceServer.Stub(403, "{\"message\":\"no\"}", Map.of()));
        queue.add("evt:1", pageEvent("updated", "200"));
        queue.add("evt:2", pageEvent("updated", "201"));
        WatchCall call = open(watch().setPollInterval(HOUR).setSkipInitialPass(true));

        List<WatchChangesResponse> frames = call.await("the second page",
                all -> all.stream().anyMatch(frame -> isUpsert(frame, "page", "201")));

        SourceEvent unresolved = frames.getFirst().getEvent().getSourceEvent();
        assertThat(unresolved.getUnresolved().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED.value());
        assertThat(unresolved.getEvent().unpack(ConfluenceEvent.class).getContentId()).isEqualTo("200");
    }

    @Test
    void aReadThatMayPassKeepsTheEventAndTheOnesBehindItThenGivesUpAfterItsLastAttempt() throws Exception {
        fake.stub(V2 + "pages/200", new FakeConfluenceServer.Stub(500, "{}", Map.of()));
        queue.add("evt:1", pageEvent("updated", "200"));
        queue.add("evt:2", pageEvent("updated", "201"));
        WatchCall call = open(watch().setPollInterval(HOUR).setSkipInitialPass(true));
        while (fake.requestsTo(V2 + "pages/200").isEmpty()) {
            Thread.sleep(10);
        }
        Thread.sleep(200);

        assertThat(call.frames()).as("nothing is sent while the read is tried again").isEmpty();
        assertThat(fake.requestsTo(V2 + "pages/201")).as("the event behind it waits").isEmpty();

        List<WatchChangesResponse> frames = call.await("the second page",
                all -> all.stream().anyMatch(frame -> isUpsert(frame, "page", "201")));

        SourceEvent unresolved = frames.getFirst().getEvent().getSourceEvent();
        assertThat(unresolved.getEvent().unpack(ConfluenceEvent.class).getContentId()).isEqualTo("200");
        assertThat(unresolved.getUnresolved().getCode()).isNotEqualTo(Status.Code.OK.value());
        call.ack(frames.getLast().getSequence());
        awaitAcknowledged("evt:1", "evt:2");
    }

    @Test
    void theQueueReusesTheSpaceLookupFromThePass() throws Exception {
        queue.add("evt:1", pageEvent("updated", "201"));
        WatchCall call = open(watch().setPollInterval(HOUR).addScope(ref("space", "100")));

        call.await("the first queued change after the scoped pass",
                all -> all.stream().anyMatch(frame -> frame.getEvent().getChange().getCursor().equals("evt:1")));

        assertThat(fake.requestsTo(V2 + "spaces")).filteredOn(request -> request.query().contains("ids=100"))
                .as("the queue reuses the pass's scope resolution instead of querying it again")
                .hasSize(1);
    }

    @Test
    void aNamedSpaceThatDoesNotExistYetLeavesTheEventsOfTheOthersReadable() throws Exception {
        queue.add("evt:1", pageEvent("updated", "200"));
        WatchCall call = open(watch().setPollInterval(HOUR).setSkipInitialPass(true)
                .setOptions(Any.pack(WatchOptions.newBuilder().setEventInterval(SOON)
                        .addSpaceKeys("ENG").addSpaceKeys("NEW").build())));

        List<WatchChangesResponse> frames = call.await("the page of the existing space",
                all -> all.stream().anyMatch(frame -> isUpsert(frame, "page", "200")));

        assertThat(frames).noneMatch(frame -> frame.getEvent().hasSourceEvent());
        assertThat(fake.requestsTo(V2 + "spaces")).filteredOn(request -> request.query().contains("keys="))
                .as("the named keys filter the events without a lookup").isEmpty();
        call.ack(settled(call).getLast().getSequence());
        awaitAcknowledged("evt:1");
    }

    @Test
    void anEventOfASpaceTheWatchDoesNotCoverSendsNothingAndLeavesTheQueue() throws Exception {
        spaces.add(new String[] {"101", "OPS", "Operations"});
        queue.add("evt:1", "{\"eventType\":\"avi:confluence:updated:page\",\"content\":{\"id\":\"900\","
                + "\"type\":\"page\",\"space\":{\"id\":\"101\",\"key\":\"OPS\"}}}");
        queue.add("evt:2", pageEvent("updated", "201"));
        WatchCall call = open(watch().setPollInterval(HOUR).setSkipInitialPass(true).addScope(ref("space", "100")));

        List<WatchChangesResponse> frames = call.await("the page of the covered space",
                all -> all.stream().anyMatch(frame -> isUpsert(frame, "page", "201")));

        assertThat(frames).allSatisfy(frame -> assertThat(frame.getEvent().getChange().getCursor())
                .isEqualTo("evt:2"));
        assertThat(fake.requestsTo(V2 + "pages/900")).isEmpty();
        awaitAcknowledged("evt:1");
    }

    @Test
    void theKindsTheSecurityAndTheBodiesOfAnEventFollowTheOpenFrame() throws Exception {
        queue.add("evt:1", pageEvent("updated", "200"));
        WatchCall call = open(watch().setPollInterval(HOUR).setSkipInitialPass(true)
                .addKinds("page").addKinds("comment").setMetadataOnly(true));

        List<WatchChangesResponse> frames = call.await("the comments",
                all -> all.stream().filter(frame -> frame.getEvent().getChange().getEntity().getRef().getKind()
                        .equals("comment")).count() == 2);

        assertThat(frames).extracting(frame -> frame.getEvent().getChange().getEntity().getRef().getKind())
                .containsOnly("page", "comment");
        assertThat(frames).allSatisfy(frame -> {
            Entity entity = frame.getEvent().getChange().getEntity();
            assertThat(entity.getPartial()).isTrue();
            assertThat(entity.hasAccess()).isFalse();
        });
        assertThat(fake.requestsTo(V2 + "pages/200/restriction-state")).as("no security route is read").isEmpty();
    }

    @Test
    void anotherBodyFormatThanTheConnectionsIsReadAndMarksThePagePartial() throws Exception {
        queue.add("evt:1", pageEvent("updated", "201"));
        WatchCall call = open(watch().setPollInterval(HOUR).setSkipInitialPass(true).setOptions(Any.pack(
                WatchOptions.newBuilder().setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT)
                        .setEventInterval(SOON).build())));

        WatchChangesResponse page = call.await("the page",
                all -> all.stream().anyMatch(frame -> isUpsert(frame, "page", "201"))).stream()
                .filter(frame -> isUpsert(frame, "page", "201")).findFirst().orElseThrow();

        assertThat(page.getEvent().getChange().getEntity().getPartial()).isTrue();
        assertThat(fake.requestsTo(V2 + "pages/201")).allSatisfy(request ->
                assertThat(request.query()).contains("body-format=atlas_doc_format"));
    }

    @Test
    void aConnectionWithNoQueueRunsPassesOnly() throws Exception {
        String plain = platform.connect(settings().build(), secrets()).getConnectionId();
        queue.add("evt:1", pageEvent("updated", "201"));
        WatchCall call = open(WatchOpen.newBuilder().setConnection(platform.context(plain)).setPollInterval(HOUR));

        call.awaitPass(1);
        Thread.sleep(200);

        assertThat(queue.takes()).isZero();
        assertThat(call.frames()).noneMatch(frame -> frame.getEvent().getChange().getSource()
                == ChangeSource.CHANGE_SOURCE_EVENT);
    }

    // ======================================================================
    // THE STREAM
    // ======================================================================

    @Test
    void aStreamItsCallerClosesEndsWithoutAFailure() throws Exception {
        WatchCall call = open(watch().setPollInterval(HOUR));
        call.awaitPass(1);

        call.complete();

        assertThat(call.awaitEnd().getCode()).isEqualTo(Status.Code.OK);
    }

    @Test
    void framesThatBreakTheRulesOfTheStreamFailTheCall() throws Exception {
        WatchCall ackFirst = WatchCall.start(platform.connectorAsync());
        calls.add(ackFirst);
        ackFirst.ack(1);
        assertThat(ackFirst.awaitEnd().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);

        WatchCall openedTwice = open(watch().setPollInterval(HOUR));
        openedTwice.send(WatchChangesRequest.newBuilder().setOpen(watch().setPollInterval(HOUR)).build());
        assertThat(openedTwice.awaitEnd().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);

        WatchCall ackAhead = open(watch().setPollInterval(HOUR).setSkipInitialPass(true));
        ackAhead.ack(5);
        assertThat(ackAhead.awaitEnd().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);

        WatchCall empty = WatchCall.start(platform.connectorAsync());
        calls.add(empty);
        empty.send(WatchChangesRequest.getDefaultInstance());
        assertThat(empty.awaitEnd().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void anOpenFrameTheConnectorCannotRunIsRefusedBeforeAnyRequest() throws Exception {
        fake.clearRequests();
        String noSecret = platform.connect(settings().setForgeQueueUrl(queue.url()).build(),
                ConnectorSecrets.newBuilder().setApiToken("token-123").build()).getConnectionId();
        String badUrl = platform.connect(settings().setForgeQueueUrl("http://example.com/queue").build(), secrets())
                .getConnectionId();
        List<WatchOpen.Builder> refused = List.of(
                watch().setPollInterval(com.google.protobuf.Duration.getDefaultInstance()),
                watch().setFullPassInterval(com.google.protobuf.Duration.newBuilder().setSeconds(-1)),
                watch().setOptions(Any.pack(WatchOptions.newBuilder()
                        .setEventInterval(com.google.protobuf.Duration.getDefaultInstance()).build())),
                watch().setOptions(Any.pack(ExtractOptions.getDefaultInstance())),
                watch().setOptions(Any.pack(WatchOptions.newBuilder()
                        .setBodyFormat(BodyFormat.BODY_FORMAT_WIKI).build())),
                watch().addKinds("task"),
                watch().addScope(ref("page", "200")),
                watch().addSince(ScopeCursor.newBuilder().setCursor("not-a-cursor")),
                watch().setSkipInitialPass(true).addKinds("task"),
                watch().setSkipInitialPass(true).addSince(ScopeCursor.newBuilder().setCursor("not-a-cursor")),
                WatchOpen.newBuilder().setConnection(platform.context(noSecret)),
                WatchOpen.newBuilder().setConnection(platform.context(badUrl)));

        for (WatchOpen.Builder open : refused) {
            WatchCall call = WatchCall.open(platform.connectorAsync(), open.build());
            calls.add(call);
            assertThat(call.awaitEnd().getCode()).as("%s", open).isEqualTo(Status.Code.INVALID_ARGUMENT);
            assertThat(call.frames()).isEmpty();
        }
        assertThat(fake.requests()).isEmpty();
        assertThat(queue.takes()).isZero();
    }

    @Test
    void theQueueIsReadWithTheSecretOfTheConnection() throws Exception {
        String wrong = platform.connect(settings().setForgeQueueUrl(queue.url()).build(),
                ConnectorSecrets.newBuilder().setApiToken("token-123").setForgeQueueSecret("another").build())
                .getConnectionId();
        WatchCall call = open(WatchOpen.newBuilder().setConnection(platform.context(wrong))
                .setPollInterval(HOUR).setSkipInitialPass(true).setOptions(fast()));

        Status ended = call.awaitEnd();

        assertThat(ended.getCode()).isNotEqualTo(Status.Code.OK);
        assertThat(queue.refused()).isPositive();
        assertThat(String.valueOf(ended.getDescription())).doesNotContain("another").doesNotContain(FakeForgeQueue.SECRET);
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    private ConnectorSettings.Builder settings() {
        return ConnectorSettings.newBuilder().setBaseUrl(fake.baseUrl()).setEmail("bot@pipestream.ai");
    }

    private static ConnectorSecrets secrets() {
        return ConnectorSecrets.newBuilder().setApiToken("token-123").setForgeQueueSecret(FakeForgeQueue.SECRET)
                .build();
    }

    /** An open frame for the connection with the queue, read every 20 ms. */
    private WatchOpen.Builder watch() {
        return WatchOpen.newBuilder().setConnection(platform.context(connectionId)).setOptions(fast());
    }

    private static Any fast() {
        return Any.pack(WatchOptions.newBuilder().setEventInterval(SOON).build());
    }

    private WatchCall open(WatchOpen.Builder open) {
        WatchCall call = WatchCall.open(platform.connectorAsync(), open.build());
        calls.add(call);
        return call;
    }

    /** The frames received after the last frame of {@code before}. */
    private static List<WatchChangesResponse> after(List<WatchChangesResponse> before,
            List<WatchChangesResponse> all) {
        long last = before.getLast().getSequence();
        return all.stream().filter(frame -> frame.getSequence() > last).toList();
    }

    /** The frames of a call once none has arrived for a while. */
    private static List<WatchChangesResponse> settled(WatchCall call) throws InterruptedException {
        List<WatchChangesResponse> frames = call.frames();
        while (true) {
            Thread.sleep(300);
            List<WatchChangesResponse> now = call.frames();
            if (now.size() == frames.size()) {
                return now;
            }
            frames = now;
        }
    }

    private static boolean isUpsert(WatchChangesResponse frame, String kind, String nativeId) {
        ExtractEvent event = frame.getEvent();
        return event.hasChange() && event.getChange().getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT
                && event.getChange().getEntity().getRef().getKind().equals(kind)
                && event.getChange().getEntity().getRef().getNativeId().equals(nativeId);
    }

    private void awaitAcknowledged(String... keys) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!queue.acknowledged().equals(List.of(keys))) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("acknowledged " + queue.acknowledged() + ", not " + List.of(keys));
            }
            Thread.sleep(10);
        }
    }

    /** A Forge page event in space ENG, as the app queues it. */
    private static String pageEvent(String action, String id) {
        return "{\"eventType\":\"avi:confluence:" + action + ":page\",\"content\":{\"id\":\"" + id
                + "\",\"type\":\"page\",\"space\":{\"id\":\"100\",\"key\":\"ENG\"}}}";
    }

    private EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId("confluence").setConnectionId(connectionId)
                .setKind(kind).setNativeId(nativeId).build();
    }

    private static Timestamp timestamp(Instant instant) {
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
    }
}
