package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.ConfluenceChange;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The CQL step of an incremental pass against the fake: a comment, an
 * attachment or a label changed on a page whose own version did not move,
 * the boundary of the cursor, paging, and the failures that end the pass.
 */
class CqlChangeStepTest {

    private static final String SEARCH = "/wiki/rest/api/search";
    /** When every pass of these tests begins. */
    private static final Instant PASS_START = Instant.parse("2024-03-10T12:00:00Z");
    /** The cursor each pass resumes from: not on a whole minute. */
    private static final Instant SINCE = Instant.parse("2024-03-10T11:00:30Z");
    /** The page's own last edit, well before the cursor. */
    private static final Instant PAGE_EDITED = Instant.parse("2024-03-01T00:00:00Z");

    private FakeConfluenceServer fake;
    private InMemoryChangeSink sink;

    @BeforeEach
    void startFake() throws Exception {
        fake = FakeConfluenceServer.start();
        sink = new InMemoryChangeSink();
        fake.stub("/wiki/api/v2/spaces", ConfluenceFixtures.spaceListJson(null,
                ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces/100/properties", ConfluenceFixtures.emptyListJson());
        // One page, last edited before the cursor: the walk does not crawl it in full.
        fake.stub("/wiki/api/v2/pages", ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design", PAGE_EDITED.toString())));
        fake.stub("/wiki/api/v2/blogposts", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/rest/api/user/current",
                "{\"type\":\"known\",\"accountId\":\"bot\",\"timeZone\":\"Europe/Berlin\"}");
    }

    @AfterEach
    void stopFake() {
        fake.close();
    }

    private ConfluenceCrawler crawler(String... spaces) {
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder()
                .baseUrl(fake.baseUrl()).email("bot@pipestream.ai").apiToken("token-123")
                .spaces(spaces).build();
        return new ConfluenceCrawler(config, new ConfluenceClient(config.baseUrl(), config.email(),
                config.apiToken(), Duration.ZERO), sink, InstantSource.fixed(PASS_START));
    }

    private List<ConfluenceChange> cqlChanges() {
        return sink.changes().stream().filter(ConfluenceChange::hasModifiedAt).toList();
    }

    @Test
    void aCommentOnAnUnchangedPageIsFoundAndEmitted() throws Exception {
        fake.stub(SEARCH, CqlSearchFixtures.page(null,
                CqlSearchFixtures.hit("c9", "comment", "200", "page", "2024-03-10T11:30:00.000Z",
                        "footer")));
        fake.stub("/wiki/api/v2/footer-comments/c9",
                ConfluenceFixtures.footerCommentJson("c9", "200"));

        crawler().crawlIncremental(SINCE.toString(), true);

        assertThat(cqlChanges()).singleElement().satisfies(change -> {
            assertThat(change.getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_UPSERT);
            assertThat(change.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL);
            assertThat(change.getCursor()).isEqualTo(SINCE.toString());
            assertThat(change.getEntity().getEntityId()).isEqualTo("c9");
            assertThat(change.getEntity().getComment().getPageId()).isEqualTo("200");
            assertThat(change.getEntity().getComment().getKind())
                    .isEqualTo(CommentKind.COMMENT_KIND_FOOTER);
            assertThat(change.getModifiedAt()).isEqualTo(ts("2024-03-10T11:30:00Z"));
        });
        // The page itself did not change: it is not emitted in full.
        assertThat(sink.changes()).noneMatch(c -> c.getEntity().hasPage());
        // The comment was read with the configured body format.
        assertThat(fake.lastTo("/wiki/api/v2/footer-comments/c9").params())
                .containsEntry("body-format", "storage");

        // The query: comments and attachments from the cursor's minute in the
        // user's zone (Berlin is UTC+1 on that date), in a stable order.
        Map<String, String> query = fake.lastTo(SEARCH).params();
        assertThat(query).containsEntry("cql", "type in (comment, attachment) and lastmodified >= "
                        + "\"2024/03/10 12:00\" order by created asc")
                .containsEntry("expand", "content.space,content.container")
                .containsEntry("limit", "100")
                .doesNotContainKey("start");
    }

    @Test
    void anAttachmentOnAnUnchangedPageIsFoundAndEmitted() throws Exception {
        fake.stub(SEARCH, CqlSearchFixtures.page(null,
                CqlSearchFixtures.hit("att7", "attachment", "200", "page",
                        "2024-03-10T11:45:10.000Z", "")));
        fake.stub("/wiki/api/v2/attachments/att7", ConfluenceFixtures.attachmentJson("att7", "200"));

        crawler().crawlIncremental(SINCE.toString(), true);

        assertThat(cqlChanges()).singleElement().satisfies(change -> {
            assertThat(change.getEntity().getEntityId()).isEqualTo("att7");
            assertThat(change.getEntity().getAttachment().getPageId()).isEqualTo("200");
            assertThat(change.getEntity().getAttachment().getTitle()).isEqualTo("diagram.png");
            assertThat(change.getModifiedAt()).isEqualTo(ts("2024-03-10T11:45:10Z"));
        });
        assertThat(sink.changes()).noneMatch(c -> c.getEntity().hasPage());
    }

    @Test
    void aLabelChangeIsNotVisibleToTheCqlStep() throws Exception {
        // A label added to the unchanged page moves no version and no lastmodified:
        // the search finds nothing, and the pass does not read the page's labels.
        fake.stub(SEARCH, CqlSearchFixtures.page(null));

        crawler().crawlIncremental(SINCE.toString(), true);

        assertThat(cqlChanges()).isEmpty();
        assertThat(sink.changes()).noneMatch(c -> c.getEntity().hasLabel());
        assertThat(fake.requestsTo("/wiki/api/v2/pages/200/labels")).isEmpty();
        assertThat(fake.requestsTo(SEARCH)).hasSize(1);
    }

    @Test
    void theBoundaryKeepsAHitAtTheCursorAndDropsOneBeforeIt() throws Exception {
        fake.stub(SEARCH, CqlSearchFixtures.page(null,
                // Inside the whole minute the query starts on, but before the cursor:
                // the previous pass covered it.
                CqlSearchFixtures.hit("c1", "comment", "200", "page", "2024-03-10T11:00:29.999Z",
                        "footer"),
                // Exactly at the cursor: this pass's to emit.
                CqlSearchFixtures.hit("c2", "comment", "200", "page", "2024-03-10T11:00:30.000Z",
                        "footer")));
        fake.stub("/wiki/api/v2/footer-comments/c2", ConfluenceFixtures.footerCommentJson("c2", "200"));

        crawler().crawlIncremental(SINCE.toString(), true);

        assertThat(cqlChanges()).extracting(c -> c.getEntity().getEntityId()).containsExactly("c2");
        assertThat(fake.requestsTo("/wiki/api/v2/footer-comments/c1")).isEmpty();
    }

    @Test
    void consecutivePassesDropNothingAtTheirBoundary() throws Exception {
        // Pass 1 resumes from SINCE and ends with the cursor PASS_START - 5 min.
        // c2, at the second cursor, is in both passes' overlap: WatchChanges
        // sends it once (ConfluenceChangeCqlStepTest).
        Instant cursor2 = PASS_START.minus(ConfluenceCrawler.CURSOR_OVERLAP);
        String beforeCursor2 = cursor2.minusMillis(1).toString();
        String atCursor2 = cursor2.toString();
        fake.stub(SEARCH, CqlSearchFixtures.page(null,
                CqlSearchFixtures.hit("c1", "comment", "200", "page", beforeCursor2, "footer"),
                CqlSearchFixtures.hit("c2", "comment", "200", "page", atCursor2, "footer")));
        fake.stub("/wiki/api/v2/footer-comments/c1", ConfluenceFixtures.footerCommentJson("c1", "200"));
        fake.stub("/wiki/api/v2/footer-comments/c2", ConfluenceFixtures.footerCommentJson("c2", "200"));

        String next = crawler().crawlIncremental(SINCE.toString(), true);
        assertThat(Instant.parse(next)).isEqualTo(cursor2);
        List<ConfluenceChange> first = cqlChanges();
        sink = new InMemoryChangeSink();
        crawler().crawlIncremental(next, true);
        List<ConfluenceChange> second = cqlChanges();

        // c1 is before the second cursor: the first pass emits it, the second drops it.
        assertThat(first).extracting(c -> c.getEntity().getEntityId())
                .containsExactlyInAnyOrder("c1", "c2");
        assertThat(second).extracting(c -> c.getEntity().getEntityId()).containsExactly("c2");
        // The second query starts on the minute of the second cursor (11:55 UTC = 12:55 Berlin).
        assertThat(fake.lastTo(SEARCH).params().get("cql"))
                .contains("lastmodified >= \"2024/03/10 12:55\"");
    }

    @Test
    void theStepFollowsEveryPageAndHandlesEachHitOnce() throws Exception {
        fake.intercept(request -> {
            if (!request.path().equals(SEARCH)) {
                return null;
            }
            return "P2".equals(request.params().get("cursor"))
                    ? FakeConfluenceServer.Stub.json(CqlSearchFixtures.page(null,
                            CqlSearchFixtures.hit("c1", "comment", "200", "page",
                                    "2024-03-10T11:10:00.000Z", "footer"),
                            CqlSearchFixtures.hit("att2", "attachment", "200", "page",
                                    "2024-03-10T11:20:00.000Z", "")))
                    : FakeConfluenceServer.Stub.json(CqlSearchFixtures.page(
                            "/rest/api/search?cursor=P2&cql=x",
                            CqlSearchFixtures.hit("c1", "comment", "200", "page",
                                    "2024-03-10T11:10:00.000Z", "footer")));
        });
        fake.stub("/wiki/api/v2/footer-comments/c1", ConfluenceFixtures.footerCommentJson("c1", "200"));
        fake.stub("/wiki/api/v2/attachments/att2", ConfluenceFixtures.attachmentJson("att2", "200"));

        crawler().crawlIncremental(SINCE.toString(), true);

        assertThat(cqlChanges()).extracting(c -> c.getEntity().getEntityId())
                .containsExactlyInAnyOrder("c1", "att2");
        assertThat(fake.requestsTo("/wiki/api/v2/footer-comments/c1")).hasSize(1);
        List<FakeConfluenceServer.RecordedRequest> searches = fake.requestsTo(SEARCH);
        assertThat(searches).hasSize(2);
        // The next page answers the same query: the parameters the link left out are added.
        assertThat(searches.get(1).params()).containsEntry("cursor", "P2")
                .containsEntry("expand", "content.space,content.container")
                .containsEntry("limit", "100");
    }

    @Test
    void aHitOnAPageCrawledInFullThisPassIsNotRepeated() throws Exception {
        String edited = "2024-03-10T11:50:00.000Z";
        fake.stub("/wiki/api/v2/pages", ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design", edited)));
        for (String sub : List.of("footer-comments", "inline-comments", "attachments", "labels",
                "properties")) {
            fake.stub("/wiki/api/v2/pages/200/" + sub, ConfluenceFixtures.emptyListJson());
        }
        fake.stub("/wiki/api/v2/pages/200/footer-comments", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.footerCommentJson("c9", "200")));
        fake.stub(SEARCH, CqlSearchFixtures.page(null,
                CqlSearchFixtures.hit("c9", "comment", "200", "page", edited, "footer")));

        crawler().crawlIncremental(SINCE.toString(), true);

        assertThat(sink.changes()).filteredOn(c -> c.getEntity().getEntityId().equals("c9"))
                .singleElement().satisfies(c -> assertThat(c.hasModifiedAt()).isFalse());
        assertThat(fake.requestsTo("/wiki/api/v2/footer-comments/c9")).isEmpty();
    }

    @Test
    void hitsOutsideTheSweptSpacesOrNotOnPagesAndBlogPostsAreLeftOut() throws Exception {
        fake.stub(SEARCH, CqlSearchFixtures.page(null,
                CqlSearchFixtures.hitInSpace("c1", "comment", "OTHER", "900", "page",
                        "2024-03-10T11:10:00.000Z"),
                CqlSearchFixtures.hit("c2", "comment", "a5", "attachment",
                        "2024-03-10T11:10:00.000Z", "footer")));

        crawler().crawlIncremental(SINCE.toString(), true);

        assertThat(cqlChanges()).isEmpty();
        assertThat(fake.requests()).noneMatch(r -> r.path().contains("comments/c"));
    }

    @Test
    void anAllowlistNamesItsSpacesInTheQuery() throws Exception {
        fake.stub(SEARCH, CqlSearchFixtures.page(null));

        crawler("ENG").crawlIncremental(SINCE.toString(), true);

        assertThat(fake.lastTo(SEARCH).params().get("cql"))
                .isEqualTo("type in (comment, attachment) and lastmodified >= \"2024/03/10 12:00\" "
                        + "and space in (\"ENG\") order by created asc");
    }

    @Test
    void aHitGoneByTheTimeItIsReadIsEmittedAsADelete() throws Exception {
        fake.stub(SEARCH, CqlSearchFixtures.page(null,
                CqlSearchFixtures.hit("c9", "comment", "200", "page", "2024-03-10T11:30:00.000Z", ""),
                CqlSearchFixtures.hit("att7", "attachment", "200", "page",
                        "2024-03-10T11:31:00.000Z", "")));

        crawler().crawlIncremental(SINCE.toString(), true);

        // Without a location the comment is looked up on both comment routes first.
        assertThat(fake.requestsTo("/wiki/api/v2/footer-comments/c9")).hasSize(1);
        assertThat(fake.requestsTo("/wiki/api/v2/inline-comments/c9")).hasSize(1);
        assertThat(cqlChanges()).hasSize(2).allSatisfy(change ->
                assertThat(change.getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_DELETE));
        assertThat(cqlChanges()).extracting(c -> c.getEntity().getEntityCase().name())
                .containsExactlyInAnyOrder("COMMENT", "ATTACHMENT");
    }

    @Test
    void anInlineCommentIsReadFromTheInlineRoute() throws Exception {
        fake.stub(SEARCH, CqlSearchFixtures.page(null,
                CqlSearchFixtures.hit("c9", "comment", "200", "page", "2024-03-10T11:30:00.000Z", "")));
        fake.stub("/wiki/api/v2/inline-comments/c9", ConfluenceFixtures.inlineCommentJson("c9", "200"));

        crawler().crawlIncremental(SINCE.toString(), true);

        assertThat(cqlChanges()).singleElement().satisfies(change ->
                assertThat(change.getEntity().getComment().getKind())
                        .isEqualTo(CommentKind.COMMENT_KIND_INLINE));
    }

    @Test
    void aFailedSearchPageFailsThePass() {
        fake.intercept(request -> {
            if (!request.path().equals(SEARCH)) {
                return null;
            }
            return request.params().containsKey("cursor")
                    ? new FakeConfluenceServer.Stub(403, "{\"message\":\"no\"}", Map.of())
                    : FakeConfluenceServer.Stub.json(CqlSearchFixtures.page(
                            "/rest/api/search?cursor=P2&cql=x"));
        });

        assertThatThrownBy(() -> crawler().crawlIncremental(SINCE.toString(), true))
                .isInstanceOfSatisfying(ConfluenceClient.ConfluenceApiException.class,
                        e -> assertThat(e.status()).isEqualTo(403));
    }

    @Test
    void aRefusedQueryFailsThePassNamingTheQuery() {
        fake.stub(SEARCH, new FakeConfluenceServer.Stub(400,
                "{\"message\":\"Could not parse cql\"}", Map.of()));

        assertThatThrownBy(() -> crawler().crawlIncremental(SINCE.toString(), true))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INTERNAL);
                    assertThat(e.getStatus().getDescription())
                            .contains("type in (comment, attachment)")
                            .contains("Could not parse cql");
                });
    }

    @Test
    void aHitWithoutWhatTheStepNeedsFailsThePass() {
        fake.stub(SEARCH, CqlSearchFixtures.page(null, "{\"content\":{\"id\":\"c1\","
                + "\"type\":\"comment\",\"space\":{\"key\":\"ENG\"}},"
                + "\"lastModified\":\"2024-03-10T11:30:00.000Z\"}"));

        assertThatThrownBy(() -> crawler().crawlIncremental(SINCE.toString(), true))
                .isInstanceOf(ConfluenceClient.MalformedResponseException.class)
                .hasMessageContaining("content.container.id");
    }

    @Test
    void aProfileWithoutATimeZoneWidensTheQueryToEveryZone() throws Exception {
        fake.stub("/wiki/rest/api/user/current", "{\"type\":\"known\",\"accountId\":\"bot\"}");
        fake.stub(SEARCH, CqlSearchFixtures.page(null));

        crawler().crawlIncremental(SINCE.toString(), true);

        // 11:00:30 UTC less twelve hours, as UTC: no zone reads it later than the cursor.
        assertThat(fake.lastTo(SEARCH).params().get("cql"))
                .contains("lastmodified >= \"2024/03/09 23:00\"");
    }

    @Test
    void withoutTheStepThePassSearchesNothing() throws Exception {
        crawler().crawlIncremental(SINCE.toString());

        assertThat(fake.requestsTo(SEARCH)).isEmpty();
        assertThat(fake.requestsTo("/wiki/rest/api/user/current")).isEmpty();
    }

    // ======================================================================
    // THE LOWER BOUND
    // ======================================================================

    @Test
    void theLowerBoundIsNeverLaterThanTheCursorInAnyZone() {
        ZoneId berlin = ZoneId.of("Europe/Berlin");
        // An ordinary time: the cursor's minute in the zone.
        assertThat(CqlChanges.lowerBound(Instant.parse("2024-03-10T11:00:30Z"), berlin))
                .isEqualTo("2024/03/10 12:00");
        // 00:30 UTC on 2024-10-27 is 02:30 summer time, a local time that also
        // occurs an hour later in winter time: Confluence could read it as 01:30
        // UTC, after the cursor. The bound moves back until no reading is.
        assertThat(CqlChanges.lowerBound(Instant.parse("2024-10-27T00:30:00Z"), berlin))
                .isEqualTo("2024/10/27 01:59");
        // A zone west of UTC.
        assertThat(CqlChanges.lowerBound(Instant.parse("2024-03-10T11:00:30Z"),
                ZoneId.of("America/Los_Angeles"))).isEqualTo("2024/03/10 04:00");
        // No zone: twelve hours back, as UTC.
        assertThat(CqlChanges.lowerBound(Instant.parse("2024-03-10T11:00:30Z"), null))
                .isEqualTo("2024/03/09 23:00");
    }

    @Test
    void spaceKeysAreQuoted() {
        assertThat(CqlChanges.query(Instant.parse("2024-03-10T11:00:00Z"), ZoneId.of("UTC"),
                List.of("ENG", "3C", "A\"B")))
                .isEqualTo("type in (comment, attachment) and lastmodified >= \"2024/03/10 11:00\" "
                        + "and space in (\"ENG\", \"3C\", \"A\\\"B\") order by created asc");
    }

    private static Timestamp ts(String instant) {
        Instant at = Instant.parse(instant);
        return Timestamp.newBuilder().setSeconds(at.getEpochSecond()).setNanos(at.getNano()).build();
    }
}
