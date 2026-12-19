package ai.pipestream.confluence;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/**
 * A space allowlist names the spaces a pass must cover. Confluence answers
 * {@code GET /spaces?keys=...} with the spaces it has and can show, and says
 * nothing about a key that is misspelled, gone, or out of the credentials'
 * sight. A pass that crawls the rest and ends OK tells the caller the whole
 * allowlist was covered, and a full crawl then reconciles the missing space's
 * rows as deleted. The pass has to fail and name the keys.
 */
class SpaceAllowlistTest {

    private FakeConfluenceServer fake;
    private InMemoryChangeSink sink;

    @BeforeEach
    void startFake() throws Exception {
        fake = FakeConfluenceServer.start();
        sink = new InMemoryChangeSink();
        // Whatever keys are asked for, Confluence has ENG only.
        fake.stub("/wiki/api/v2/spaces",
                ConfluenceFixtures.spaceListJson(null,
                        ConfluenceFixtures.spaceJson("100", "ENG", "Engineering")));
        fake.stub("/wiki/api/v2/spaces/100/properties", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/blogposts", ConfluenceFixtures.emptyListJson());
        fake.stub("/wiki/api/v2/pages", ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("201", "100", "Runbook", "2026-01-01T00:00:00.000Z")));
        for (String sub : List.of("footer-comments", "inline-comments", "attachments", "labels",
                "properties")) {
            fake.stub("/wiki/api/v2/pages/201/" + sub, ConfluenceFixtures.emptyListJson());
        }
    }

    @AfterEach
    void stop() {
        fake.close();
    }

    @Test
    void aRequestedSpaceThatConfluenceDoesNotReturnFailsThePass() {
        ConfluenceConnectorConfig config = config();

        StatusRuntimeException failure = catchThrowableOfType(StatusRuntimeException.class,
                () -> CrawlPass.full(config, client(config), List.of("ENG", "DOCS")));

        assertThat(failure).as("a pass of ENG and DOCS when Confluence returns ENG only").isNotNull();
        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(failure.getStatus().getDescription()).contains("DOCS").doesNotContain("ENG,");
    }

    @Test
    void aConfiguredSpaceThatConfluenceDoesNotReturnFailsThePass() {
        ConfluenceConnectorConfig config = config("ENG", "DOCS", "HR");

        StatusRuntimeException failure = catchThrowableOfType(StatusRuntimeException.class,
                () -> CrawlPass.full(config, client(config), List.of()));

        assertThat(failure).as("a pass of a configured allowlist with two keys not returned")
                .isNotNull();
        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(failure.getStatus().getDescription()).contains("DOCS", "HR");
    }

    @Test
    void aPassFromACursorFailsTheSameWay() {
        ConfluenceConnectorConfig config = config();

        StatusRuntimeException failure = catchThrowableOfType(StatusRuntimeException.class,
                () -> CrawlPass.since(config, client(config), List.of("DOCS"), "2026-01-01T00:00:00Z", false));

        assertThat(failure).as("a pass from a cursor of a space Confluence does not return").isNotNull();
        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(failure.getStatus().getDescription()).contains("DOCS");
    }

    @Test
    void theCrawlerNamesTheMissingKeys() {
        ConfluenceConnectorConfig config = config("ENG", "DOCS");
        ConfluenceCrawler crawler = new ConfluenceCrawler(config, client(config), sink);

        IOException failure = catchThrowableOfType(IOException.class, crawler::crawl);

        assertThat(failure).as("a crawl of ENG and DOCS when Confluence returns ENG only")
                .isNotNull();
        assertThat(failure.getMessage()).contains("DOCS");
        assertThat(failure).isInstanceOfSatisfying(ConfluenceCrawler.SpacesNotFoundException.class,
                missing -> assertThat(missing.keys()).containsExactly("DOCS"));
        assertThat(sink.changes()).isEmpty();
    }

    @Test
    void aKeyInAnotherCaseIsNotTakenForTheSpace() {
        // Confluence may answer keys=eng with ENG; the allowlist names eng.
        ConfluenceConnectorConfig config = config("eng");
        ConfluenceCrawler crawler = new ConfluenceCrawler(config, client(config), sink);

        IOException failure = catchThrowableOfType(IOException.class, crawler::crawl);

        assertThat(failure).isInstanceOfSatisfying(ConfluenceCrawler.SpacesNotFoundException.class,
                missing -> assertThat(missing.keys()).containsExactly("eng"));
    }

    @Test
    void aKeyNamedTwiceIsReportedOnce() {
        ConfluenceConnectorConfig config = config("DOCS", "ENG", "DOCS");
        ConfluenceCrawler crawler = new ConfluenceCrawler(config, client(config), sink);

        IOException failure = catchThrowableOfType(IOException.class, crawler::crawl);

        assertThat(failure).isInstanceOfSatisfying(ConfluenceCrawler.SpacesNotFoundException.class,
                missing -> assertThat(missing.keys()).containsExactly("DOCS"));
    }

    @Test
    void anAllowlistThatConfluenceReturnsInFullIsCrawled() {
        ConfluenceConnectorConfig config = config();

        CrawlPass.Result pass = CrawlPass.full(config, client(config), List.of("ENG"));

        assertThat(pass.resumeCursor()).isNotEmpty();
        assertThat(pass.changes()).anyMatch(c -> c.getEntity().hasPage());
    }

    @Test
    void withoutAnAllowlistWhateverConfluenceReturnsIsCrawled() {
        ConfluenceConnectorConfig config = config();

        CrawlPass.Result pass = CrawlPass.full(config, client(config), List.of());

        assertThat(pass.resumeCursor()).isNotEmpty();
        assertThat(pass.snapshots()).extracting(s -> s.getSpaceKey()).containsExactly("ENG");
    }

    private ConfluenceConnectorConfig config(String... spaces) {
        return ConfluenceConnectorConfig.builder()
                .baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai")
                .apiToken("token-123")
                .spaces(spaces)
                .build();
    }

    private static ConfluenceClient client(ConfluenceConnectorConfig config) {
        return new ConfluenceClient(config.baseUrl(), config.email(), config.apiToken(),
                Duration.ZERO);
    }
}
