package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ConnectException;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpTimeoutException;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Which failures of a read belong to the item alone, and which end the pass. */
class WalkItemTest {

    private final List<String> failed = new ArrayList<>();

    @Test
    void aFailureOfTheItemIsHandedToTheSinkAndThePassGoesOn() throws Exception {
        walk(new ConfluenceApiException(403, "{}"));
        walk(new ConfluenceApiException(404, "{}"));
        walk(new ConfluenceApiException(503, "{}"));
        walk(new ConfluenceApiException(401, "{\"message\":\"Unauthorized; scope does not match\"}"));
        walk(new HttpTimeoutException("request timed out"));

        assertThat(failed).containsExactly("page 1: Confluence 403: {}", "page 1: Confluence 404: {}",
                "page 1: Confluence 503: {}",
                "page 1: Confluence 401: {\"message\":\"Unauthorized; scope does not match\"}",
                "page 1: request timed out");
    }

    @Test
    void aFailureOfTheSiteEndsThePass() {
        for (IOException failure : List.of(new ConfluenceApiException(401, "{}"),
                new ConfluenceApiException(429, "{}"), new HttpConnectTimeoutException("connect timed out"),
                new ConnectException("refused"))) {
            assertThatThrownBy(() -> walk(failure)).isSameAs(failure);
        }
        assertThat(failed).isEmpty();
    }

    private void walk(IOException failure) throws IOException, InterruptedException {
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder().baseUrl("http://127.0.0.1:1")
                .email("bot@pipestream.ai").apiToken("token-123").build();
        ChangeSink sink = new ChangeSink() {
            @Override
            public void emit(ConfluenceChange change) {
            }

            @Override
            public void snapshot(ConfluenceSnapshot snapshot) {
            }

            @Override
            public boolean failed(Origin origin, String kind, String id, Exception cause) {
                return failed.add(kind + " " + id + ": " + cause.getMessage());
            }
        };
        try (ConfluenceClient client = new ConfluenceClient(config)) {
            new CrawlerBase(CrawlerBase.Shared.of(config, client, sink, InstantSource.system(), 1)) {
            }.walkItem("100", "page", "1", () -> {
                throw failure;
            });
        }
    }
}
