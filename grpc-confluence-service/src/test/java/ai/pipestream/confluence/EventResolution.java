package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import java.util.List;

/**
 * Resolves queued events as a watch does ({@link EventResolver} over a crawler of the
 * connection), into what its frames carry: each change stamped with its event, or the event
 * sent unresolved.
 */
final class EventResolution {

    private final ConfluenceConnectorConfig config;
    private final ConfluenceClient client;
    private final List<WatchedChanges.Streamed> sent;

    /**
     * @param config the connection's config
     * @param client the connection's client
     * @param sent takes what each event resolves to
     */
    EventResolution(ConfluenceConnectorConfig config, ConfluenceClient client, List<WatchedChanges.Streamed> sent) {
        this.config = config;
        this.client = client;
        this.sent = sent;
    }

    /**
     * Resolves one event.
     *
     * @param event the event
     * @throws Exception when a read fails, as the watch's drain sees it
     */
    void resolve(ConfluenceEvent event) throws Exception {
        EventResolver.Output output = new EventResolver.Output() {
            @Override
            public void emit(ConfluenceChange change) {
                sent.add(new WatchedChanges.Streamed(change.toBuilder().setEvent(event).build(), null));
            }

            @Override
            public void snapshot(ConfluenceSnapshot snapshot) {
                // A read of one item sweeps no space.
            }

            @Override
            public void unresolved() {
                sent.add(new WatchedChanges.Streamed(null, event));
            }
        };
        EventResolver.resolve(event, new ConfluenceCrawler(config, client, output,
                ConfluenceLimits.DEFAULT_CRAWL_WORKERS), output);
    }
}
