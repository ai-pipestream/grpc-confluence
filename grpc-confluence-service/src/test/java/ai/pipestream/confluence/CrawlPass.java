package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * One crawl pass over a connection, as Extract runs it: the crawler over the connection's
 * config narrowed to the spaces asked for, an item it cannot read left out as Extract leaves
 * it out (with an entity error), and a failure answered as the status Extract answers
 * ({@link ConnectorErrors#of(Throwable)}).
 */
final class CrawlPass {

    /**
     * What a pass emitted.
     *
     * @param changes the changes, in emission order
     * @param snapshots the space sweep markers of a full pass
     * @param resumeCursor the cursor the next pass resumes from
     * @param unread the items the pass could not read and went on without
     */
    record Result(List<ConfluenceChange> changes, List<ConfluenceSnapshot> snapshots, String resumeCursor,
            List<Unread> unread) {
    }

    /**
     * An item a pass could not read.
     *
     * @param kind the item's platform kind
     * @param id the item's id
     * @param status the status Extract sends in its entity error
     */
    record Unread(String kind, String id, Status status) {

        /** Whether Confluence refused a scope the API token was not granted. */
        boolean scopeRefused() {
            return status.getCode() == Status.Code.PERMISSION_DENIED
                    && String.valueOf(status.getDescription()).contains("scope does not match");
        }
    }

    private CrawlPass() {
    }

    /**
     * A full pass.
     *
     * @param config the connection's config
     * @param client the connection's client
     * @param spaceKeys the spaces to cover; empty = the connection's
     * @return what the pass emitted
     * @throws StatusRuntimeException with the status Extract answers when the pass fails
     */
    static Result full(ConfluenceConnectorConfig config, ConfluenceClient client, List<String> spaceKeys) {
        return run(config, client, spaceKeys, "", false);
    }

    /**
     * A pass from a cursor.
     *
     * @param config the connection's config
     * @param client the connection's client
     * @param spaceKeys the spaces to cover; empty = the connection's
     * @param since the cursor to resume from
     * @param cqlChangeStep whether the pass also searches CQL for changed comments and attachments
     * @return what the pass emitted
     * @throws StatusRuntimeException with the status Extract answers when the pass fails
     */
    static Result since(ConfluenceConnectorConfig config, ConfluenceClient client, List<String> spaceKeys,
            String since, boolean cqlChangeStep) {
        return run(config, client, spaceKeys, since, cqlChangeStep);
    }

    private static Result run(ConfluenceConnectorConfig config, ConfluenceClient client, List<String> spaceKeys,
            String since, boolean cqlChangeStep) {
        List<Unread> unread = new CopyOnWriteArrayList<>();
        InMemoryChangeSink collected = new InMemoryChangeSink();
        ChangeSink sink = new ChangeSink() {
            @Override
            public void emit(ConfluenceChange change) {
                collected.emit(change);
            }

            @Override
            public void snapshot(ConfluenceSnapshot snapshot) {
                collected.snapshot(snapshot);
            }

            @Override
            public boolean failed(Origin origin, String kind, String id, Exception cause) {
                unread.add(new Unread(kind, id, ConnectorErrors.of(cause).getStatus()));
                return true;
            }
        };
        ConfluenceConnectorConfig scope = spaceKeys.isEmpty() ? config
                : new ConfluenceConnectorConfig(config.baseUrl(), config.email(), config.apiToken(), spaceKeys,
                        config.pageSize(), config.bodyFormat(), config.maxAttachmentBytes(), config.apiBaseUrl());
        ConfluenceCrawler crawler = new ConfluenceCrawler(scope, client, sink, ConfluenceLimits.DEFAULT_CRAWL_WORKERS);
        try {
            String cursor = since.isEmpty() ? crawler.crawl() : crawler.crawlIncremental(since, cqlChangeStep);
            return new Result(collected.changes(), collected.snapshots(), cursor, List.copyOf(unread));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw ConnectorErrors.of(e);
        } catch (Exception e) {
            throw ConnectorErrors.of(e);
        }
    }
}
