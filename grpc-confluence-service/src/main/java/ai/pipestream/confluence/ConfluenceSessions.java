package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceHandlers.Session;
import java.util.Objects;

/** The process connection the service answers for, with its REST client and request limits. */
final class ConfluenceSessions {

    private final Session session;
    /** The request budget of the client and the crawl worker limit. */
    private final ConfluenceLimits limits;

    /**
     * Creates the sessions of a service.
     *
     * @param config the process connection's connector config
     * @param client the process connection's REST client
     * @param limits the request budget and crawl limits
     */
    ConfluenceSessions(ConfluenceConnectorConfig config, ConfluenceClient client, ConfluenceLimits limits) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(client, "client");
        this.session = new Session(SyncTableChangeSink.DEFAULT_CONNECTION_ID, config, client,
                new ConfluenceMapper(config.baseUrl()));
        this.limits = Objects.requireNonNull(limits, "limits");
    }

    /** @return the request budget and crawl limits */
    ConfluenceLimits limits() {
        return limits;
    }

    /** @return the process connection's connector config */
    ConfluenceConnectorConfig config() {
        return session.config();
    }

    /** @return the process connection */
    Session session() {
        return session;
    }
}
