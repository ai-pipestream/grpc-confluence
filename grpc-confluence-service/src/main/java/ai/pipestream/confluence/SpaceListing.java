package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Space;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import tools.jackson.databind.JsonNode;

/** The spaces of a connection: every space the site lists, or those of its allowlist. */
final class SpaceListing {

    private SpaceListing() {
    }

    /**
     * Lists the spaces of a connection, with its space allowlist applied.
     *
     * @param config the connection, with its page size and allowlist
     * @param client the client of the connection
     * @param mapper the mapper of the connection's site
     * @return the spaces, in the order the site lists them
     * @throws IOException if a list call fails
     * @throws InterruptedException if the calling thread is interrupted
     */
    static List<Space> list(ConfluenceConnectorConfig config, ConfluenceClient client,
            ConfluenceMapper mapper) throws IOException, InterruptedException {
        List<Space> spaces = new ArrayList<>();
        CursorGuard guard = new CursorGuard("GET /spaces");
        String url = "/api/v2/spaces";
        Map<String, String> params = query(config);
        while (url != null) {
            ResultPage page = client.getPage(url, params);
            for (JsonNode node : page.body().path("results")) {
                Space space = mapper.toSpace(node);
                if (!config.hasSpaceAllowlist() || config.spaces().contains(space.getKey())) {
                    spaces.add(space);
                }
            }
            url = guard.check(page.nextUrl());
            params = Map.of();
        }
        return spaces;
    }

    /** The query of the first {@code GET /spaces} page. */
    private static Map<String, String> query(ConfluenceConnectorConfig config) {
        Map<String, String> query = new TreeMap<>();
        query.put("limit", String.valueOf(config.pageSize()));
        query.put("description-format", "view");
        if (config.hasSpaceAllowlist()) {
            query.put("keys", String.join(",", config.spaces()));
        }
        return query;
    }
}
