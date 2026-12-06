package ai.pipestream.confluence;

/** Answers of the REST v1 content search ({@code GET /rest/api/search}) for the fake. */
final class CqlSearchFixtures {

    private CqlSearchFixtures() {
    }

    /** One page of search results; {@code next} is the next link, or null on the last page. */
    static String page(String next, String... results) {
        return "{\"results\":[" + String.join(",", results) + "],\"start\":0,\"limit\":25,"
                + "\"size\":" + results.length + ",\"totalSize\":" + results.length
                + ",\"cqlQuery\":\"q\",\"searchDuration\":3,"
                + "\"_links\":{\"base\":\"https://x/wiki\",\"context\":\"/wiki\""
                + (next == null ? "" : ",\"next\":\"" + next + "\"") + "}}";
    }

    /**
     * A comment or attachment hit in space ENG, expanded with its space and
     * container; {@code location} is the comment's {@code extensions.location}
     * (empty = not sent).
     */
    static String hit(String id, String type, String containerId, String containerType,
            String lastModified, String location) {
        return hit(id, type, "ENG", containerId, containerType, lastModified, location);
    }

    /** A hit in another space. */
    static String hitInSpace(String id, String type, String spaceKey, String containerId,
            String containerType, String lastModified) {
        return hit(id, type, spaceKey, containerId, containerType, lastModified, "");
    }

    private static String hit(String id, String type, String spaceKey, String containerId,
            String containerType, String lastModified, String location) {
        return "{\"content\":{\"id\":\"" + id + "\",\"type\":\"" + type + "\","
                + "\"status\":\"current\",\"title\":\"t " + id + "\","
                + "\"space\":{\"id\":100,\"key\":\"" + spaceKey + "\",\"name\":\"n\","
                + "\"type\":\"global\",\"status\":\"current\"},"
                + "\"container\":{\"id\":\"" + containerId + "\",\"type\":\"" + containerType + "\","
                + "\"status\":\"current\",\"title\":\"Design\"},"
                + (location.isEmpty() ? "" : "\"extensions\":{\"location\":\"" + location + "\"},")
                + "\"_links\":{\"webui\":\"/spaces/" + spaceKey + "/pages/" + containerId + "\"}},"
                + "\"title\":\"t " + id + "\",\"excerpt\":\"\",\"url\":\"/x\",\"breadcrumbs\":[],"
                + "\"entityType\":\"content\",\"iconCssClass\":\"i\","
                + "\"lastModified\":\"" + lastModified + "\"}";
    }
}
