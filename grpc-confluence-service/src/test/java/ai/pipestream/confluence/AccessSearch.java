package ai.pipestream.confluence;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/** What the REST v1 search of a fake site answers of the access of its items. */
final class AccessSearch {

    /** The route of the search. */
    static final String ROUTE = "/wiki/rest/api/content/search";

    /** One item; {@code restricted} holds {@code <operation>/<user or group>/<id>}. */
    record Item(String id, String type, String parent, int version, Set<String> restricted) {
    }

    private final Map<String, Item> items = new LinkedHashMap<>();

    /** Puts an item, or puts it again with another parent, version or restrictions. */
    AccessSearch item(String id, String type, String parent, int version, String... restricted) {
        items.put(id, new Item(id, type, parent, version, new TreeSet<>(List.of(restricted))));
        return this;
    }

    void remove(String id) {
        items.remove(id);
    }

    Item get(String id) {
        return items.get(id);
    }

    /** Answers the search with all items on one page. */
    void stub(FakeConfluenceServer fake) {
        fake.stub(ROUTE, answer(items.keySet(), ""));
    }

    /** One page of the search. */
    String answer(Iterable<String> ids, String next) {
        List<String> results = new ArrayList<>();
        for (String id : ids) {
            results.add(json(items.get(id)));
        }
        return "{\"results\":[" + String.join(",", results) + "],\"limit\":200,\"size\":" + results.size()
                + ",\"_links\":{" + (next.isEmpty() ? "" : "\"next\":\"" + next + "\"") + "}}";
    }

    private String json(Item item) {
        return "{\"id\":\"" + item.id() + "\",\"type\":\"" + item.type() + "\",\"status\":\"current\",\"ancestors\":["
                + (item.parent().isEmpty() ? "" : "{\"id\":\"" + item.parent() + "\"}") + "],\"version\":{\"number\":"
                + item.version() + "},\"restrictions\":{" + operation(item, "read") + "," + operation(item, "update")
                + "}}";
    }

    private static String operation(Item item, String operation) {
        return "\"" + operation + "\":{\"operation\":\"" + operation + "\",\"restrictions\":{\"user\":"
                + principals(item, operation + "/user/", "accountId") + ",\"group\":"
                + principals(item, operation + "/group/", "id") + "}}";
    }

    private static String principals(Item item, String prefix, String key) {
        List<String> ids = item.restricted().stream().filter(one -> one.startsWith(prefix))
                .map(one -> one.substring(prefix.length())).toList();
        return "{\"results\":[" + ids.stream().map(id -> "{\"" + key + "\":\"" + id + "\"}")
                .collect(Collectors.joining(",")) + "],\"start\":0,\"limit\":200,\"size\":" + ids.size() + "}";
    }
}
