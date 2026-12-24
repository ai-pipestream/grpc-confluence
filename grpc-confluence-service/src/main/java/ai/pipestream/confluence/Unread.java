package ai.pipestream.confluence;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The items earlier passes could not read: those the running pass reads again, and those whose
 * next read is later. The pass takes each item it reads out of the set.
 */
final class Unread {

    /**
     * One item.
     *
     * @param spaceId the space it was in
     * @param kind its platform kind
     * @param id its id
     */
    record Item(String spaceId, String kind, String id) {
    }

    /** The items by the time they are read again; {@link Instant#MIN} for the next pass. */
    private final Map<Item, Instant> items = new ConcurrentHashMap<>();
    private final Instant now;

    /**
     * An empty set for a pass.
     *
     * @param now when the pass begins: an item to be read again at this time or earlier is due
     */
    Unread(Instant now) {
        this.now = now;
    }

    /**
     * Adds an item.
     *
     * @param item the item
     * @param retryAt when it is read again; {@link Instant#MIN} for the next pass
     */
    void add(Item item, Instant retryAt) {
        items.put(item, retryAt);
    }

    /**
     * Takes out an item the pass reads in full.
     *
     * @param item the item
     * @return whether it was in the set
     */
    boolean take(Item item) {
        return items.remove(item) != null;
    }

    /**
     * Takes out every item of a space.
     *
     * @param spaceId the space
     */
    void clear(String spaceId) {
        items.keySet().removeIf(item -> item.spaceId().equals(spaceId));
    }

    /**
     * Takes out the items of some kinds that are due, for the pass to read by id.
     *
     * @param spaceId the space of the items
     * @param kinds their platform kinds
     * @return the items
     */
    List<Item> takeDue(String spaceId, Set<String> kinds) {
        List<Item> due = new ArrayList<>();
        items.forEach((item, retryAt) -> {
            if (item.spaceId().equals(spaceId) && kinds.contains(item.kind()) && !retryAt.isAfter(now)) {
                due.add(item);
            }
        });
        due.removeIf(item -> !take(item));
        return due;
    }

    /**
     * The items of some kinds the set holds, due or not.
     *
     * @param spaceId the space of the items
     * @param kinds their platform kinds
     * @return the items
     */
    List<Item> of(String spaceId, Set<String> kinds) {
        return items.keySet().stream()
                .filter(item -> item.spaceId().equals(spaceId) && kinds.contains(item.kind())).toList();
    }

    /**
     * The items of one space the pass did not take, with the time each is read again.
     *
     * @param spaceId the space of the items
     * @return a copy
     */
    Map<Item, Instant> left(String spaceId) {
        Map<Item, Instant> left = new HashMap<>(items);
        left.keySet().removeIf(item -> !item.spaceId().equals(spaceId));
        return left;
    }
}
