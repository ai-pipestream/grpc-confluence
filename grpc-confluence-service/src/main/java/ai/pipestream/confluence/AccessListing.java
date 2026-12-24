package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Space;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import tools.jackson.databind.JsonNode;

/**
 * The access of every item of one space as two listings show it, a page of
 * items a request: the v2 lists name each page and blog post with its owner
 * and parent, and a REST v1 search names the users and groups each item is
 * restricted to, and the whiteboards, databases, folders and Smart Links.
 *
 * <p>A pass compares it with what the pass before saw and reads the
 * permissions, restriction state and ancestors of those items again whose
 * access may have changed. What it saw is kept as digests, one for each
 * bucket of items: an item is unchanged only when its whole bucket is. An
 * item whose access the listings do not show in full is never unchanged.
 * Read it before the pass reads the access of any item, so that a change
 * made in between shows in the next pass.</p>
 */
final class AccessListing {

    /** The bytes kept of the digest of a bucket. */
    static final int DIGEST_BYTES = 8;
    /** The most buckets of a space. */
    static final int MAX_BUCKETS = 4096;
    /** The items of a bucket when their number is chosen. */
    private static final int ITEMS_PER_BUCKET = 8;
    /** The most items one search answers with restrictions expanded. */
    private static final int SEARCH_LIMIT = 200;
    /** The most ids one search names. */
    private static final int IDS_PER_SEARCH = 100;

    private static final String SEARCH = "/rest/api/content/search";
    private static final String EXPAND = Stream.of("read", "update")
            .flatMap(operation -> Stream.of("user", "group")
                    .map(principals -> "restrictions." + operation + ".restrictions." + principals))
            .collect(Collectors.joining(",")) + ",ancestors,version";
    private static final byte[] NEVER = new byte[DIGEST_BYTES];

    private static final System.Logger LOG = System.getLogger(ConfluenceCrawler.class.getName());

    /** What the listings show of one item; {@code restricted} is null until the search has named the item. */
    private static final class Item {
        private final String type;
        private String owner = "";
        private String parent = "";
        private Set<String> restricted;
        /** The version of an item of the tree, whose record is read again with its access; else empty. */
        private String version = "";

        Item(String type) {
            this.type = type;
        }
    }

    private final ByteString salt;
    private final Map<String, Item> items = new LinkedHashMap<>();
    private final Set<String> groupIds = new HashSet<>();
    private final Set<String> accountIds = new HashSet<>();
    private final Map<String, byte[]> digests = new HashMap<>();
    /** The items whose access could not be read in full this pass. */
    private final Set<String> unread = ConcurrentHashMap.newKeySet();
    private final Set<Integer> changed = new HashSet<>();
    private int knownBuckets;

    private AccessListing(ByteString salt) {
        this.salt = salt;
    }

    /**
     * Lists the access of a space.
     *
     * @param client the authorized REST client
     * @param space the space
     * @param pageSize the most items of a v2 list
     * @param salt what the pass reads of an item; digests of a pass that read something else do not match
     * @param known the digests the pass before kept, or empty
     * @return the listing; empty when Confluence refuses the search, so that every item has to be read
     * @throws IOException if a REST call fails
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    static Optional<AccessListing> read(ConfluenceClient client, Space space, int pageSize, ByteString salt,
            ByteString known) throws IOException, InterruptedException {
        AccessListing listing = new AccessListing(salt);
        for (ContentKind kind : List.of(ContentKind.PAGE, ContentKind.BLOG_POST)) {
            listing.list(client, space, kind, pageSize);
        }
        try {
            listing.search(client, "space = " + CqlChanges.quoted(space.getKey())
                    + " and type in (page, blogpost, whiteboard, database, folder, embed) order by created asc");
            listing.searchLeftOut(client);
        } catch (ConfluenceApiException e) {
            if (!CrawlerBase.unserved(e)) {
                throw e;
            }
            LOG.log(System.Logger.Level.WARNING, "the search that lists the access of space {0} is refused, so the "
                    + "access of each of its items is read in every pass: HTTP {1}", space.getKey(), e.status());
            return Optional.empty();
        }
        listing.compare(known);
        return Optional.of(listing);
    }

    /** The pages or blog posts of the space, without bodies. */
    private void list(ConfluenceClient client, Space space, ContentKind kind, int pageSize)
            throws IOException, InterruptedException {
        String url = "/api/v2/" + kind.segment();
        Map<String, String> query = new TreeMap<>(Map.of("space-id", space.getId(), "limit",
                String.valueOf(pageSize)));
        CursorGuard guard = new CursorGuard("GET /" + kind.segment() + " (access)");
        while (url != null) {
            ResultPage page = client.getPage(url, query);
            for (JsonNode node : page.body().path("results")) {
                String id = node.path("id").asString("");
                if (id.isEmpty()) {
                    continue;
                }
                Item item = new Item(kind.wire());
                item.owner = node.path("ownerId").asString(node.path("authorId").asString(""));
                item.parent = node.path("parentId").asString("");
                add(accountIds, item.owner);
                add(accountIds, node.path("authorId").asString(""));
                items.put(id, item);
            }
            url = guard.check(page.nextUrl());
            query = Map.of();
        }
    }

    /** Adds what a search shows of the items it finds; one the v2 lists do not hold is left out unless of the tree. */
    private void search(ConfluenceClient client, String cql) throws IOException, InterruptedException {
        String url = SEARCH;
        Map<String, String> query = new TreeMap<>(Map.of("cql", cql, "expand", EXPAND, "limit",
                String.valueOf(SEARCH_LIMIT)));
        CursorGuard guard = new CursorGuard("GET " + SEARCH);
        while (url != null) {
            ResultPage page = client.getPage(url, query);
            for (JsonNode node : ConfluenceClient.requireResults(page.body(), SEARCH)) {
                found(node);
            }
            url = guard.check(page.nextUrl());
            query = Map.of();
        }
    }

    private void found(JsonNode node) {
        String id = node.path("id").asString("");
        ContentKind kind = ContentKind.ofWire(node.path("type").asString("")).orElse(null);
        if (id.isEmpty() || kind == null) {
            return;
        }
        Item item = items.get(id);
        if (item == null) {
            if (!kind.tree()) {
                return;
            }
            item = new Item(kind.wire());
            JsonNode ancestors = node.path("ancestors");
            item.parent = ancestors.isEmpty() ? "" : ancestors.get(ancestors.size() - 1).path("id").asString("");
            item.version = node.path("version").path("number").asString("?");
            items.put(id, item);
        }
        item.restricted = restricted(node);
    }

    /** The users and groups each operation is restricted to; null when the answer does not hold all of them. */
    private Set<String> restricted(JsonNode node) {
        Set<String> restricted = new TreeSet<>();
        for (String operation : List.of("read", "update")) {
            JsonNode lists = node.path("restrictions").path(operation).path("restrictions");
            for (String principals : List.of("user", "group")) {
                JsonNode list = lists.path(principals);
                if (!list.path("results").isArray() || list.path("_links").has("next")
                        || list.path("size").asInt(0) >= list.path("limit").asInt(Integer.MAX_VALUE)) {
                    return null;
                }
                boolean user = principals.equals("user");
                for (JsonNode principal : list.path("results")) {
                    String id = principal.path(user ? "accountId" : "id").asString("");
                    if (id.isEmpty()) {
                        return null;
                    }
                    (user ? accountIds : groupIds).add(id);
                    restricted.add(operation + "/" + principals + "/" + id);
                }
            }
        }
        return restricted;
    }

    /**
     * Searches again by id for the parents the first search left out: the
     * access of all that is below an item depends on it, and a search can
     * leave an item out for a moment.
     */
    private void searchLeftOut(ConfluenceClient client) throws IOException, InterruptedException {
        List<String> leftOut = items.values().stream().map(item -> item.parent).distinct()
                .filter(id -> !id.isEmpty() && (!items.containsKey(id) || items.get(id).restricted == null)).toList();
        for (int from = 0; from < leftOut.size(); from += IDS_PER_SEARCH) {
            search(client, "id in (" + String.join(", ",
                    leftOut.subList(from, Math.min(leftOut.size(), from + IDS_PER_SEARCH))) + ")");
        }
    }

    private static void add(Set<String> ids, String id) {
        if (!id.isEmpty()) {
            ids.add(id);
        }
    }

    /** Finds the buckets of the pass before that hold something else now. */
    private void compare(ByteString known) {
        Set<String> walking = new HashSet<>();
        items.keySet().forEach(id -> digest(id, walking));
        knownBuckets = known.size() / DIGEST_BYTES;
        if (knownBuckets > 0) {
            ByteString now = digests(knownBuckets);
            for (int bucket = 0; bucket < knownBuckets; bucket++) {
                ByteString before = known.substring(bucket * DIGEST_BYTES, (bucket + 1) * DIGEST_BYTES);
                if (before.equals(ByteString.copyFrom(NEVER))
                        || !before.equals(now.substring(bucket * DIGEST_BYTES, (bucket + 1) * DIGEST_BYTES))) {
                    changed.add(bucket);
                }
            }
        }
    }

    /** The digest of an item's own access and that of all above it; null when the listings do not show it in full. */
    private byte[] digest(String id, Set<String> walking) {
        if (digests.containsKey(id)) {
            return digests.get(id);
        }
        Item item = items.get(id);
        if (item == null || item.restricted == null || !walking.add(id)) {
            return null;
        }
        byte[] above = item.parent.isEmpty() ? NEVER : digest(item.parent, walking);
        walking.remove(id);
        byte[] digest = null;
        if (above != null) {
            MessageDigest sha = Sha256.digest();
            salt.asReadOnlyByteBufferList().forEach(sha::update);
            sha.update(above);
            update(sha, Stream.concat(Stream.of(id, item.type, item.owner), item.restricted.stream()).toList());
            digest = sha.digest();
        }
        digests.put(id, digest);
        return digest;
    }

    private static void update(MessageDigest sha, Collection<String> texts) {
        for (String text : texts) {
            byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
            sha.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).flip());
            sha.update(bytes);
        }
    }

    private static int bucket(String id, int buckets) {
        MessageDigest sha = Sha256.digest();
        return ByteBuffer.wrap(sha.digest(id.getBytes(StandardCharsets.UTF_8))).getInt() & (buckets - 1);
    }

    /** The digests of all buckets; those with an item whose access is not known in full match nothing. */
    private ByteString digests(int buckets) {
        Map<Integer, Set<String>> filled = new HashMap<>();
        items.keySet().forEach(id -> filled.computeIfAbsent(bucket(id, buckets), bucket -> new TreeSet<>()).add(id));
        ByteBuffer all = ByteBuffer.allocate(buckets * DIGEST_BYTES);
        for (int bucket = 0; bucket < buckets; bucket++) {
            all.put(digest(filled.getOrDefault(bucket, Set.of())));
        }
        return ByteString.copyFrom(all.flip());
    }

    private byte[] digest(Set<String> bucket) {
        MessageDigest sha = Sha256.digest();
        for (String id : bucket) {
            byte[] digest = digests.get(id);
            if (digest == null || unread.contains(id)) {
                return NEVER;
            }
            sha.update(digest);
            update(sha, List.of(items.get(id).version));
        }
        return Arrays.copyOf(sha.digest(), DIGEST_BYTES);
    }

    private boolean unchanged(String id) {
        return knownBuckets > 0 && digests.get(id) != null && !changed.contains(bucket(id, knownBuckets));
    }

    /**
     * The items of a kind whose access may have changed since the pass before, and those of the
     * tree whose version did.
     *
     * @param kind the kind
     * @return their ids, all of the kind when nothing is known of the pass before
     */
    List<String> changed(ContentKind kind) {
        return items.entrySet().stream()
                .filter(item -> item.getValue().type.equals(kind.wire()) && !unchanged(item.getKey()))
                .map(Map.Entry::getKey).toList();
    }

    /**
     * Notes that the access of an item was not read in full, so that the next pass reads it again.
     *
     * @param id the item
     */
    void incomplete(String id) {
        unread.add(id);
    }

    /**
     * The groups the items are restricted to.
     *
     * @return their ids
     */
    Set<String> groupIds() {
        return groupIds;
    }

    /**
     * The users the items are restricted to, and the owners and authors of the pages and blog posts.
     *
     * @return their account ids
     */
    Set<String> accountIds() {
        return accountIds;
    }

    /**
     * What the next pass compares with, taken once the pass has read the access of the items it had to.
     *
     * @return the digests of the buckets
     */
    ByteString digests() {
        return digests(Math.min(MAX_BUCKETS, Integer.highestOneBit(Math.max(1, items.size() / ITEMS_PER_BUCKET))));
    }
}
