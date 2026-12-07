package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.Database;
import ai.pipestream.confluence.v1.Folder;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.SmartLink;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.Whiteboard;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The spaces, pages, blog posts, whiteboards, databases, folders, Smart
 * Links, comments and attachments a change feed knows to exist, and the
 * deletes that follow when its passes list their scope in full without them.
 *
 * <p>An item is known once a pass's listing has shown it, or once the feed
 * has sent an upsert of it. A sent delete forgets it. Each pass collects
 * what its listings showed in a {@link Pass}. When the pass has listed
 * everything it covers, {@link #plan} compares: a known item the pass would
 * have listed and did not becomes a suspect; a suspect that the next pass
 * which checks it does not list either is <em>due</em>. A due item is
 * deleted only once a direct read confirms it ({@link Candidate}): the read
 * answers 404 or 403 (the service user may not view it, which a
 * security-trimmed index treats as deleted), or a status outside
 * {@code current} and {@code archived}; a page, blog post or tree item of a
 * confirmed space, and a comment or attachment of a confirmed page or blog
 * post, are confirmed with it. A read that shows the item exists clears it.
 * A due item whose read fails, or that the pass's read budget
 * ({@link Settings#confirmReads}) does not reach, stays a suspect for a later
 * pass.</p>
 *
 * <p>A listed item the inventory does not know, after its first pass, is a
 * repair ({@link Plan#repairs}): an item this feed deleted that is listed
 * again, an item restored, moved into the scope or made visible again. It
 * is read again and sent as an upsert, at most {@link Settings#repairReads}
 * per pass; until then it stays unknown, so a later pass tries again. A
 * comment or attachment is a repair only under a page or blog post whose
 * comments and attachments (or inline comments) an earlier pass listed, so
 * the first listing of a page learns its comments without reading them.
 * Reads of due items and of repairs are spent in the order of their last
 * read, items never read first, so each one is read within a bounded number
 * of passes whatever the others answer. A live doc is never deleted by
 * absence: the v2 page listing does not document whether it lists live
 * docs.</p>
 *
 * <p>An inventory outlives the stream that used it: {@link
 * ConfluenceChangeGrpcService} keeps one per connection and space scope, so
 * a stream opened again after a failure or a disconnect goes on with the same
 * suspects. A pass of another site, account or space allowlist than the
 * first ({@link #pinScope}) starts the inventory again. More tracked ids
 * than {@link Settings#maxIds} turn deletes by absence off for the
 * inventory.</p>
 *
 * <p>Pages and blog posts are listed space by space in every pass, and the
 * non-page tree below every page; spaces come from the space listing. The
 * root comments and attachments of a page or blog post are listed when the
 * pass crawls it in full, and otherwise when it falls in the pass's window:
 * at most {@link Settings#window} pages and blog posts per pass, in id
 * order, continuing where the previous pass stopped; for a page or blog post
 * the pass crawled in full the window lists only its inline comments. Inline
 * comments count as listed in full only from the window's listing, which
 * names every resolution status. Comment replies are not tracked.</p>
 *
 * <p>The state lives in memory. Thread-safe.</p>
 */
final class ContentInventory {

    /** Environment variable for {@link Settings#enabled}: {@code on} (default) or {@code off}. */
    static final String ENV_ENABLED = "CONFLUENCE_DELETES_BY_ABSENCE";
    /** Environment variable for {@link Settings#window}. */
    static final String ENV_RECONCILE_CONTAINERS = "CONFLUENCE_RECONCILE_CONTAINERS";
    /** Environment variable for {@link Settings#confirmReads}. */
    static final String ENV_CONFIRM_READS = "CONFLUENCE_DELETE_CONFIRM_READS";
    /** Environment variable for {@link Settings#repairReads}. */
    static final String ENV_REPAIR_READS = "CONFLUENCE_REPAIR_READS";
    /** Environment variable for {@link Settings#maxIds}. */
    static final String ENV_MAX_IDS = "CONFLUENCE_RECONCILE_MAX_IDS";
    /** Environment variable for {@link Settings#idle}, in minutes. */
    static final String ENV_IDLE_MINUTES = "CONFLUENCE_INVENTORY_IDLE_MINUTES";

    /** Default for {@link #ENV_RECONCILE_CONTAINERS}. */
    static final int DEFAULT_RECONCILE_CONTAINERS = 100;
    /** Default for {@link #ENV_CONFIRM_READS}. */
    static final int DEFAULT_CONFIRM_READS = 200;
    /** Default for {@link #ENV_REPAIR_READS}. */
    static final int DEFAULT_REPAIR_READS = 200;
    /** Default for {@link #ENV_MAX_IDS}. */
    static final long DEFAULT_MAX_IDS = 2_000_000L;
    /** Default for {@link #ENV_IDLE_MINUTES}: one day. */
    static final Duration DEFAULT_IDLE = Duration.ofDays(1);

    /**
     * How an inventory works.
     *
     * @param enabled whether passes find deletes by absence at all
     * @param window the most pages and blog posts per pass whose comments and
     *        attachments are listed although the pass did not crawl them in
     *        full; at least 1
     * @param confirmReads the most direct reads one pass makes to confirm
     *        due deletes; at least 1
     * @param repairReads the most items one pass reads again to repair; at least 1
     * @param maxIds the most ids one inventory tracks; at least 1
     * @param idle how long an inventory no stream uses is kept; positive
     */
    record Settings(boolean enabled, int window, int confirmReads, int repairReads, long maxIds,
            Duration idle) {

        /** The settings used when the environment sets none. */
        static final Settings DEFAULTS = new Settings(true, DEFAULT_RECONCILE_CONTAINERS,
                DEFAULT_CONFIRM_READS, DEFAULT_REPAIR_READS, DEFAULT_MAX_IDS, DEFAULT_IDLE);

        /** Validates the fields. */
        Settings {
            if (window < 1) {
                throw new IllegalArgumentException(ENV_RECONCILE_CONTAINERS + " must be at least 1");
            }
            if (confirmReads < 1) {
                throw new IllegalArgumentException(ENV_CONFIRM_READS + " must be at least 1");
            }
            if (repairReads < 1) {
                throw new IllegalArgumentException(ENV_REPAIR_READS + " must be at least 1");
            }
            if (maxIds < 1) {
                throw new IllegalArgumentException(ENV_MAX_IDS + " must be at least 1");
            }
            Objects.requireNonNull(idle, "idle");
            if (!idle.isPositive()) {
                throw new IllegalArgumentException(ENV_IDLE_MINUTES + " must be at least 1");
            }
        }

        /** These settings with another read budget for confirmations and repairs. */
        Settings withReads(int confirm, int repair) {
            return new Settings(enabled, window, confirm, repair, maxIds, idle);
        }

        /** These settings with another id limit. */
        Settings withMaxIds(long limit) {
            return new Settings(enabled, window, confirmReads, repairReads, limit, idle);
        }

        /** These settings with deletes by absence turned on or off. */
        Settings withEnabled(boolean on) {
            return new Settings(on, window, confirmReads, repairReads, maxIds, idle);
        }

        /**
         * Reads the settings from an environment; an unset or blank variable
         * keeps its default.
         *
         * @throws IllegalArgumentException when a variable is not a valid value
         */
        static Settings fromEnvironment(Map<String, String> env) {
            String enabled = env.getOrDefault(ENV_ENABLED, "");
            boolean on = switch (enabled.trim().toLowerCase(Locale.ROOT)) {
                case "", "on" -> true;
                case "off" -> false;
                default -> throw new IllegalArgumentException(ENV_ENABLED
                        + " must be on or off (got \"" + enabled + "\")");
            };
            return new Settings(on,
                    (int) number(env, ENV_RECONCILE_CONTAINERS, DEFAULT_RECONCILE_CONTAINERS, true),
                    (int) number(env, ENV_CONFIRM_READS, DEFAULT_CONFIRM_READS, true),
                    (int) number(env, ENV_REPAIR_READS, DEFAULT_REPAIR_READS, true),
                    number(env, ENV_MAX_IDS, DEFAULT_MAX_IDS, false),
                    Duration.ofMinutes(number(env, ENV_IDLE_MINUTES, DEFAULT_IDLE.toMinutes(),
                            false)));
        }

        private static long number(Map<String, String> env, String name, long fallback,
                boolean intRange) {
            String value = env.get(name);
            if (value == null || value.isBlank()) {
                return fallback;
            }
            try {
                long parsed = Long.parseLong(value.trim());
                if (intRange && (parsed > Integer.MAX_VALUE || parsed < Integer.MIN_VALUE)) {
                    throw new NumberFormatException(value);
                }
                return parsed;
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(name + " must be a whole number (got \"" + value
                        + "\")");
            }
        }
    }

    /** What kind of item an id names. */
    enum Kind {
        /** A space. */
        SPACE,
        /** A page. */
        PAGE,
        /** A blog post. */
        BLOG_POST,
        /** A whiteboard. */
        WHITEBOARD,
        /** A database. */
        DATABASE,
        /** A folder. */
        FOLDER,
        /** A Smart Link in the content tree. */
        EMBED,
        /** A root footer comment of a page or blog post. */
        FOOTER_COMMENT,
        /** A root inline comment of a page or blog post. */
        INLINE_COMMENT,
        /** An attachment of a page or blog post. */
        ATTACHMENT;

        /** Whether this kind is found by the walk of the non-page tree. */
        boolean tree() {
            return this == WHITEBOARD || this == DATABASE || this == FOLDER || this == EMBED;
        }

        /** Whether this kind hangs under a page or blog post. */
        boolean child() {
            return this == FOOTER_COMMENT || this == INLINE_COMMENT || this == ATTACHMENT;
        }

        /** The kind of a tree node type as the v2 routes name it; {@code null} for others. */
        static Kind ofTreeType(String type) {
            return switch (type) {
                case "whiteboard" -> WHITEBOARD;
                case "database" -> DATABASE;
                case "folder" -> FOLDER;
                case "embed" -> EMBED;
                default -> null;
            };
        }

        /** The tree node type the v2 routes use for a tree kind. */
        String treeType() {
            return switch (this) {
                case WHITEBOARD -> "whiteboard";
                case DATABASE -> "database";
                case FOLDER -> "folder";
                case EMBED -> "embed";
                default -> throw new IllegalStateException(this + " is not a tree kind");
            };
        }
    }

    /**
     * A page or blog post whose comments and attachments a pass lists.
     *
     * @param id the content id
     * @param blogPost true for a blog post
     * @param inlineOnly true when the pass crawled it in full, so only its
     *        inline comments are listed
     */
    record Container(String id, boolean blogPost, boolean inlineOnly) {
    }

    /**
     * A known page, blog post or tree item.
     *
     * @param kind what it is
     * @param spaceId the space it was last seen in; empty when not known
     * @param live true for a live doc, which is never deleted by absence
     */
    private record Item(Kind kind, String spaceId, boolean live) {
    }

    /**
     * A listed item the inventory does not know: read it again and send it.
     *
     * @param id its id
     * @param kind what it is
     */
    record Repair(String id, Kind kind) {
    }

    /**
     * A due item: missed by two checks in a row, deleted once confirmed.
     *
     * @param id its id
     * @param kind what it is
     * @param spaceId for a page, blog post or tree item the space it was
     *        last seen in (a confirmed delete of that space confirms it); for
     *        a space its key
     * @param container the page or blog post it belongs to (comments and
     *        attachments); a confirmed delete of that page or blog post
     *        confirms it
     * @param followsOnly true when only its container's delete may confirm
     *        it: it is not due on its own, its container is
     */
    record Candidate(String id, Kind kind, String spaceId, String container, boolean followsOnly) {

        /** What a delete of this item names: its id and, where known, its space. */
        ConfluenceEntity.Builder identity() {
            ConfluenceEntity.Builder entity = ConfluenceEntity.newBuilder().setEntityId(id);
            return switch (kind) {
                case SPACE -> entity.setSpace(Space.newBuilder().setId(id).setKey(spaceId));
                case PAGE -> entity.setPage(Page.newBuilder().setId(id).setSpaceId(spaceId));
                case BLOG_POST -> entity.setBlogPost(BlogPost.newBuilder().setId(id)
                        .setSpaceId(spaceId));
                case WHITEBOARD -> entity.setWhiteboard(Whiteboard.newBuilder().setId(id)
                        .setSpaceId(spaceId));
                case DATABASE -> entity.setDatabase(Database.newBuilder().setId(id)
                        .setSpaceId(spaceId));
                case FOLDER -> entity.setFolder(Folder.newBuilder().setId(id).setSpaceId(spaceId));
                case EMBED -> entity.setSmartLink(SmartLink.newBuilder().setId(id)
                        .setSpaceId(spaceId));
                case FOOTER_COMMENT -> entity.setComment(Comment.newBuilder().setId(id)
                        .setKind(CommentKind.COMMENT_KIND_FOOTER));
                case INLINE_COMMENT -> entity.setComment(Comment.newBuilder().setId(id)
                        .setKind(CommentKind.COMMENT_KIND_INLINE));
                case ATTACHMENT -> entity.setAttachment(Attachment.newBuilder().setId(id));
            };
        }
    }

    /**
     * What a finished pass leads to, before its reads.
     *
     * @param pass the listings of the pass
     * @param candidates the due items, in the order to read them: by last
     *        read, never read first, then spaces before content before
     *        comments and attachments; the items due only through their
     *        container last
     * @param repairs the listed items to read again and send, in the same
     *        order of last read
     * @param suspects the suspects after the pass, the due items included
     */
    record Plan(Pass pass, List<Candidate> candidates, List<Repair> repairs, Set<String> suspects) {
    }

    /**
     * What the reads of a plan showed.
     *
     * @param deleted the candidates confirmed deleted (to be sent as deletes)
     * @param existing the candidates a read showed to exist
     * @param held the candidates not confirmed this pass (a failed read, or
     *        past the read budget); they stay suspects
     * @param repaired the repairs done: read and sent, or read and found
     *        deleted or not viewable (404, 403)
     * @param read the ids read this pass, for the order of later reads
     */
    record Outcome(List<Candidate> deleted, Set<String> existing, List<Candidate> held,
            Set<String> repaired, Set<String> read) {

        /** An outcome of no reads. */
        static Outcome none() {
            return new Outcome(List.of(), Set.of(), List.of(), Set.of(), Set.of());
        }
    }

    private final Settings settings;
    /** The key of each known space, by space id. */
    private final Map<String, String> spaces = new HashMap<>();
    /** Pages, blog posts and tree items, by id. */
    private final Map<String, Item> content = new HashMap<>();
    /** The comments and attachments of each page or blog post, by container id. */
    private final Map<String, Map<String, Kind>> children = new HashMap<>();
    /** The container of each known comment and attachment. */
    private final Map<String, String> containerOf = new HashMap<>();
    /** The pages and blog posts whose footer comments and attachments a pass listed. */
    private final Set<String> listedContainers = new HashSet<>();
    /** The pages and blog posts whose inline comments a pass listed in full. */
    private final Set<String> inlineContainers = new HashSet<>();
    /** The ids a completed pass that checked them did not list. */
    private final Set<String> suspects = new HashSet<>();
    /** The repairs of the last pass not done yet. */
    private final Set<String> pendingRepairs = new HashSet<>();
    /** The pass each due item or repair was last read in. */
    private final Map<String, Long> lastRead = new HashMap<>();
    /** The passes applied since the inventory started. */
    private long passes;
    /** The site, account and allowlist of the first pass; {@code null} before it. */
    private String scope;
    /** The id the next window starts after. */
    private String windowAfter = "";
    /** Whether the id limit turned deletes by absence off. */
    private boolean overLimit;
    /** How many due deletes the last pass held. */
    private int lastHeld;

    /**
     * Creates an empty inventory.
     *
     * @param settings the window, read budgets and limits
     */
    ContentInventory(Settings settings) {
        this.settings = Objects.requireNonNull(settings, "settings");
    }

    /** The settings of this inventory. */
    Settings settings() {
        return settings;
    }

    /** Whether passes find deletes by absence: turned on, and the id limit not passed. */
    synchronized boolean active() {
        return settings.enabled() && !overLimit;
    }

    /** Whether the id limit turned deletes by absence off. */
    synchronized boolean overLimit() {
        return overLimit;
    }

    /** How many due deletes the last pass held (their confirming read failed or was not reached). */
    synchronized int lastHeld() {
        return lastHeld;
    }

    /** How many repairs the last pass left for a later one (read failed or not reached). */
    synchronized int pendingRepairs() {
        return pendingRepairs.size();
    }

    /** Starts collecting the listings of one pass. */
    Pass begin() {
        return new Pass();
    }

    /**
     * Ties the inventory to the site, account and allowlist of its first
     * pass. When a later pass covers another one, everything known is
     * dropped and the inventory starts again from that pass.
     *
     * @return true when the scope changed and the inventory started again
     */
    synchronized boolean pinScope(String passScope) {
        if (scope == null) {
            scope = passScope;
            return false;
        }
        if (scope.equals(passScope)) {
            return false;
        }
        scope = passScope;
        clear();
        return true;
    }

    private void clear() {
        spaces.clear();
        content.clear();
        children.clear();
        containerOf.clear();
        listedContainers.clear();
        inlineContainers.clear();
        suspects.clear();
        pendingRepairs.clear();
        lastRead.clear();
        windowAfter = "";
        passes = 0;
    }

    /**
     * Learns from one change the feed sent: an upsert of a space, page, blog
     * post, tree item, root comment or attachment of a page or blog post
     * makes it known and clears it as a suspect; a delete forgets it.
     */
    synchronized void sent(ConfluenceChange change) {
        ConfluenceEntity entity = change.getEntity();
        String id = entity.getEntityId();
        Kind kind = kindOf(entity);
        if (change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE) {
            forget(id);
            return;
        }
        if (change.getOperation() != ChangeOperation.CHANGE_OPERATION_UPSERT || kind == null) {
            return;
        }
        suspects.remove(id);
        switch (kind) {
            case SPACE -> spaces.put(id, entity.getSpace().getKey());
            case PAGE -> content.put(id, new Item(Kind.PAGE, entity.getPage().getSpaceId(),
                    "live".equals(entity.getPage().getSubtype())));
            case BLOG_POST -> content.put(id,
                    new Item(Kind.BLOG_POST, entity.getBlogPost().getSpaceId(), false));
            case WHITEBOARD -> content.put(id,
                    new Item(kind, entity.getWhiteboard().getSpaceId(), false));
            case DATABASE -> content.put(id, new Item(kind, entity.getDatabase().getSpaceId(), false));
            case FOLDER -> content.put(id, new Item(kind, entity.getFolder().getSpaceId(), false));
            case EMBED -> content.put(id, new Item(kind, entity.getSmartLink().getSpaceId(), false));
            case FOOTER_COMMENT, INLINE_COMMENT -> {
                Comment comment = entity.getComment();
                if (comment.getParentCommentId().isEmpty()) {
                    learnChild(container(comment.getPageId(), comment.getBlogPostId()), id, kind);
                }
            }
            case ATTACHMENT -> {
                Attachment attachment = entity.getAttachment();
                learnChild(container(attachment.getPageId(), attachment.getBlogPostId()), id,
                        Kind.ATTACHMENT);
            }
        }
    }

    /** The kind of an entity this inventory tracks; {@code null} for others. */
    private static Kind kindOf(ConfluenceEntity entity) {
        return switch (entity.getEntityCase()) {
            case SPACE -> Kind.SPACE;
            case PAGE -> Kind.PAGE;
            case BLOG_POST -> Kind.BLOG_POST;
            case WHITEBOARD -> Kind.WHITEBOARD;
            case DATABASE -> Kind.DATABASE;
            case FOLDER -> Kind.FOLDER;
            case SMART_LINK -> Kind.EMBED;
            case COMMENT -> entity.getComment().getKind() == CommentKind.COMMENT_KIND_INLINE
                    ? Kind.INLINE_COMMENT : Kind.FOOTER_COMMENT;
            case ATTACHMENT -> Kind.ATTACHMENT;
            default -> null;
        };
    }

    private static String container(String pageId, String blogPostId) {
        return !pageId.isEmpty() ? pageId : blogPostId;
    }

    private void learnChild(String container, String id, Kind kind) {
        if (container.isEmpty()) {
            return;
        }
        String before = containerOf.put(id, container);
        if (before != null && !before.equals(container)) {
            Map<String, Kind> old = children.get(before);
            if (old != null) {
                old.remove(id);
            }
        }
        children.computeIfAbsent(container, k -> new HashMap<>()).put(id, kind);
    }

    private void forget(String id) {
        spaces.remove(id);
        content.remove(id);
        suspects.remove(id);
        listedContainers.remove(id);
        inlineContainers.remove(id);
        Map<String, Kind> own = children.remove(id);
        if (own != null) {
            own.keySet().forEach(child -> {
                if (id.equals(containerOf.get(child))) {
                    containerOf.remove(child);
                    suspects.remove(child);
                }
            });
        }
        String container = containerOf.remove(id);
        if (container != null) {
            Map<String, Kind> siblings = children.get(container);
            if (siblings != null) {
                siblings.remove(id);
            }
        }
    }

    /** Whether {@code id} is known, of any kind. */
    synchronized boolean knows(String id) {
        return spaces.containsKey(id) || content.containsKey(id) || containerOf.containsKey(id);
    }

    /** Whether {@code id} is a suspect: a pass that checked it did not list it. */
    synchronized boolean suspects(String id) {
        return suspects.contains(id);
    }

    /** How many ids the inventory tracks. */
    synchronized long size() {
        return (long) spaces.size() + content.size() + containerOf.size() + suspects.size()
                + listedContainers.size() + inlineContainers.size() + pendingRepairs.size()
                + lastRead.size();
    }

    /** The order of reads: never read first, then the longest ago. */
    private Comparator<String> byLastRead() {
        return Comparator.comparingLong(id -> lastRead.getOrDefault(id, -1L));
    }

    /**
     * What {@code pass} leads to: the due items (missed by this pass and by
     * the pass before that checked them), the repairs (listed items the
     * inventory does not know, from its second pass on) and the new
     * suspects. The inventory does not change until {@link #apply}. When the
     * ids to track would pass {@link Settings#maxIds}, deletes by absence
     * turn off for this inventory, its state is dropped and the plan is
     * empty.
     *
     * @param pass the listings of a pass that ended without a failure
     * @throws IllegalStateException when the pass was not {@linkplain Pass#finish finished}
     */
    synchronized Plan plan(Pass pass) {
        if (!pass.finished) {
            throw new IllegalStateException("the pass did not list everything it covers");
        }
        if (size() + pass.newIds(this) > settings.maxIds()) {
            overLimit = true;
            clear();
            return new Plan(pass, List.of(), List.of(), Set.of());
        }
        Set<String> nextSuspects = new HashSet<>(suspects);
        List<Candidate> due = new ArrayList<>();
        List<Candidate> follows = new ArrayList<>();
        Set<String> dueContainers = new HashSet<>();
        for (Map.Entry<String, String> space : new TreeMap<>(spaces).entrySet()) {
            if (check(space.getKey(), pass.spaces.containsKey(space.getKey()), nextSuspects)) {
                due.add(new Candidate(space.getKey(), Kind.SPACE, space.getValue(), "", false));
            }
        }
        for (Map.Entry<String, Item> entry : new TreeMap<>(content).entrySet()) {
            String id = entry.getKey();
            Item item = entry.getValue();
            boolean tree = item.kind().tree();
            boolean listed = tree ? pass.tree.containsKey(id) : pass.content.containsKey(id);
            if (item.live() || tree && !pass.treeComplete && !listed) {
                continue;
            }
            if (check(id, listed, nextSuspects)) {
                due.add(new Candidate(id, item.kind(), item.spaceId(), "", false));
                if (!tree) {
                    dueContainers.add(id);
                }
            }
        }
        for (String container : new TreeSet<>(children.keySet())) {
            Map<String, Kind> listing = pass.children.get(container);
            for (Map.Entry<String, Kind> child : new TreeMap<>(children.get(container)).entrySet()) {
                String id = child.getKey();
                if (!container.equals(containerOf.get(id))) {
                    continue;
                }
                boolean listed = pass.childIds.containsKey(id);
                boolean checked = listed || listing != null && (child.getValue()
                        != Kind.INLINE_COMMENT || pass.inlineComplete.contains(container));
                if (checked && check(id, listed, nextSuspects)) {
                    due.add(new Candidate(id, child.getValue(), "", container, false));
                } else if (!listed && dueContainers.contains(container)) {
                    follows.add(new Candidate(id, child.getValue(), "", container, true));
                }
            }
        }
        Comparator<Candidate> order = Comparator.<Candidate, String>comparing(Candidate::id,
                byLastRead()).thenComparing(Candidate::kind).thenComparing(Candidate::id);
        due.sort(order);
        due.addAll(follows);
        List<Repair> repairs = passes == 0 ? List.of() : repairs(pass);
        return new Plan(pass, due, repairs, nextSuspects);
    }

    /** The listed items the inventory does not know, in the order of last read. */
    private List<Repair> repairs(Pass pass) {
        List<Repair> out = new ArrayList<>();
        pass.spaces.keySet().forEach(id -> {
            if (!spaces.containsKey(id)) {
                out.add(new Repair(id, Kind.SPACE));
            }
        });
        pass.content.forEach((id, item) -> {
            if (!content.containsKey(id)) {
                out.add(new Repair(id, item.kind()));
            }
        });
        pass.tree.forEach((id, item) -> {
            if (!content.containsKey(id)) {
                out.add(new Repair(id, item.kind()));
            }
        });
        pass.childIds.forEach((id, listing) -> {
            if (containerOf.containsKey(id)) {
                return;
            }
            boolean before = listing.kind() == Kind.INLINE_COMMENT
                    ? inlineContainers.contains(listing.container())
                    : listedContainers.contains(listing.container());
            if (before) {
                out.add(new Repair(id, listing.kind()));
            }
        });
        out.sort(Comparator.<Repair, String>comparing(Repair::id, byLastRead())
                .thenComparing(Repair::kind).thenComparing(Repair::id));
        return out;
    }

    /**
     * Records one check of a known item; whether it is due: this pass did not
     * list it and it is a suspect from an earlier check. A due item stays a
     * suspect until a confirmed delete forgets it or a listing clears it.
     */
    private static boolean check(String id, boolean listed, Set<String> nextSuspects) {
        if (listed) {
            nextSuspects.remove(id);
            return false;
        }
        return !nextSuspects.add(id);
    }

    /**
     * Applies a plan once its confirmed deletes were sent and its repairs
     * read: the deleted items are forgotten, the items a read showed to exist
     * are no longer suspects, the held items stay suspects, and the pass's
     * listings become the known state, except the repairs not done, which
     * stay unknown so that a later pass reads them.
     */
    synchronized void apply(Plan plan, Outcome outcome) {
        Pass pass = plan.pass();
        lastHeld = outcome.held().size();
        if (overLimit) {
            return;
        }
        passes++;
        suspects.clear();
        suspects.addAll(plan.suspects());
        suspects.removeAll(outcome.existing());
        outcome.deleted().forEach(item -> forget(item.id()));
        pendingRepairs.clear();
        plan.repairs().forEach(repair -> pendingRepairs.add(repair.id()));
        pendingRepairs.removeAll(outcome.repaired());
        pass.spaces.forEach((id, key) -> {
            if (!pendingRepairs.contains(id)) {
                spaces.put(id, key);
            }
        });
        pass.content.forEach((id, item) -> {
            if (!pendingRepairs.contains(id)) {
                content.put(id, item);
            }
        });
        pass.tree.forEach((id, item) -> {
            if (!pendingRepairs.contains(id)) {
                content.put(id, item);
            }
        });
        for (Map.Entry<String, Map<String, Kind>> listed : pass.children.entrySet()) {
            String container = listed.getKey();
            Map<String, Kind> after = new HashMap<>(listed.getValue());
            after.keySet().removeAll(pendingRepairs);
            Map<String, Kind> before = children.remove(container);
            if (before != null) {
                // Known children this listing did not show stay until a check deletes them.
                before.forEach((id, kind) -> {
                    if (suspects.contains(id) || kind == Kind.INLINE_COMMENT
                            && !pass.inlineComplete.contains(container)) {
                        after.putIfAbsent(id, kind);
                    }
                });
                before.keySet().forEach(id -> containerOf.remove(id, container));
            }
            after.forEach((id, kind) -> learnChild(container, id, kind));
            if (pass.footerComplete.contains(container)) {
                listedContainers.add(container);
            }
            if (pass.inlineComplete.contains(container)) {
                inlineContainers.add(container);
            }
        }
        for (String id : outcome.read()) {
            lastRead.put(id, passes);
        }
        lastRead.keySet().retainAll(union(suspects, pendingRepairs));
        if (pass.windowLast != null) {
            windowAfter = pass.windowLast;
        }
    }

    private static Set<String> union(Set<String> a, Set<String> b) {
        Set<String> both = new HashSet<>(a);
        both.addAll(b);
        return both;
    }

    /** The window of {@code pass}: see {@link Pass#window}. */
    private synchronized List<Container> window(Pass pass, Set<String> crawledInFull) {
        TreeSet<String> candidates = new TreeSet<>(pass.content.keySet());
        List<Container> out = new ArrayList<>();
        List<String> order = new ArrayList<>(candidates.tailSet(windowAfter, false));
        order.addAll(candidates.headSet(windowAfter, true));
        for (String id : order) {
            if (out.size() == settings.window()) {
                break;
            }
            out.add(new Container(id, pass.content.get(id).kind() == Kind.BLOG_POST,
                    crawledInFull.contains(id)));
        }
        pass.windowLast = out.isEmpty() ? null : out.getLast().id();
        return out;
    }

    /**
     * Where a pass listed a comment or attachment.
     *
     * @param kind what it is
     * @param container the page or blog post it was listed under
     */
    private record Listed(Kind kind, String container) {
    }

    /** The listings of one pass. Thread-safe; the crawler fills it from its workers. */
    final class Pass {
        /** The key of each space listed, by id. */
        private final Map<String, String> spaces = new ConcurrentHashMap<>();
        /** Pages and blog posts listed. */
        private final Map<String, Item> content = new ConcurrentHashMap<>();
        /** Tree items found. */
        private final Map<String, Item> tree = new ConcurrentHashMap<>();
        /** The comments and attachments of each page or blog post listed in full. */
        private final Map<String, Map<String, Kind>> children = new ConcurrentHashMap<>();
        /** The pages and blog posts whose footer comments and attachments were listed. */
        private final Set<String> footerComplete = ConcurrentHashMap.newKeySet();
        /** The pages and blog posts whose inline comments were listed with every resolution status. */
        private final Set<String> inlineComplete = ConcurrentHashMap.newKeySet();
        /** Every comment and attachment listed, with where. */
        private final Map<String, Listed> childIds = new ConcurrentHashMap<>();
        /** How many tree listings or tree node reads answered 404. */
        private final AtomicInteger treeMisses = new AtomicInteger();
        private volatile boolean finished;
        private volatile String windowLast;
        private volatile boolean treeComplete = true;

        private Pass() {
        }

        /** The spaces the pass covers, as the space listing answered them. */
        void spaces(Collection<Space> listed) {
            listed.forEach(space -> spaces.put(space.getId(), space.getKey()));
        }

        /**
         * A page or blog post a content listing of space {@code spaceId}
         * showed; {@code live} for a live doc.
         */
        void listed(String id, boolean blogPost, String spaceId, boolean live) {
            if (!id.isEmpty()) {
                content.put(id, new Item(blogPost ? Kind.BLOG_POST : Kind.PAGE, spaceId, live));
            }
        }

        /** A tree item the tree walk of space {@code spaceId} read. */
        void treeItem(String id, Kind kind, String spaceId) {
            if (!id.isEmpty() && kind != null && kind.tree()) {
                tree.put(id, new Item(kind, spaceId, false));
            }
        }

        /**
         * A tree listing or a tree node read answered 404, so the tree walk
         * did not see everything: the pass checks no tree item it did not find.
         */
        void treeIncomplete() {
            treeComplete = false;
            treeMisses.incrementAndGet();
        }

        /** How many tree listings or tree node reads answered 404 this pass. */
        int treeMisses() {
            return treeMisses.get();
        }

        /**
         * Listings of the root comments and attachments of one page or blog
         * post: {@code footerAndAttachments} when its footer comments and
         * attachments were listed in full, {@code inlineInFull} when its
         * inline comments were listed with every resolution status. A second
         * call for the same page or blog post adds to the first.
         */
        void children(String container, Collection<String> footer, Collection<String> inline,
                Collection<String> attachments, boolean footerAndAttachments,
                boolean inlineInFull) {
            Map<String, Kind> listed = new HashMap<>();
            footer.forEach(id -> listed.put(id, Kind.FOOTER_COMMENT));
            inline.forEach(id -> listed.put(id, Kind.INLINE_COMMENT));
            attachments.forEach(id -> listed.put(id, Kind.ATTACHMENT));
            listed.forEach((id, kind) -> childIds.put(id, new Listed(kind, container)));
            children.merge(container, listed, (a, b) -> {
                Map<String, Kind> both = new HashMap<>(a);
                both.putAll(b);
                return both;
            });
            if (footerAndAttachments) {
                footerComplete.add(container);
            }
            if (inlineInFull) {
                inlineComplete.add(container);
            }
        }

        /** How many ids this pass listed that {@code inventory} does not know yet. */
        private long newIds(ContentInventory inventory) {
            long count = 0;
            for (String id : spaces.keySet()) {
                count += inventory.spaces.containsKey(id) ? 0 : 1;
            }
            for (String id : content.keySet()) {
                count += inventory.content.containsKey(id) ? 0 : 1;
            }
            for (String id : tree.keySet()) {
                count += inventory.content.containsKey(id) ? 0 : 1;
            }
            for (String id : childIds.keySet()) {
                count += inventory.containerOf.containsKey(id) ? 0 : 1;
            }
            return count;
        }

        /**
         * The pages and blog posts listed this pass whose comments and
         * attachments the pass lists now: at most {@link Settings#window}, in
         * id order after the last one of the previous window, wrapping
         * around. For one in {@code crawledInFull} only the inline comments
         * are listed.
         */
        List<Container> window(Set<String> crawledInFull) {
            return ContentInventory.this.window(this, crawledInFull);
        }

        /** Every listing of the pass completed. */
        void finish() {
            finished = true;
        }
    }
}
