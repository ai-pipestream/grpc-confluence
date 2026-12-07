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
import io.grpc.Status;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The spaces, pages, blog posts, whiteboards, databases, folders, Smart
 * Links, comments and attachments one change stream knows to exist, and the
 * deletes that follow when its passes list their scope in full without them.
 *
 * <p>An item is known once a pass's listing has shown it, or once the stream
 * has sent an upsert of it (whiteboards, databases, folders and Smart Links
 * only from listings: the tree walk is the only way a pass finds them). A
 * sent delete forgets it. Each pass collects what its listings showed in a
 * {@link Pass}. When the pass has listed everything it covers, {@link #plan}
 * compares: a known item the pass would have listed and did not becomes a
 * suspect; a suspect that the next pass which checks it does not list
 * either is deleted; a suspect that is listed again is cleared. An item
 * this stream deleted (by absence or as a sent delete) that a later listing
 * shows again is read again and sent as an upsert ({@link Plan#repairs}).
 * A live doc is never deleted by absence: the v2 page listing does not
 * document whether it lists live docs.</p>
 *
 * <p>Guards, each failing the pass with {@code FAILED_PRECONDITION} and
 * deleting no item: a pass whose space listing is empty while spaces are
 * known; a pass that would delete more than
 * {@link Settings#maxDeletes(long)} of the known items; a pass of another
 * site, account or space allowlist than the stream's first
 * ({@link #pinScope}). More tracked ids than {@link Settings#maxIds} fail
 * the pass with {@code RESOURCE_EXHAUSTED}.</p>
 *
 * <p>Pages and blog posts are listed space by space in every pass, and the
 * non-page tree below every page; spaces come from the space listing. The
 * root comments and attachments of a page or blog post are listed when the
 * pass crawls it in full, and otherwise when it falls in the pass's window:
 * at most {@link Settings#window} other pages and blog posts per pass, in id
 * order, continuing where the previous pass stopped. Inline comments count
 * as listed in full only from the window's listing, which names every
 * resolution status. Comment replies are not tracked.</p>
 *
 * <p>The state lives in memory for the life of the stream. Thread-safe.</p>
 */
final class ContentInventory {

    /** Environment variable for {@link Settings#window}. */
    static final String ENV_RECONCILE_CONTAINERS = "CONFLUENCE_RECONCILE_CONTAINERS";
    /** Environment variable for {@link Settings#guardPercent}. */
    static final String ENV_DELETE_GUARD_PERCENT = "CONFLUENCE_DELETE_GUARD_PERCENT";
    /** Environment variable for {@link Settings#guardMinimum}. */
    static final String ENV_DELETE_GUARD_MIN = "CONFLUENCE_DELETE_GUARD_MIN";
    /** Environment variable for {@link Settings#maxIds}. */
    static final String ENV_MAX_IDS = "CONFLUENCE_RECONCILE_MAX_IDS";

    /** Default for {@link #ENV_RECONCILE_CONTAINERS}. */
    static final int DEFAULT_RECONCILE_CONTAINERS = 100;
    /** Default for {@link #ENV_DELETE_GUARD_PERCENT}. */
    static final int DEFAULT_DELETE_GUARD_PERCENT = 5;
    /** Default for {@link #ENV_DELETE_GUARD_MIN}. */
    static final int DEFAULT_DELETE_GUARD_MIN = 25;
    /** Default for {@link #ENV_MAX_IDS}. */
    static final long DEFAULT_MAX_IDS = 2_000_000L;

    /**
     * How a stream's inventory works.
     *
     * @param window the most pages and blog posts per pass whose comments and
     *        attachments are listed although the pass did not crawl them in
     *        full; at least 1
     * @param guardPercent the share of the known items, in percent, one pass
     *        may delete; 0 to 100
     * @param guardMinimum the deletes one pass may send whatever the share; at least 0
     * @param maxIds the most ids one stream tracks (known, suspected and
     *        deleted); at least 1
     */
    record Settings(int window, int guardPercent, int guardMinimum, long maxIds) {

        /** The settings used when the environment sets none. */
        static final Settings DEFAULTS = new Settings(DEFAULT_RECONCILE_CONTAINERS,
                DEFAULT_DELETE_GUARD_PERCENT, DEFAULT_DELETE_GUARD_MIN, DEFAULT_MAX_IDS);

        /** Validates the fields. */
        Settings {
            if (window < 1) {
                throw new IllegalArgumentException(ENV_RECONCILE_CONTAINERS + " must be at least 1");
            }
            if (guardPercent < 0 || guardPercent > 100) {
                throw new IllegalArgumentException(ENV_DELETE_GUARD_PERCENT
                        + " must be between 0 and 100");
            }
            if (guardMinimum < 0) {
                throw new IllegalArgumentException(ENV_DELETE_GUARD_MIN + " must not be negative");
            }
            if (maxIds < 1) {
                throw new IllegalArgumentException(ENV_MAX_IDS + " must be at least 1");
            }
        }

        /** The most deletes one pass may send when {@code known} items are known. */
        long maxDeletes(long known) {
            return Math.max(guardMinimum, (known * guardPercent + 99) / 100);
        }

        /**
         * Reads the settings from an environment; an unset or blank variable
         * keeps its default.
         *
         * @throws IllegalArgumentException when a variable is not a valid value
         */
        static Settings fromEnvironment(Map<String, String> env) {
            return new Settings(
                    (int) number(env, ENV_RECONCILE_CONTAINERS, DEFAULT_RECONCILE_CONTAINERS, true),
                    (int) number(env, ENV_DELETE_GUARD_PERCENT, DEFAULT_DELETE_GUARD_PERCENT, true),
                    (int) number(env, ENV_DELETE_GUARD_MIN, DEFAULT_DELETE_GUARD_MIN, true),
                    number(env, ENV_MAX_IDS, DEFAULT_MAX_IDS, false));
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
     */
    record Container(String id, boolean blogPost) {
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
     * An item a listing shows again after this stream deleted it.
     *
     * @param id its id
     * @param kind what it is
     */
    record Repair(String id, Kind kind) {
    }

    /**
     * What a finished pass leads to, before it is applied.
     *
     * @param pass the listings of the pass
     * @param deletes the identity of each item to delete, in order
     * @param repairs the items to read again and send as upserts
     * @param known how many items were known before the pass
     * @param suspects the suspects after the pass
     */
    record Plan(Pass pass, List<ConfluenceEntity.Builder> deletes, List<Repair> repairs,
            long known, Set<String> suspects) {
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
    /** The ids a completed pass that checked them did not list. */
    private final Set<String> suspects = new HashSet<>();
    /** What this stream deleted, oldest first; the oldest go first past the limit. */
    private final LinkedHashMap<String, Kind> deleted = new LinkedHashMap<>();
    /** The site, account and allowlist of the stream's first pass; {@code null} before it. */
    private String scope;
    /** The id the next window starts after. */
    private String windowAfter = "";

    /**
     * Creates an empty inventory.
     *
     * @param settings the window, guards and limit
     */
    ContentInventory(Settings settings) {
        this.settings = Objects.requireNonNull(settings, "settings");
    }

    /** The window, guards and limit of this inventory. */
    Settings settings() {
        return settings;
    }

    /** Starts collecting the listings of one pass. */
    Pass begin() {
        return new Pass();
    }

    /**
     * Ties the stream to the site, account and allowlist of its first pass.
     *
     * @throws io.grpc.StatusRuntimeException {@code FAILED_PRECONDITION} when
     *         a later pass covers another one
     */
    synchronized void pinScope(String passScope) {
        if (scope == null) {
            scope = passScope;
        } else if (!scope.equals(passScope)) {
            throw Status.FAILED_PRECONDITION.withDescription("deletes by absence: the connection's "
                    + "site, account or space allowlist changed while the stream ran, so what the "
                    + "stream knows would read as deleted; no item was deleted. Open the stream "
                    + "again to start from the new scope.").asRuntimeException();
        }
    }

    /**
     * Learns from one change the stream sent: an upsert of a space, page, blog
     * post, root comment or attachment of a page or blog post makes it known;
     * a delete forgets it and keeps it for repair.
     */
    synchronized void sent(ConfluenceChange change) {
        ConfluenceEntity entity = change.getEntity();
        String id = entity.getEntityId();
        Kind kind = kindOf(entity);
        if (change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE) {
            forget(id);
            if (kind != null) {
                remember(id, kind);
            }
            return;
        }
        if (change.getOperation() != ChangeOperation.CHANGE_OPERATION_UPSERT || kind == null) {
            return;
        }
        deleted.remove(id);
        switch (kind) {
            case SPACE -> spaces.put(id, entity.getSpace().getKey());
            case PAGE -> content.put(id, new Item(Kind.PAGE, entity.getPage().getSpaceId(),
                    "live".equals(entity.getPage().getSubtype())));
            case BLOG_POST -> content.put(id,
                    new Item(Kind.BLOG_POST, entity.getBlogPost().getSpaceId(), false));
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
            default -> {
                // Tree items are learned from listings only.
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
        Map<String, Kind> own = children.remove(id);
        if (own != null) {
            own.keySet().forEach(child -> {
                containerOf.remove(child);
                suspects.remove(child);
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

    /** Keeps a deleted id for repair; past a tenth of the id limit the oldest go first. */
    private void remember(String id, Kind kind) {
        deleted.remove(id);
        deleted.put(id, kind);
        long keep = Math.max(1, settings.maxIds() / 10);
        while (deleted.size() > keep) {
            deleted.remove(deleted.firstEntry().getKey());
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

    /** How many ids the inventory tracks: known, suspected and kept for repair. */
    synchronized long size() {
        return (long) spaces.size() + content.size() + containerOf.size() + suspects.size()
                + deleted.size();
    }

    /**
     * What {@code pass} leads to: the deletes (items neither this pass nor the
     * pass before that checked them listed), the repairs (items this stream
     * deleted that this pass lists) and the new suspects. The inventory does
     * not change until {@link #apply}.
     *
     * @param pass the listings of a pass that ended without a failure
     * @throws IllegalStateException when the pass was not {@linkplain Pass#finish finished}
     * @throws io.grpc.StatusRuntimeException {@code FAILED_PRECONDITION} when
     *         the pass listed no space while spaces are known, or would delete
     *         more than the guard allows; {@code RESOURCE_EXHAUSTED} when the
     *         ids to track would pass {@link Settings#maxIds}
     */
    synchronized Plan plan(Pass pass) {
        if (!pass.finished) {
            throw new IllegalStateException("the pass did not list everything it covers");
        }
        if (pass.spaces.isEmpty() && !spaces.isEmpty()) {
            throw Status.FAILED_PRECONDITION.withDescription("deletes by absence: Confluence listed "
                    + "no space while the stream knows " + spaces.size() + "; an empty space listing "
                    + "is not proof that every space is deleted, so no item was deleted. Check the "
                    + "service user's access, then open the stream again to start from what "
                    + "Confluence lists now.").asRuntimeException();
        }
        long known = (long) spaces.size() + content.size() + containerOf.size();
        Set<String> nextSuspects = new HashSet<>(suspects);
        List<ConfluenceEntity.Builder> gone = new ArrayList<>();
        Set<String> goneIds = new HashSet<>();
        for (Map.Entry<String, String> space : new TreeMap<>(spaces).entrySet()) {
            String id = space.getKey();
            if (check(id, pass.spaces.containsKey(id), nextSuspects)) {
                gone.add(ConfluenceEntity.newBuilder().setEntityId(id)
                        .setSpace(Space.newBuilder().setId(id).setKey(space.getValue())));
                goneIds.add(id);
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
                gone.add(identity(id, item.kind(), item.spaceId()));
                goneIds.add(id);
            }
        }
        for (String container : new TreeSet<>(children.keySet())) {
            boolean containerGone = goneIds.contains(container);
            Map<String, Kind> listing = pass.children.get(container);
            for (Map.Entry<String, Kind> child : new TreeMap<>(children.get(container)).entrySet()) {
                String id = child.getKey();
                boolean listed = pass.childIds.contains(id);
                if (containerGone && !listed) {
                    gone.add(identity(id, child.getValue(), ""));
                    nextSuspects.remove(id);
                    continue;
                }
                boolean checked = listed || listing != null && (child.getValue()
                        != Kind.INLINE_COMMENT || pass.inlineComplete.contains(container));
                if (checked && check(id, listed, nextSuspects)) {
                    gone.add(identity(id, child.getValue(), ""));
                }
            }
        }
        List<Repair> repairs = new ArrayList<>();
        for (Map.Entry<String, Kind> was : deleted.entrySet()) {
            if (pass.lists(was.getKey(), was.getValue())) {
                repairs.add(new Repair(was.getKey(), was.getValue()));
            }
        }
        long limit = settings.maxDeletes(known);
        if (gone.size() > limit) {
            throw Status.FAILED_PRECONDITION.withDescription("deletes by absence: this pass would "
                    + "delete " + gone.size() + " of the " + known + " items the stream knows, more "
                    + "than the " + limit + " that " + ENV_DELETE_GUARD_PERCENT + "="
                    + settings.guardPercent() + " and " + ENV_DELETE_GUARD_MIN + "="
                    + settings.guardMinimum() + " allow; no item was deleted. Check the service "
                    + "user's access; if the content is deleted in Confluence, open the stream "
                    + "again or raise the guard.").asRuntimeException();
        }
        long tracked = size() + pass.newIds(this);
        if (tracked > settings.maxIds()) {
            throw Status.RESOURCE_EXHAUSTED.withDescription("deletes by absence: the stream would "
                    + "track " + tracked + " ids, more than " + ENV_MAX_IDS + "="
                    + settings.maxIds() + "; raise it (about 250 bytes of heap per id)")
                    .asRuntimeException();
        }
        return new Plan(pass, gone, repairs, known, nextSuspects);
    }

    /**
     * Records one check of a known item; whether it is to be deleted: this
     * pass did not list it and it is a suspect from an earlier check.
     */
    private static boolean check(String id, boolean listed, Set<String> nextSuspects) {
        if (listed) {
            nextSuspects.remove(id);
            return false;
        }
        if (nextSuspects.remove(id)) {
            return true;
        }
        nextSuspects.add(id);
        return false;
    }

    /**
     * Applies a plan whose deletes were sent and whose repairs were read:
     * the deleted items are forgotten and kept for repair, and the pass's
     * listings become the known state.
     */
    synchronized void apply(Plan plan) {
        Pass pass = plan.pass();
        for (ConfluenceEntity.Builder item : plan.deletes()) {
            forget(item.getEntityId());
            Kind kind = kindOf(item.build());
            if (kind != null) {
                remember(item.getEntityId(), kind);
            }
        }
        suspects.clear();
        suspects.addAll(plan.suspects());
        plan.repairs().forEach(repair -> deleted.remove(repair.id()));
        spaces.putAll(pass.spaces);
        content.putAll(pass.content);
        content.putAll(pass.tree);
        for (Map.Entry<String, Map<String, Kind>> listed : pass.children.entrySet()) {
            String container = listed.getKey();
            Map<String, Kind> after = new HashMap<>(listed.getValue());
            Map<String, Kind> before = children.remove(container);
            if (before != null) {
                // Known children this listing did not show stay until a check deletes them.
                before.forEach((id, kind) -> {
                    if (suspects.contains(id) || kind == Kind.INLINE_COMMENT
                            && !pass.inlineComplete.contains(container)) {
                        after.putIfAbsent(id, kind);
                    }
                });
                before.keySet().forEach(containerOf::remove);
            }
            after.forEach((id, kind) -> learnChild(container, id, kind));
        }
        if (pass.windowLast != null) {
            windowAfter = pass.windowLast;
        }
    }

    /** What a delete of an item names: its id and, where known, its space. */
    private static ConfluenceEntity.Builder identity(String id, Kind kind, String space) {
        ConfluenceEntity.Builder entity = ConfluenceEntity.newBuilder().setEntityId(id);
        return switch (kind) {
            case SPACE -> entity.setSpace(Space.newBuilder().setId(id));
            case PAGE -> entity.setPage(Page.newBuilder().setId(id).setSpaceId(space));
            case BLOG_POST -> entity.setBlogPost(BlogPost.newBuilder().setId(id).setSpaceId(space));
            case WHITEBOARD -> entity.setWhiteboard(Whiteboard.newBuilder().setId(id)
                    .setSpaceId(space));
            case DATABASE -> entity.setDatabase(Database.newBuilder().setId(id).setSpaceId(space));
            case FOLDER -> entity.setFolder(Folder.newBuilder().setId(id).setSpaceId(space));
            case EMBED -> entity.setSmartLink(SmartLink.newBuilder().setId(id).setSpaceId(space));
            case FOOTER_COMMENT -> entity.setComment(Comment.newBuilder().setId(id)
                    .setKind(CommentKind.COMMENT_KIND_FOOTER));
            case INLINE_COMMENT -> entity.setComment(Comment.newBuilder().setId(id)
                    .setKind(CommentKind.COMMENT_KIND_INLINE));
            case ATTACHMENT -> entity.setAttachment(Attachment.newBuilder().setId(id));
        };
    }

    /** The window of {@code pass}: see {@link Pass#window}. */
    private synchronized List<Container> window(Pass pass, Set<String> crawledInFull) {
        TreeSet<String> candidates = new TreeSet<>();
        pass.content.forEach((id, item) -> {
            if (!crawledInFull.contains(id)) {
                candidates.add(id);
            }
        });
        List<Container> out = new ArrayList<>();
        List<String> order = new ArrayList<>(candidates.tailSet(windowAfter, false));
        order.addAll(candidates.headSet(windowAfter, true));
        for (String id : order) {
            if (out.size() == settings.window()) {
                break;
            }
            out.add(new Container(id, pass.content.get(id).kind() == Kind.BLOG_POST));
        }
        pass.windowLast = out.isEmpty() ? null : out.getLast().id();
        return out;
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
        /** The pages and blog posts whose inline comments were listed with every resolution status. */
        private final Set<String> inlineComplete = ConcurrentHashMap.newKeySet();
        /** Every comment and attachment listed, under any page or blog post. */
        private final Set<String> childIds = ConcurrentHashMap.newKeySet();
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
         * The full lists of the root comments and the attachments of one page
         * or blog post; {@code inlineInFull} when the inline comments were
         * listed with every resolution status.
         */
        void children(String container, Collection<String> footer, Collection<String> inline,
                Collection<String> attachments, boolean inlineInFull) {
            Map<String, Kind> listed = new HashMap<>();
            footer.forEach(id -> listed.put(id, Kind.FOOTER_COMMENT));
            inline.forEach(id -> listed.put(id, Kind.INLINE_COMMENT));
            attachments.forEach(id -> listed.put(id, Kind.ATTACHMENT));
            childIds.addAll(listed.keySet());
            children.put(container, listed);
            if (inlineInFull) {
                inlineComplete.add(container);
            }
        }

        /** Whether this pass listed {@code id} as {@code kind}. */
        private boolean lists(String id, Kind kind) {
            return switch (kind) {
                case SPACE -> spaces.containsKey(id);
                case PAGE, BLOG_POST -> content.containsKey(id);
                case WHITEBOARD, DATABASE, FOLDER, EMBED -> tree.containsKey(id);
                case FOOTER_COMMENT, INLINE_COMMENT, ATTACHMENT -> childIds.contains(id);
            };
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
            for (String id : childIds) {
                count += inventory.containerOf.containsKey(id) ? 0 : 1;
            }
            return count;
        }

        /**
         * The pages and blog posts listed this pass and not in
         * {@code crawledInFull} whose comments and attachments the pass lists
         * now: at most {@link Settings#window}, in id order after the last one
         * of the previous window, wrapping around.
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
