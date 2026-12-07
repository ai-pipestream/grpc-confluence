package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.Database;
import ai.pipestream.confluence.v1.Folder;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.SmartLink;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.Whiteboard;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The spaces, pages, blog posts, whiteboards, databases, folders, Smart
 * Links, comments and attachments one change stream knows to exist, and the
 * deletes that follow when a pass lists their scope in full without them.
 *
 * <p>An item is known once a pass's listing has shown it, or once the stream
 * has sent an upsert of it (whiteboards, databases, folders and Smart Links
 * only from listings: the tree walk is the only way a pass finds them). A
 * sent delete forgets it. Each pass collects what its listings showed in a
 * {@link Pass}; when the pass has listed everything it covers,
 * {@link #reconcile} answers a delete for every known item the pass would
 * have listed and did not, and the pass's listings become the known state.
 * A listing that failed fails its pass, and a failed pass reconciles
 * nothing, so a listing that did not complete is never read as empty.</p>
 *
 * <p>Pages and blog posts are listed space by space in every pass, and the
 * non-page tree below every page; spaces come from the space listing. The
 * comments and attachments of a page or blog post are listed when the pass
 * crawls it in full, and otherwise when it falls in the pass's window: at
 * most {@link #windowSize()} other pages and blog posts per pass, taken in
 * id order and continuing where the previous pass stopped, so that every
 * page and blog post is visited once every
 * {@code (pages and blog posts) / windowSize} passes. Comment replies are
 * not listed by any pass and are not tracked.</p>
 *
 * <p>The state lives in memory for the life of the stream. Thread-safe.</p>
 */
final class ContentInventory {

    /** Environment variable for {@link #windowSize()}. */
    static final String ENV_RECONCILE_CONTAINERS = "CONFLUENCE_RECONCILE_CONTAINERS";
    /** Default for {@link #ENV_RECONCILE_CONTAINERS}. */
    static final int DEFAULT_RECONCILE_CONTAINERS = 100;

    /** What kind of item an id names. */
    enum Kind {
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
        /** A comment on a page or blog post. */
        COMMENT,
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
     */
    private record Item(Kind kind, String spaceId) {
    }

    private final int windowSize;
    /** The key of each known space, by space id. */
    private final Map<String, String> spaces = new HashMap<>();
    /** Pages, blog posts and tree items, by id. */
    private final Map<String, Item> content = new HashMap<>();
    /** The comments and attachments of each page or blog post, by container id. */
    private final Map<String, Map<String, Kind>> children = new HashMap<>();
    /** The container of each known comment and attachment. */
    private final Map<String, String> containerOf = new HashMap<>();
    /** The id the next window starts after. */
    private String windowAfter = "";

    /**
     * Creates an empty inventory.
     *
     * @param windowSize the most pages and blog posts per pass whose comments
     *        and attachments are listed although the pass did not crawl them
     *        in full; at least 1
     */
    ContentInventory(int windowSize) {
        if (windowSize < 1) {
            throw new IllegalArgumentException(ENV_RECONCILE_CONTAINERS + " must be at least 1");
        }
        this.windowSize = windowSize;
    }

    /**
     * The window size the environment sets ({@link #ENV_RECONCILE_CONTAINERS}),
     * or the default when it is unset or blank.
     *
     * @throws IllegalArgumentException when it is not a whole number of at least 1
     */
    static int windowSizeFrom(Map<String, String> env) {
        String value = env.get(ENV_RECONCILE_CONTAINERS);
        if (value == null || value.isBlank()) {
            return DEFAULT_RECONCILE_CONTAINERS;
        }
        int size;
        try {
            size = Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(ENV_RECONCILE_CONTAINERS
                    + " must be a whole number (got \"" + value + "\")");
        }
        if (size < 1) {
            throw new IllegalArgumentException(ENV_RECONCILE_CONTAINERS + " must be at least 1");
        }
        return size;
    }

    /** The most pages and blog posts per pass whose comments and attachments the window lists. */
    int windowSize() {
        return windowSize;
    }

    /** Starts collecting the listings of one pass. */
    Pass begin() {
        return new Pass();
    }

    /**
     * Learns from one change the stream sent: an upsert of a space, page, blog
     * post, root comment or attachment of a page or blog post makes it known;
     * a delete of anything forgets it.
     */
    synchronized void sent(ConfluenceChange change) {
        ConfluenceEntity entity = change.getEntity();
        String id = entity.getEntityId();
        if (change.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE) {
            forget(id);
            return;
        }
        if (change.getOperation() != ChangeOperation.CHANGE_OPERATION_UPSERT) {
            return;
        }
        switch (entity.getEntityCase()) {
            case SPACE -> spaces.put(id, entity.getSpace().getKey());
            case PAGE -> content.put(id, new Item(Kind.PAGE, entity.getPage().getSpaceId()));
            case BLOG_POST -> content.put(id,
                    new Item(Kind.BLOG_POST, entity.getBlogPost().getSpaceId()));
            case COMMENT -> {
                Comment comment = entity.getComment();
                if (comment.getParentCommentId().isEmpty()) {
                    learnChild(container(comment.getPageId(), comment.getBlogPostId()), id,
                            Kind.COMMENT);
                }
            }
            case ATTACHMENT -> {
                Attachment attachment = entity.getAttachment();
                learnChild(container(attachment.getPageId(), attachment.getBlogPostId()), id,
                        Kind.ATTACHMENT);
            }
            default -> {
                // Other records are not tracked.
            }
        }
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
        Map<String, Kind> own = children.remove(id);
        if (own != null) {
            own.keySet().forEach(containerOf::remove);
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

    /**
     * The deletes {@code pass} shows, and the pass's listings made the known
     * state. A known space, page or blog post is gone when the pass did not
     * list it; a known tree item when the pass did not find it and walked the
     * tree of every space in full; a known comment or attachment when the
     * pass listed its page or blog post's comments and attachments in full
     * without it, or when its page or blog post is gone. Deletes are answered
     * in that order: spaces, pages and blog posts, tree items, then comments
     * and attachments.
     *
     * @param pass the listings of a pass that ended without a failure
     * @return the identity of each deleted item, as a delete names it
     * @throws IllegalStateException when the pass was not {@linkplain Pass#finish finished}
     */
    synchronized List<ConfluenceEntity.Builder> reconcile(Pass pass) {
        if (!pass.finished) {
            throw new IllegalStateException("the pass did not list everything it covers");
        }
        List<ConfluenceEntity.Builder> gone = new ArrayList<>();
        for (Map.Entry<String, String> space : new java.util.TreeMap<>(spaces).entrySet()) {
            if (!pass.spaces.containsKey(space.getKey())) {
                gone.add(ConfluenceEntity.newBuilder().setEntityId(space.getKey())
                        .setSpace(Space.newBuilder().setId(space.getKey()).setKey(space.getValue())));
            }
        }
        for (Map.Entry<String, Item> known : new java.util.TreeMap<>(content).entrySet()) {
            String id = known.getKey();
            Item item = known.getValue();
            boolean tree = item.kind().tree();
            boolean listed = tree ? pass.tree.containsKey(id) : pass.content.containsKey(id);
            if (!listed && (!tree || pass.treeComplete)) {
                gone.add(identity(id, item));
            }
        }
        List<ConfluenceEntity.Builder> goneChildren = new ArrayList<>();
        for (String container : new TreeSet<>(children.keySet())) {
            // Every page and blog post the pass covers is listed by it.
            boolean containerGone = !pass.content.containsKey(container);
            if (!containerGone && !pass.children.containsKey(container)) {
                continue;
            }
            for (Map.Entry<String, Kind> child : new java.util.TreeMap<>(children.get(container))
                    .entrySet()) {
                // A comment or attachment listed under another page or blog post moved there.
                if (!pass.childIds.contains(child.getKey())) {
                    goneChildren.add(identity(child.getKey(), new Item(child.getValue(), "")));
                }
            }
        }
        gone.addAll(goneChildren);
        commit(pass, gone);
        return gone;
    }

    /** Makes the pass's listings the known state, without what it found gone. */
    private void commit(Pass pass, Collection<ConfluenceEntity.Builder> gone) {
        gone.forEach(item -> forget(item.getEntityId()));
        spaces.putAll(pass.spaces);
        content.putAll(pass.content);
        content.putAll(pass.tree);
        for (Map.Entry<String, Map<String, Kind>> listed : pass.children.entrySet()) {
            Map<String, Kind> before = children.remove(listed.getKey());
            if (before != null) {
                before.keySet().forEach(containerOf::remove);
            }
            listed.getValue().forEach((id, kind) -> learnChild(listed.getKey(), id, kind));
        }
        if (pass.windowLast != null) {
            windowAfter = pass.windowLast;
        }
    }

    /** What a delete of {@code item} names: its id and, where known, its space. */
    private static ConfluenceEntity.Builder identity(String id, Item item) {
        ConfluenceEntity.Builder entity = ConfluenceEntity.newBuilder().setEntityId(id);
        String space = item.spaceId();
        return switch (item.kind()) {
            case PAGE -> entity.setPage(Page.newBuilder().setId(id).setSpaceId(space));
            case BLOG_POST -> entity.setBlogPost(BlogPost.newBuilder().setId(id).setSpaceId(space));
            case WHITEBOARD -> entity.setWhiteboard(Whiteboard.newBuilder().setId(id)
                    .setSpaceId(space));
            case DATABASE -> entity.setDatabase(Database.newBuilder().setId(id).setSpaceId(space));
            case FOLDER -> entity.setFolder(Folder.newBuilder().setId(id).setSpaceId(space));
            case EMBED -> entity.setSmartLink(SmartLink.newBuilder().setId(id).setSpaceId(space));
            case COMMENT -> entity.setComment(Comment.newBuilder().setId(id));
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
            if (out.size() == windowSize) {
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
        /** Every comment and attachment listed, under any page or blog post. */
        private final Set<String> childIds = ConcurrentHashMap.newKeySet();
        private volatile boolean treeComplete = true;
        private volatile boolean finished;
        private volatile String windowLast;

        private Pass() {
        }

        /** The spaces the pass covers, as the space listing answered them. */
        void spaces(Collection<Space> listed) {
            listed.forEach(space -> spaces.put(space.getId(), space.getKey()));
        }

        /** A page or blog post a content listing of space {@code spaceId} showed. */
        void listed(String id, boolean blogPost, String spaceId) {
            if (!id.isEmpty()) {
                content.put(id, new Item(blogPost ? Kind.BLOG_POST : Kind.PAGE, spaceId));
            }
        }

        /** A tree item the tree walk of space {@code spaceId} read. */
        void treeItem(String id, Kind kind, String spaceId) {
            if (!id.isEmpty() && kind != null && kind.tree()) {
                tree.put(id, new Item(kind, spaceId));
            }
        }

        /** A tree listing was not served (404), so the tree walk did not see everything. */
        void treeIncomplete() {
            treeComplete = false;
        }

        /**
         * The full lists of the root comments and the attachments of one page
         * or blog post.
         */
        void children(String container, Collection<String> comments,
                Collection<String> attachments) {
            Map<String, Kind> listed = new HashMap<>();
            comments.forEach(id -> listed.put(id, Kind.COMMENT));
            attachments.forEach(id -> listed.put(id, Kind.ATTACHMENT));
            childIds.addAll(listed.keySet());
            children.put(container, listed);
        }

        /**
         * The pages and blog posts listed this pass and not in
         * {@code crawledInFull} whose comments and attachments the pass lists
         * now: at most {@link #windowSize()}, in id order after the last one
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
