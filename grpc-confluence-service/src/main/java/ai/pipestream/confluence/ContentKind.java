package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ContentType;

import java.util.Optional;

/**
 * The built-in content kinds of Confluence: the type the v2 API names each
 * one by, its v2 route segment, its {@link ContentType} and the connector
 * platform's kind name.
 */
enum ContentKind {

    /** A page. */
    PAGE("page", "pages", ContentType.CONTENT_TYPE_PAGE, "page"),
    /** A blog post. */
    BLOG_POST("blogpost", "blogposts", ContentType.CONTENT_TYPE_BLOG_POST, "blog_post"),
    /** An attachment. */
    ATTACHMENT("attachment", "attachments", ContentType.CONTENT_TYPE_ATTACHMENT, "attachment"),
    /** A footer comment. */
    FOOTER_COMMENT("footer-comment", "footer-comments", ContentType.CONTENT_TYPE_FOOTER_COMMENT, "comment"),
    /** An inline comment. */
    INLINE_COMMENT("inline-comment", "inline-comments", ContentType.CONTENT_TYPE_INLINE_COMMENT, "comment"),
    /** Custom content; the API names it by its custom type. */
    CUSTOM_CONTENT("", "custom-content", ContentType.CONTENT_TYPE_CUSTOM_CONTENT, "custom_content"),
    /** A whiteboard. */
    WHITEBOARD("whiteboard", "whiteboards", ContentType.CONTENT_TYPE_WHITEBOARD, "whiteboard"),
    /** A database. */
    DATABASE("database", "databases", ContentType.CONTENT_TYPE_DATABASE, "database"),
    /** A folder. */
    FOLDER("folder", "folders", ContentType.CONTENT_TYPE_FOLDER, "folder"),
    /** A Smart Link. */
    SMART_LINK("embed", "embeds", ContentType.CONTENT_TYPE_SMART_LINK, "smart_link");

    private final String wire;
    private final String segment;
    private final ContentType type;
    private final String kind;

    ContentKind(String wire, String segment, ContentType type, String kind) {
        this.wire = wire;
        this.segment = segment;
        this.type = type;
        this.kind = kind;
    }

    /**
     * The type the v2 API names this kind by.
     *
     * @return the type, empty for custom content
     */
    String wire() {
        return wire;
    }

    /**
     * The v2 route segment of this kind.
     *
     * @return the segment, for example {@code pages}
     */
    String segment() {
        return segment;
    }

    /**
     * The contract's type of this kind.
     *
     * @return the content type
     */
    ContentType type() {
        return type;
    }

    /**
     * The connector platform's kind name.
     *
     * @return the kind name, for example {@code blog_post}
     */
    String kind() {
        return kind;
    }

    /**
     * Whether a pass reads the access control of items of this kind: pages,
     * blog posts, whiteboards, databases and folders.
     *
     * @return whether the kind has restrictions and content permissions
     */
    boolean restrictable() {
        return this == PAGE || this == BLOG_POST || this == WHITEBOARD || this == DATABASE || this == FOLDER;
    }

    /**
     * Whether items of this kind are found by the walk of the non-page tree.
     *
     * @return true for whiteboards, databases, folders and Smart Links
     */
    boolean tree() {
        return this == WHITEBOARD || this == DATABASE || this == FOLDER || this == SMART_LINK;
    }

    /**
     * The kind the v2 API names by a type.
     *
     * @param wire the API's type, or {@code null}
     * @return the kind; empty for custom content types and unknown types
     */
    static Optional<ContentKind> ofWire(String wire) {
        if (wire == null || wire.isEmpty()) {
            return Optional.empty();
        }
        for (ContentKind kind : values()) {
            if (kind.wire.equals(wire)) {
                return Optional.of(kind);
            }
        }
        return Optional.empty();
    }

    /**
     * The kind of a contract type.
     *
     * @param type the content type
     * @return the kind; empty for {@code UNSPECIFIED} and unknown values
     */
    static Optional<ContentKind> of(ContentType type) {
        for (ContentKind kind : values()) {
            if (kind.type == type) {
                return Optional.of(kind);
            }
        }
        return Optional.empty();
    }

    /**
     * The kind of a platform kind name.
     *
     * @param name the kind name, for example {@code smart_link}
     * @return the kind; empty for a name no content kind has, and for
     *         {@code comment}, which names two kinds
     */
    static Optional<ContentKind> ofKind(String name) {
        if ("comment".equals(name)) {
            return Optional.empty();
        }
        for (ContentKind kind : values()) {
            if (kind.kind.equals(name)) {
                return Optional.of(kind);
            }
        }
        return Optional.empty();
    }
}
