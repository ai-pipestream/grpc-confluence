package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import ai.pipestream.confluence.v1.SpaceSweep;
import com.google.protobuf.ByteString;

import java.time.Instant;

/**
 * Where the crawler's output goes: an Extract or watch pass, a fetch, or
 * {@link InMemoryChangeSink}. Implementations must be thread-safe: the
 * crawler emits from virtual threads concurrently.
 */
public interface ChangeSink {

    /**
     * One upsert or delete against the Confluence mirror.
     *
     * @param change the change to emit
     */
    void emit(ConfluenceChange change);

    /**
     * Where a record a pass emits sits in the site.
     *
     * @param spaceId the id of the space the record is in; empty when the
     *        record belongs to no space or the pass does not know it
     * @param ownerKind the kind of the content item the record hangs on, as
     *        entity ids name it ({@code page}, {@code blogpost}); empty when
     *        there is none
     * @param ownerId the id of that item; empty when there is none
     */
    record Origin(String spaceId, String ownerKind, String ownerId) {

        /** A record of no space. */
        public static final Origin NONE = new Origin("", "", "");

        /**
         * A record of a space that hangs on no content item.
         *
         * @param spaceId the space id
         * @return the origin
         */
        public static Origin ofSpace(String spaceId) {
            return new Origin(spaceId, "", "");
        }

        /**
         * This origin's space, for a record on a content item.
         *
         * @param kind the kind of the item
         * @param id the id of the item
         * @return the origin
         */
        public Origin on(String kind, String id) {
            return new Origin(spaceId, kind, id);
        }
    }

    /**
     * One upsert or delete with where the record sits. The default leaves
     * the origin out.
     *
     * @param change the change to emit
     * @param origin the space and the content item of the record
     */
    default void emit(ConfluenceChange change, Origin origin) {
        emit(change);
    }

    /** What a pass could not list because the site does not serve the route. */
    enum Gap {
        /** The children of a content item or one of them: whiteboards, databases, folders and Smart Links may be missing. */
        TREE,
        /** The fields or entries of a database. */
        DATABASE_DATA
    }

    /**
     * A listing of the running sweep was skipped, so the sweep does not hold
     * everything of the kinds the gap names. The default ignores it.
     *
     * @param origin the space the listing belongs to
     * @param gap what is missing
     */
    default void skipped(Origin origin, Gap gap) {
    }

    /**
     * The full sweep of a space got further: everything before the places
     * {@code sweep} names was emitted or reported as unread. The default
     * ignores it.
     *
     * @param spaceId the space
     * @param sweep where its listings go on, when it began and the principals its permissions name
     */
    default void progress(String spaceId, SpaceSweep sweep) {
    }

    /**
     * The full sweep of a space that went on with an earlier one begins
     * again from the start. The default ignores it.
     *
     * @param spaceId the space
     */
    default void startedOver(String spaceId) {
    }

    /**
     * A content item of the running pass could not be read: a page, blog
     * post, whiteboard, database, folder or Smart Link of the walk, or a
     * comment or attachment of the CQL change step.
     * Its read ended there: what hangs on it (comments, attachments, labels,
     * properties, its tree and its access controls) may be missing from the
     * sweep. The default refuses it, so the pass fails.
     *
     * @param origin the space the item is in
     * @param kind the platform kind: {@code page}, {@code blog_post}, {@code comment}, {@code attachment},
     *        {@code whiteboard}, {@code database}, {@code folder} or {@code smart_link}
     * @param id the item's id
     * @param cause what Confluence answered, or why the connector could not read the answer
     * @return whether the sink took the failure and the pass goes on
     */
    default boolean failed(Origin origin, String kind, String id, Exception cause) {
        return false;
    }

    /**
     * The groups of the site were read, after the spaces of a crawl. The default ignores it.
     *
     * @param groups whether the group directory was listed to its end, so every group was emitted
     * @param members whether the members of every group were read in full too
     */
    default void groupsRead(boolean groups, boolean members) {
    }

    /**
     * What the next pass of a space compares the access of its items with, told before the marker of
     * the space. The default ignores it.
     *
     * @param spaceId the id of the space
     * @param digests what {@link AccessListing#digests} returned
     */
    default void accessRead(String spaceId, ByteString digests) {
    }

    /**
     * A pass from a cursor sent all it sends of one space. The default ignores it.
     *
     * @param spaceId the id of the space
     * @param cursor the time the next pass of the space reads from, as RFC3339
     * @param started when the pass began to read the space
     * @param completed when it ended
     */
    default void spaceRead(String spaceId, String cursor, Instant started, Instant completed) {
    }

    /**
     * The full-pass marker for one completed space crawl.
     *
     * @param snapshot the snapshot to emit
     */
    void snapshot(ConfluenceSnapshot snapshot);
}
