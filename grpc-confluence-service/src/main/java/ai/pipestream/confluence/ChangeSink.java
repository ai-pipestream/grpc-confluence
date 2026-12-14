package ai.pipestream.confluence;

import java.io.IOException;

import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;

/**
 * Where the crawler's output goes. Implementations must be thread-safe: the
 * crawler emits from virtual threads concurrently. The shipped
 * implementations: {@link KafkaChangeSink} (raw protobuf bytes on Kafka,
 * activated by {@code CONFLUENCE_KAFKA_BOOTSTRAP_SERVERS}),
 * {@link OkfChangeSink} (OKF v0.2 directory + zip + sibling WARC),
 * {@link CompositeChangeSink} (fan-out when several are active), plus
 * {@link LoggingChangeSink} and {@link InMemoryChangeSink} for tests.
 *
 * <p>Every pass ends with {@link #completeRun(String, boolean)}. Only a full
 * sweep (a full crawl of everything the connection covers) lets a sink treat
 * what it holds but the pass did not emit as gone. After an incremental pass,
 * or a crawl of a requested subset of spaces, what was not emitted is
 * unchanged or out of scope and must be kept.</p>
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
     * A content item of the running pass could not be read: a page or blog
     * post of the walk, or a comment or attachment of the CQL change step.
     * Its read ended there: what hangs on it (comments, attachments, labels,
     * properties, its tree and its access controls) may be missing from the
     * sweep. The default refuses it, so the pass fails.
     *
     * @param origin the space the item is in
     * @param kind the platform kind: {@code page}, {@code blog_post}, {@code comment} or {@code attachment}
     * @param id the item's id
     * @param cause what Confluence answered, or the response the connector could not read
     * @return whether the sink took the failure and the pass goes on
     */
    default boolean failed(Origin origin, String kind, String id, IOException cause) {
        return false;
    }

    /**
     * The full-sync marker for one completed space crawl.
     *
     * @param snapshot the snapshot to emit
     */
    void snapshot(ConfluenceSnapshot snapshot);

    /**
     * A full crawl run finished. Sync-table sinks reconcile rows not seen
     * in {@code runId}; others ignore.
     *
     * @param runId the crawl run identifier
     */
    default void completeRun(String runId) {
    }

    /**
     * A pass finished. End-of-run outputs (OKF tree, zip, WARC) write here
     * for every pass. The default forwards full sweeps to
     * {@link #completeRun(String)} and ignores the rest, so a sink that
     * reconciles by run id never deletes what a narrower pass did not visit.
     *
     * @param runId the crawl run identifier; for an incremental pass, the
     *        cursor it resumed from
     * @param fullSweep whether the pass enumerated everything the connection
     *        covers
     */
    default void completeRun(String runId, boolean fullSweep) {
        if (fullSweep) {
            completeRun(runId);
        }
    }

    /**
     * This sink for one crawl pass of one catalog connection. A sink that
     * keeps state between {@link #emit} and {@link #completeRun(String,
     * boolean)} returns a view with its own pass state, so that concurrent
     * Syncs do not mix their records and a full sweep of one connection does
     * not drop what the sink holds for another.
     *
     * @param connectionId the catalog connection id
     * @return a sink for that connection; this sink when it keeps no state
     *         per pass
     */
    default ChangeSink forConnection(String connectionId) {
        return this;
    }
}
