package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.SpaceCursor;
import ai.pipestream.confluence.v1.SpaceSweep;
import ai.pipestream.confluence.v1.UnreadItems;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.MessageLite;
import com.google.protobuf.Timestamp;

import java.time.DateTimeException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;

/** The cursors of one space between a {@link SpaceCursor} or {@link SpaceSweep} and the strings the platform stores. */
final class SpaceCursors {

    /** The kinds of the items a pass can fail to read. */
    static final Set<String> UNREAD_KINDS = Set.of("page", "blog_post", "comment", "attachment", "whiteboard",
            "database", "folder", "smart_link");

    private SpaceCursors() {
    }

    /**
     * The cursor of a space.
     *
     * @param since the time the next pass reads from
     * @param unread the items of the space that could not be read, by the time each is read again
     *        ({@link Instant#MIN} for the next pass)
     * @param accessDigests what {@link AccessListing#digests} returned, or empty
     * @return the string the platform stores
     */
    static String encode(Timestamp since, Map<Unread.Item, Instant> unread, ByteString accessDigests) {
        return text(SpaceCursor.newBuilder().setSince(since).addAllUnread(unread(unread))
                .setAccessDigests(accessDigests).build());
    }

    /**
     * The string the platform stores for a sweep that goes on.
     *
     * @param sweep the sweep
     * @return the string
     */
    static String encode(SpaceSweep sweep) {
        return text(sweep);
    }

    private static String text(MessageLite cursor) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(cursor.toByteArray());
    }

    /**
     * Items that could not be read, by kind and by the time each is read again.
     *
     * @param unread the items, each with that time ({@link Instant#MIN} for the next pass)
     * @return the groups
     */
    static List<UnreadItems> unread(Map<Unread.Item, Instant> unread) {
        List<UnreadItems> grouped = new ArrayList<>();
        Map<String, Map<Instant, Set<String>>> groups = new TreeMap<>();
        unread.forEach((item, retryAt) -> groups.computeIfAbsent(item.kind(), kind -> new TreeMap<>())
                .computeIfAbsent(retryAt, time -> new TreeSet<>()).add(item.id()));
        groups.forEach((kind, times) -> times.forEach((retryAt, ids) -> {
            UnreadItems.Builder items = UnreadItems.newBuilder().setKind(kind).addAllIds(ids);
            if (!retryAt.equals(Instant.MIN)) {
                items.setRetryAt(ProtoTime.timestamp(retryAt));
            }
            grouped.add(items.build());
        }));
        return grouped;
    }

    /**
     * Reads a cursor back.
     *
     * @param cursor what {@link #encode} returned
     * @return the cursor
     * @throws io.grpc.StatusRuntimeException INVALID_ARGUMENT for any other string
     */
    static SpaceCursor decode(String cursor) {
        try {
            SpaceCursor decoded = SpaceCursor.parseFrom(Base64.getUrlDecoder().decode(cursor));
            ProtoTime.instant(decoded.getSince());
            if (decoded.hasSince() && decoded.getUnknownFields().asMap().isEmpty() && ours(decoded.getUnreadList())
                    && ours(decoded.getAccessDigests())) {
                return decoded;
            }
        } catch (IllegalArgumentException | DateTimeException | InvalidProtocolBufferException e) {
            throw unknown();
        }
        throw unknown();
    }

    /**
     * Reads the cursor of a sweep that goes on back.
     *
     * @param cursor what {@link #encode(SpaceSweep)} returned
     * @return the sweep
     * @throws io.grpc.StatusRuntimeException INVALID_ARGUMENT for any other string
     */
    static SpaceSweep decodeSweep(String cursor) {
        try {
            SpaceSweep decoded = SpaceSweep.parseFrom(Base64.getUrlDecoder().decode(cursor));
            ProtoTime.instant(decoded.getStartedAt());
            ProtoTime.instant(decoded.getSince());
            if (decoded.hasStartedAt() && decoded.hasSince() && decoded.getUnknownFields().asMap().isEmpty()
                    && !decoded.getSelection().isEmpty() && ours(decoded.getUnreadList())) {
                return decoded;
            }
        } catch (IllegalArgumentException | DateTimeException | InvalidProtocolBufferException e) {
            throw unknown();
        }
        throw unknown();
    }

    private static boolean ours(ByteString accessDigests) {
        int buckets = accessDigests.size() / AccessListing.DIGEST_BYTES;
        return accessDigests.isEmpty() || buckets * AccessListing.DIGEST_BYTES == accessDigests.size()
                && buckets <= AccessListing.MAX_BUCKETS && Integer.bitCount(buckets) == 1;
    }

    private static boolean ours(List<UnreadItems> unread) {
        boolean ours = true;
        for (UnreadItems items : unread) {
            ours &= UNREAD_KINDS.contains(items.getKind()) && !items.getIdsList().contains("");
            ProtoTime.instant(items.getRetryAt());
        }
        return ours;
    }

    private static RuntimeException unknown() {
        return invalid("since holds a cursor this connector did not return");
    }
}
