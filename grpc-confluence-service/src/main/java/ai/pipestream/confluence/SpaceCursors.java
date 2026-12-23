package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.SpaceCursor;
import ai.pipestream.confluence.v1.UnreadItems;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Timestamp;

import java.time.DateTimeException;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;

/** The cursor of one space between a {@link SpaceCursor} and the string the platform stores. */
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
     * @return the string the platform stores
     */
    static String encode(Timestamp since, Map<Unread.Item, Instant> unread) {
        SpaceCursor.Builder cursor = SpaceCursor.newBuilder().setSince(since);
        Map<String, Map<Instant, Set<String>>> groups = new TreeMap<>();
        unread.forEach((item, retryAt) -> groups.computeIfAbsent(item.kind(), kind -> new TreeMap<>())
                .computeIfAbsent(retryAt, time -> new TreeSet<>()).add(item.id()));
        groups.forEach((kind, times) -> times.forEach((retryAt, ids) -> {
            UnreadItems.Builder items = cursor.addUnreadBuilder().setKind(kind).addAllIds(ids);
            if (!retryAt.equals(Instant.MIN)) {
                items.setRetryAt(ProtoTime.timestamp(retryAt));
            }
        }));
        return Base64.getUrlEncoder().withoutPadding().encodeToString(cursor.build().toByteArray());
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
            boolean ours = decoded.hasSince() && decoded.getUnknownFields().asMap().isEmpty();
            ProtoTime.instant(decoded.getSince());
            for (UnreadItems items : decoded.getUnreadList()) {
                ours &= UNREAD_KINDS.contains(items.getKind()) && !items.getIdsList().contains("");
                ProtoTime.instant(items.getRetryAt());
            }
            if (ours) {
                return decoded;
            }
        } catch (IllegalArgumentException | DateTimeException | InvalidProtocolBufferException e) {
            throw unknown();
        }
        throw unknown();
    }

    private static RuntimeException unknown() {
        return invalid("since holds a cursor this connector did not return");
    }
}
