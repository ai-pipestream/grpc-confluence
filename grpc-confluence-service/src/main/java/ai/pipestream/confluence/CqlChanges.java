package ai.pipestream.confluence;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;

/**
 * The CQL query of the change step of an incremental pass: the comments and
 * attachments Confluence last modified at or after the pass's cursor.
 *
 * <p>CQL takes a date to the minute, read in the time zone of the calling
 * user ({@code yyyy/MM/dd HH:mm}). The lower bound is the cursor moved back
 * to a whole minute in that zone, and further back while a daylight saving
 * overlap could read it as a later instant, so the query never starts after
 * the cursor. When the zone is not known, the bound is the cursor less the
 * widest offset west of UTC, written as UTC: whatever zone Confluence reads
 * it in, it is not later than the cursor. Either way the query reaches back
 * before the cursor; the caller drops every hit whose exact
 * {@code lastModified} is before it.</p>
 */
final class CqlChanges {

    /** The content types the step searches. */
    static final List<String> TYPES = List.of("comment", "attachment");

    /** How far west of UTC a time zone reaches (UTC-12:00). */
    static final Duration WIDEST_WEST_OFFSET = Duration.ofHours(12);

    private static final DateTimeFormatter CQL_DATE =
            DateTimeFormatter.ofPattern("yyyy/MM/dd HH:mm", Locale.ROOT);

    private CqlChanges() {
    }

    /**
     * The CQL of one change step.
     *
     * @param since the cursor of the pass
     * @param zone the calling user's time zone; {@code null} when not known
     * @param spaceKeys the space keys to search; empty = every space
     * @return the query
     */
    static String query(Instant since, ZoneId zone, List<String> spaceKeys) {
        StringBuilder cql = new StringBuilder("type in (")
                .append(String.join(", ", TYPES))
                .append(") and lastmodified >= \"").append(lowerBound(since, zone)).append('"');
        if (!spaceKeys.isEmpty()) {
            cql.append(" and space in (");
            for (int i = 0; i < spaceKeys.size(); i++) {
                cql.append(i == 0 ? "" : ", ").append(quoted(spaceKeys.get(i)));
            }
            cql.append(')');
        }
        // Ordered by created, which an edit does not change, so an edit or a
        // new hit during the walk does not move the hits already read. A hit
        // that leaves the result set during the walk (deleted, restricted)
        // can move later hits back by one; if Confluence's cursor is a
        // position (the docs do not say), the hit crossing a page boundary
        // is then skipped, and is found again only by a pass whose cursor
        // is at or before its lastModified.
        return cql.append(" order by created asc").toString();
    }

    /**
     * The CQL date the step starts from: never later than {@code since}
     * however Confluence reads it.
     *
     * @param since the cursor of the pass
     * @param zone the calling user's time zone; {@code null} when not known
     * @return the date as {@code yyyy/MM/dd HH:mm}
     */
    static String lowerBound(Instant since, ZoneId zone) {
        if (zone == null) {
            return CQL_DATE.format(LocalDateTime.ofInstant(since.minus(WIDEST_WEST_OFFSET),
                    ZoneOffset.UTC).truncatedTo(ChronoUnit.MINUTES));
        }
        LocalDateTime local = LocalDateTime.ofInstant(since, zone).truncatedTo(ChronoUnit.MINUTES);
        while (latest(local, zone).isAfter(since)) {
            local = local.minusMinutes(1);
        }
        return CQL_DATE.format(local);
    }

    /** The latest instant a local time can mean in {@code zone}. */
    private static Instant latest(LocalDateTime local, ZoneId zone) {
        Instant latest = null;
        for (ZoneOffset offset : zone.getRules().getValidOffsets(local)) {
            Instant at = local.toInstant(offset);
            if (latest == null || at.isAfter(latest)) {
                latest = at;
            }
        }
        // A local time in a gap has no valid offset: read with the offset
        // before the gap, it is pushed past the gap, the latest it can mean.
        return latest != null ? latest
                : local.toInstant(zone.getRules().getTransition(local).getOffsetBefore());
    }

    /** A CQL string literal. */
    static String quoted(String value) {
        return '"' + value.replace("\\", "\\\\").replace("\"", "\\\"") + '"';
    }
}
