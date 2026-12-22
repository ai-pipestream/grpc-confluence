package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.CommentKind;
import ai.pipestream.confluence.v1.Space;
import tools.jackson.databind.JsonNode;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.ZoneId;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.HashMap;

import static ai.pipestream.confluence.ProtoTime.timestamp;

/**
 * The CQL step of an incremental pass: finds the comments and attachments changed since the cursor
 * and reads again each one whose page or blog post the walk did not crawl in full.
 */
final class CqlChangeCrawl extends CrawlerBase {

    CqlChangeCrawl(Shared shared) {
        super(shared);
    }

    /** A comment or attachment the CQL step found. */
    private record CqlHit(String id, String type, String spaceKey, String containerId,
            String containerType, Timestamp modified, String location) {
    }

    /**
     * The CQL step of an incremental pass: the comments and attachments
     * Confluence last modified at or after {@code since}, in the swept
     * spaces, each re-read through REST v2 and emitted with its
     * {@code lastModified} in {@code modified_at}. A hit is left out when its
     * exact {@code lastModified} is before {@code since} (the query starts
     * on a whole minute, before the cursor), when it was already handled
     * this pass, when it is on something other than a page or blog post
     * (no pass crawls those comments and attachments), or when its page or
     * blog post was crawled in full this pass. A hit that is gone when it is
     * read (404) is emitted as a delete. Every page of hits is read; a
     * refused or unreadable page fails the pass.
     */
    void crawlCqlChanges(List<Space> spaces, Timestamp since, String changeCursor)
            throws IOException, InterruptedException {
        if (spaces.isEmpty()) {
            return;
        }
        Map<String, String> keys = new HashMap<>();
        spaces.forEach(space -> keys.put(space.getKey(), space.getId()));
        Instant sinceAt = Instant.ofEpochSecond(since.getSeconds(), since.getNanos());
        String cql = CqlChanges.query(sinceAt, searchZone(),
                config.hasSpaceAllowlist() ? spaces.stream().map(Space::getKey).toList() : List.of());
        Map<String, String> query = new TreeMap<>();
        query.put("cql", cql);
        query.put("limit", String.valueOf(config.pageSize()));
        query.put("expand", "content.space,content.container");
        CqlSearch search = new CqlSearch(client, mapper);
        Set<String> seen = new HashSet<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        RequestUsage usage = client.measure();
        long[] hits = {0, 0};
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            try {
                search.walk(CqlSearch.CONTENT_ROUTE, query, "", (results, page) -> {
                    for (JsonNode node : results) {
                        hits[0]++;
                        CqlHit hit = cqlHit(node);
                        if (compare(hit.modified(), since) < 0 || !seen.add(hit.id())
                                || !keys.containsKey(hit.spaceKey())
                                || !("page".equals(hit.containerType())
                                        || "blogpost".equals(hit.containerType()))) {
                            continue;
                        }
                        String kind = "attachment".equals(hit.type()) ? "attachment" : "comment";
                        passState.unread.take(new Unread.Item(keys.get(hit.spaceKey()), kind, hit.id()));
                        if (fullyCrawled.contains(hit.containerId())) {
                            continue;
                        }
                        hits[1]++;
                        ChangeSink.Origin container = ChangeSink.Origin.ofSpace(keys.get(hit.spaceKey()))
                                .on(hit.containerType(), hit.containerId());
                        submitWorker(executor, failure, () -> walkItem(keys.get(hit.spaceKey()), kind, hit.id(),
                                () -> within(container, () -> emitCqlHit(hit, changeCursor))));
                    }
                    return failure.get() == null;
                });
            } catch (StatusRuntimeException e) {
                throw Status.INTERNAL.withDescription("the incremental pass's CQL query "
                        + cql + " was refused: " + e.getStatus().getDescription())
                        .withCause(e).asRuntimeException();
            } finally {
                executor.shutdown();
                awaitTermination(executor);
            }
        } finally {
            usage.close();
            LOG.log(System.Logger.Level.INFO, "CQL change step: {0} hits, {1} re-read; {2} "
                    + "requests, {3} answered 429, {4} ms waited for the request budget",
                    String.valueOf(hits[0]), String.valueOf(hits[1]),
                    String.valueOf(usage.requests()), String.valueOf(usage.throttled()),
                    String.valueOf(usage.waited().toMillis()));
        }
        if (failure.get() != null) {
            rethrow(failure.get());
        }
    }

    /**
     * The time zone CQL dates are read in: the calling user's, from
     * {@code GET /rest/api/user/current}; {@code null} when the profile does
     * not show one or it is not a zone id.
     */
    private ZoneId searchZone() throws IOException, InterruptedException {
        String zone = client.get("/rest/api/user/current", Map.of()).path("timeZone").asString("");
        if (!zone.isBlank()) {
            try {
                return ZoneId.of(zone);
            } catch (DateTimeException e) {
                LOG.log(System.Logger.Level.WARNING, "the calling user''s time zone {0} is not a "
                        + "zone id; the CQL change step reaches back {1} more", zone,
                        CqlChanges.WIDEST_WEST_OFFSET);
                return null;
            }
        }
        LOG.log(System.Logger.Level.WARNING, "the calling user''s profile shows no time zone; the "
                + "CQL change step reaches back {0} more", CqlChanges.WIDEST_WEST_OFFSET);
        return null;
    }

    /** One result of the CQL step, with every field the step relies on. */
    private static CqlHit cqlHit(JsonNode result) throws MalformedResponseException {
        JsonNode content = result.path("content");
        String route = CqlSearch.CONTENT_ROUTE;
        if (!content.isObject()) {
            throw MalformedResponseException.missing(route, "content", result);
        }
        String id = content.path("id").asString("");
        String type = content.path("type").asString("");
        String spaceKey = content.path("space").path("key").asString("");
        String containerId = content.path("container").path("id").asString("");
        String containerType = content.path("container").path("type").asString("");
        Timestamp modified = MapperSupport.timestamp(result.path("lastModified").asString(""));
        for (String[] required : new String[][] {{"content.id", id}, {"content.type", type},
                {"content.space.key", spaceKey}, {"content.container.id", containerId},
                {"content.container.type", containerType}}) {
            if (required[1].isEmpty()) {
                throw MalformedResponseException.missing(route, required[0], result);
            }
        }
        if (modified == null) {
            throw MalformedResponseException.missing(route, "lastModified", result);
        }
        if (!CqlChanges.TYPES.contains(type)) {
            throw MalformedResponseException.missing(route,
                    "content.type comment or attachment", result);
        }
        return new CqlHit(id, type, spaceKey, containerId, containerType, modified,
                content.path("extensions").path("location").asString(""));
    }

    /** Re-reads one CQL hit and emits it, or a delete when it is gone. */
    private void emitCqlHit(CqlHit hit, String changeCursor)
            throws IOException, InterruptedException {
        ChangeSource source = ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL;
        if ("attachment".equals(hit.type())) {
            JsonNode node;
            try {
                node = client.get("/api/v2/attachments/" + hit.id(), Map.of());
            } catch (ConfluenceApiException e) {
                if (e.status() != 404) {
                    throw e;
                }
                emitDelete(entity(hit.id()).setAttachment(Attachment.newBuilder().setId(hit.id())),
                        source, changeCursor, hit.modified());
                return;
            }
            emit(entity(hit.id()).setAttachment(mapper.toAttachment(node)).build(), source,
                    changeCursor, hit.modified());
            return;
        }
        List<CommentKind> kinds = switch (hit.location()) {
            case "footer" -> List.of(CommentKind.COMMENT_KIND_FOOTER);
            case "inline" -> List.of(CommentKind.COMMENT_KIND_INLINE);
            default -> List.of(CommentKind.COMMENT_KIND_FOOTER, CommentKind.COMMENT_KIND_INLINE);
        };
        for (CommentKind kind : kinds) {
            String route = kind == CommentKind.COMMENT_KIND_FOOTER ? "footer-comments"
                    : "inline-comments";
            JsonNode node;
            try {
                node = client.get("/api/v2/" + route + "/" + hit.id(),
                        Map.of("body-format", config.bodyFormat()));
            } catch (ConfluenceApiException e) {
                if (e.status() != 404) {
                    throw e;
                }
                continue;
            }
            emit(entity(hit.id()).setComment(mapper.toComment(node, kind)).build(), source,
                    changeCursor, hit.modified());
            return;
        }
        emitDelete(entity(hit.id()).setComment(Comment.newBuilder().setId(hit.id())), source,
                changeCursor, hit.modified());
    }
}
