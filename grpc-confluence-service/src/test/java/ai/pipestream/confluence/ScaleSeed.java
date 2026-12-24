package ai.pipestream.confluence;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The pages and attachments of the scale proof in the live test space: a root page, sections of
 * {@value #PAGES_PER_SECTION} pages under it, and an attachment on every {@value #ATTACHMENT_EVERY}th page. Each
 * page's body and each attachment's bytes follow from its number alone, with sizes from about 1 KiB to 256 KiB for
 * a body and 4 KiB to 5 MiB for an attachment. Seeding creates only what the space does not hold yet and leaves
 * everything on the site.
 */
final class ScaleSeed {

    /** The start of every title the seed writes. */
    static final String PREFIX = "pipestream-scale";
    static final int PAGES_PER_SECTION = 100;
    static final int ATTACHMENT_EVERY = 10;
    private static final int WORKERS = 8;
    private static final String[] WORDS = ("index pipeline document search vector shard replica segment token "
            + "embedding chunk metadata lineage connector source sink ledger cursor revision batch stream schema "
            + "mapping projection access group member space page attachment comment label property version "
            + "status queue worker backoff retry latency throughput memory storage archive bundle record field "
            + "query filter score rank analyzer synonym phrase language parser extract transform load commit "
            + "checkpoint snapshot partition cluster node leader follower election quorum consensus timeout")
            .split(" ");
    private static final ObjectMapper JSON = new ObjectMapper();

    private final ConfluenceClient site;
    private final String spaceId;

    /**
     * A seed of the test space.
     *
     * @param site the client that writes, with its own request budget
     * @param spaceId the test space
     */
    ScaleSeed(ConfluenceClient site, String spaceId) {
        this.site = site;
        this.spaceId = spaceId;
    }

    /** What one seeding found and wrote. */
    record Result(int pagesFound, int pagesCreated, int attachmentsCreated, long bytesWritten, Duration listing,
            Duration writing, Map<String, Integer> failures) {
    }

    /**
     * Creates the root, the sections and the pages up to {@code pages} that the space does not hold yet, with the
     * attachment of each new page that has one.
     *
     * @param existing the id of every page of the space by title
     * @param listing how long listing the space took
     * @param pages how many numbered pages the seed holds
     * @return what was written
     */
    Result seed(Map<String, String> existing, Duration listing, int pages) throws Exception {
        long started = System.nanoTime();
        Map<String, String> ids = new ConcurrentHashMap<>(existing);
        Map<String, Integer> failures = new ConcurrentHashMap<>();
        AtomicLong bytes = new AtomicLong();
        AtomicLong attachments = new AtomicLong();
        int found = (int) existing.keySet().stream().filter(title -> title.startsWith(PREFIX + " page ")).count();
        String root = ids.computeIfAbsent(PREFIX + " root", title -> create(title, null, paragraphs(new
                SplittableRandom(0), 600), bytes));
        int sections = (pages + PAGES_PER_SECTION - 1) / PAGES_PER_SECTION;
        try (ExecutorService workers = Executors.newFixedThreadPool(WORKERS)) {
            List<Future<?>> made = new ArrayList<>();
            for (int section = 0; section < sections; section++) {
                String title = sectionTitle(section);
                int number = section;
                if (!ids.containsKey(title)) {
                    made.add(workers.submit(() -> ids.put(title, create(title, root,
                            paragraphs(new SplittableRandom(-1 - number), 800), bytes))));
                }
            }
            await(made, failures);
            made.clear();
            AtomicInteger created = new AtomicInteger();
            for (int page = 0; page < pages; page++) {
                String title = pageTitle(page);
                String parent = ids.get(sectionTitle(page / PAGES_PER_SECTION));
                boolean exists = ids.containsKey(title);
                if (parent == null || exists && page % ATTACHMENT_EVERY != 0) {
                    continue;
                }
                int number = page;
                made.add(workers.submit(() -> {
                    if (!exists) {
                        ids.put(title, create(title, parent, body(number), bytes));
                        created.incrementAndGet();
                    }
                    String id = ids.get(title);
                    if (number % ATTACHMENT_EVERY == 0 && !(exists && attached(id))) {
                        Attached file = attachment(number);
                        site.uploadMultipart("POST", "/rest/api/content/" + id + "/child/attachment", Map.of(),
                                file.name(), file.mediaType(), new ByteArrayInputStream(file.bytes()));
                        bytes.addAndGet(file.bytes().length);
                        attachments.incrementAndGet();
                    }
                    return null;
                }));
            }
            await(made, failures);
            return new Result(found, created.get(), (int) attachments.get(), bytes.get(), listing, Duration.ofNanos(System.nanoTime() - started),
                    new TreeMap<>(failures));
        }
    }

    /** The title of a numbered page. */
    static String pageTitle(int page) {
        return String.format("%s page %05d", PREFIX, page);
    }

    /** The title of the section above {@link #PAGES_PER_SECTION} numbered pages. */
    static String sectionTitle(int section) {
        return String.format("%s section %03d", PREFIX, section);
    }

    /** The body of a numbered page in storage format: headings, paragraphs and now and then a table. */
    static String body(int page) {
        SplittableRandom random = new SplittableRandom(page);
        int roll = random.nextInt(100);
        int target = roll < 70 ? random.nextInt(1024, 8 * 1024)
                : roll < 95 ? random.nextInt(8 * 1024, 64 * 1024) : random.nextInt(64 * 1024, 256 * 1024);
        StringBuilder body = new StringBuilder(target + 1024);
        int heading = 0;
        while (body.length() < target) {
            body.append("<h2>Part ").append(++heading).append("</h2>");
            body.append(paragraphs(random, 1500));
            if (random.nextInt(4) == 0) {
                body.append("<table><tbody>");
                for (int row = 0; row < 6; row++) {
                    body.append("<tr>");
                    for (int cell = 0; cell < 4; cell++) {
                        body.append(row == 0 ? "<th>" : "<td>").append(WORDS[random.nextInt(WORDS.length)])
                                .append(' ').append(random.nextInt(10_000)).append(row == 0 ? "</th>" : "</td>");
                    }
                    body.append("</tr>");
                }
                body.append("</tbody></table>");
            }
        }
        return body.toString();
    }

    /** A file attached to a page. */
    record Attached(String name, String mediaType, byte[] bytes) {
    }

    /** The attachment of a numbered page: text, CSV or bytes that do not compress. */
    static Attached attachment(int page) {
        SplittableRandom random = new SplittableRandom(~page);
        int roll = random.nextInt(100);
        int size = roll < 70 ? random.nextInt(4 * 1024, 64 * 1024)
                : roll < 95 ? random.nextInt(64 * 1024, 1024 * 1024) : random.nextInt(1024 * 1024, 5 * 1024 * 1024);
        String stem = String.format("%s-%05d", PREFIX, page);
        return switch (page / ATTACHMENT_EVERY % 3) {
            case 0 -> new Attached(stem + ".txt", "text/plain", text(random, size, ' '));
            case 1 -> new Attached(stem + ".csv", "text/csv", text(random, size, ','));
            default -> {
                byte[] bytes = new byte[size];
                for (int i = 0; i < size; i++) {
                    bytes[i] = (byte) random.nextInt(256);
                }
                yield new Attached(stem + ".bin", "application/octet-stream", bytes);
            }
        };
    }

    /** The number of the page an attachment of this name is seeded on, or -1. */
    static int attachedTo(String name) {
        int start = PREFIX.length() + 1;
        int end = name.lastIndexOf('.');
        if (!name.startsWith(PREFIX + "-") || end - start != 5
                || !name.chars().skip(start).limit(5).allMatch(digit -> digit >= '0' && digit <= '9')) {
            return -1;
        }
        return Integer.parseInt(name.substring(start, end));
    }

    private static byte[] text(SplittableRandom random, int size, char separator) {
        StringBuilder text = new StringBuilder(size + 16);
        int column = 0;
        while (text.length() < size) {
            text.append(WORDS[random.nextInt(WORDS.length)]);
            text.append(++column % 12 == 0 ? '\n' : separator);
        }
        return text.substring(0, size).getBytes(StandardCharsets.UTF_8);
    }

    private static String paragraphs(SplittableRandom random, int length) {
        StringBuilder text = new StringBuilder(length + 64);
        text.append("<p>");
        while (text.length() < length) {
            text.append(WORDS[random.nextInt(WORDS.length)]).append(random.nextInt(9) == 0 ? ". " : " ");
            if (random.nextInt(60) == 0) {
                text.append("</p><p>");
            }
        }
        return text.append("</p>").toString();
    }

    private boolean attached(String id) throws IOException, InterruptedException {
        return !site.get("/api/v2/pages/" + id + "/attachments", Map.of("limit", "1")).path("results").isEmpty();
    }

    private String create(String title, String parent, String body, AtomicLong bytes) {
        ObjectNode request = JSON.createObjectNode().put("spaceId", spaceId).put("status", "current")
                .put("title", title);
        if (parent != null) {
            request.put("parentId", parent);
        }
        request.putObject("body").put("representation", "storage").put("value", body);
        try {
            JsonNode page = site.post("/api/v2/pages", request);
            bytes.addAndGet(body.length());
            return page.path("id").asString();
        } catch (IOException e) {
            throw new IllegalStateException("the site refused the page " + title + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void await(List<Future<?>> made, Map<String, Integer> failures) throws InterruptedException {
        for (Future<?> future : made) {
            try {
                future.get();
            } catch (ExecutionException e) {
                Throwable cause = e.getCause() instanceof IllegalStateException wrapped && wrapped.getCause() != null
                        ? wrapped.getCause() : e.getCause();
                String code = cause instanceof ConfluenceApiException api ? "HTTP " + api.status()
                        : cause.getClass().getSimpleName();
                failures.merge(code, 1, Integer::sum);
            }
        }
    }
}
