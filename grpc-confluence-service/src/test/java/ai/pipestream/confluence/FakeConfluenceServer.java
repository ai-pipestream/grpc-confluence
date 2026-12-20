package ai.pipestream.confluence;

import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import com.sun.net.httpserver.HttpExchange;
import java.io.InputStream;
import java.net.URLDecoder;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.concurrent.Executors;
import java.util.function.Function;
import opennlp.tools.util.StringUtil;

/**
 * An in-process fake of the Confluence Cloud REST API over
 * {@link HttpServer}, same idiom as the schema-registry stub tests: stubs are
 * keyed by request path (optionally {@code path?query} or {@code METHOD path}), requests are
 * recorded for assertions, and one-shot stubs model a 429-then-success
 * exchange. No live Atlassian calls anywhere.
 */
final class FakeConfluenceServer implements AutoCloseable {

    /** One canned response. */
    record Stub(int status, String body, Map<String, String> headers) {
        static Stub json(String body) {
            return new Stub(200, body, Map.of());
        }
    }

    /** One request the fake received. */
    record RecordedRequest(String method, String path, String query, String authorization,
            String body, Map<String, String> headers) {

        RecordedRequest(String method, String path, String query, String authorization) {
            this(method, path, query, authorization, "", Map.of());
        }

        RecordedRequest(String method, String path, String query, String authorization,
                String body) {
            this(method, path, query, authorization, body, Map.of());
        }

        /** The first value of a request header, by lower-case name; empty when absent. */
        String header(String name) {
            return headers.getOrDefault(name.toLowerCase(Locale.ROOT), "");
        }

        /** The query decoded into name/value pairs, in request order. */
        Map<String, String> params() {
            Map<String, String> params = new LinkedHashMap<>();
            if (query.isEmpty()) {
                return params;
            }
            for (String pair : StringUtil.split(query, '&')) {
                int eq = pair.indexOf('=');
                String name = eq < 0 ? pair : pair.substring(0, eq);
                String value = eq < 0 ? "" : pair.substring(eq + 1);
                params.put(URLDecoder.decode(name, StandardCharsets.UTF_8),
                        URLDecoder.decode(value, StandardCharsets.UTF_8));
            }
            return params;
        }
    }

    /**
     * A binary answer the fake writes a slice at a time, as far as the test
     * has allowed, counting the bytes it wrote.
     */
    static final class Binary {
        private static final int SLICE = 1024;

        private final byte[] body;
        private final long declaredLength;
        private final Semaphore allowed = new Semaphore(0);
        private final AtomicLong written = new AtomicLong();
        private final CountDownLatch finished = new CountDownLatch(1);
        private volatile boolean aborted;

        private Binary(byte[] body, long declaredLength) {
            this.body = body;
            this.declaredLength = declaredLength;
        }

        /** A binary sent whole, with its length declared. */
        static Binary of(byte[] body) {
            Binary binary = new Binary(body, body.length);
            binary.allow(body.length);
            return binary;
        }

        /**
         * A binary of which nothing is sent until {@link #allow} says so.
         *
         * @param declaredLength the {@code Content-Length} to answer; -1 for none (chunked)
         */
        static Binary held(byte[] body, long declaredLength) {
            return new Binary(body, declaredLength);
        }

        /** Lets the fake write this many more bytes. */
        void allow(int bytes) {
            allowed.release(bytes);
        }

        /** The body bytes written so far. */
        long written() {
            return written.get();
        }

        /** Whether the client closed the connection before the body was written to its end. */
        boolean aborted() {
            return aborted;
        }

        /** Waits for the fake to be done with the answer; false when it is not in time. */
        boolean finished(Duration timeout) throws InterruptedException {
            return finished.await(timeout.toNanos(), TimeUnit.NANOSECONDS);
        }

        private void writeTo(HttpExchange exchange) throws IOException {
            try {
                exchange.getResponseHeaders().add("content-type", "application/octet-stream");
                exchange.sendResponseHeaders(200, declaredLength < 0 ? 0 : declaredLength);
                OutputStream out = exchange.getResponseBody();
                out.flush();
                for (int at = 0; at < body.length; at += SLICE) {
                    int slice = Math.min(SLICE, body.length - at);
                    allowed.acquire(slice);
                    try {
                        out.write(body, at, slice);
                        out.flush();
                    } catch (IOException e) {
                        aborted = true;
                        return;
                    }
                    written.addAndGet(slice);
                }
                out.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                finished.countDown();
            }
        }
    }

    private final HttpServer server;
    private final Map<String, Binary> binaries = new ConcurrentHashMap<>();
    private final Map<String, Stub> stubs = new ConcurrentHashMap<>();
    private final Map<String, Runnable> effects = new ConcurrentHashMap<>();
    private final Map<String, Queue<Stub>> onceStubs = new ConcurrentHashMap<>();
    private final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();
    private volatile Function<RecordedRequest, Stub> interceptor = request -> null;

    private FakeConfluenceServer(HttpServer server) {
        this.server = server;
    }

    static FakeConfluenceServer start() throws IOException {
        return start(false);
    }

    /** A fake that answers requests in parallel, one virtual thread per request. */
    static FakeConfluenceServer startConcurrent() throws IOException {
        return start(true);
    }

    private static FakeConfluenceServer start(boolean concurrent) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        if (concurrent) {
            server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        }
        FakeConfluenceServer fake = new FakeConfluenceServer(server);
        server.createContext("/", exchange -> {
            try {
                fake.handle(exchange);
            } finally {
                exchange.close();
            }
        });
        server.start();
        return fake;
    }

    /** The base URL the crawler config takes, with the Cloud {@code /wiki} suffix. */
    String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/wiki";
    }

    /**
     * Sees every request before the stubs do, on the thread answering it: it
     * may wait, and what it returns is the answer; {@code null} leaves the
     * answer to the stubs.
     */
    void intercept(Function<RecordedRequest, Stub> interceptor) {
        this.interceptor = interceptor;
    }

    /**
     * Runs an effect each time a request with the method reaches the path,
     * after the request is recorded and before it is answered, so that a
     * write can change what later reads answer.
     */
    void when(String method, String path, Runnable effect) {
        effects.put(method + " " + path, effect);
    }

    /** Stubs a JSON 200 for a path (or {@code path?query} when the query matters). */
    void stub(String pathOrPathQuery, String json) {
        stubs.put(pathOrPathQuery, Stub.json(json));
    }

    void stub(String pathOrPathQuery, Stub stub) {
        stubs.put(pathOrPathQuery, stub);
    }

    /** Answers a path with a binary; it wins over every other stub for the path. */
    void stub(String path, Binary binary) {
        binaries.put(path, binary);
    }

    /** Stubs a response for one HTTP method on a path; it wins over a method-less stub. */
    void stub(String method, String path, Stub stub) {
        stubs.put(method + " " + path, stub);
    }

    /** Stubs a JSON response with the given status for one HTTP method on a path. */
    void stub(String method, String path, int status, String json) {
        stub(method, path, new Stub(status, json, Map.of()));
    }

    /** The last request with {@code method} to {@code path}; fails when there was none. */
    RecordedRequest lastTo(String method, String path) {
        List<RecordedRequest> matching = requests.stream()
                .filter(r -> r.method().equals(method) && r.path().equals(path)).toList();
        if (matching.isEmpty()) {
            throw new AssertionError("no " + method + " to " + path + "; saw " + requests);
        }
        return matching.getLast();
    }

    /** Forgets the recorded requests. */
    void clearRequests() {
        requests.clear();
    }

    /** A response used exactly once for the path, before the permanent stub applies. */
    void stubOnce(String path, Stub stub) {
        onceStubs.computeIfAbsent(path, k -> new ConcurrentLinkedQueue<>()).add(stub);
    }

    List<RecordedRequest> requests() {
        return List.copyOf(requests);
    }

    /** The last request to {@code path}; fails when there was none. */
    RecordedRequest lastTo(String path) {
        List<RecordedRequest> matching = requestsTo(path);
        if (matching.isEmpty()) {
            throw new AssertionError("no request to " + path + "; saw " + requests);
        }
        return matching.getLast();
    }

    List<RecordedRequest> requestsTo(String path) {
        return requests.stream().filter(r -> r.path().equals(path)).toList();
    }

    private void handle(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        String query = exchange.getRequestURI().getRawQuery();
        String requestBody;
        try (InputStream in = exchange.getRequestBody()) {
            requestBody = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        Map<String, String> headers = new HashMap<>();
        exchange.getRequestHeaders().forEach((name, values) ->
                headers.put(name.toLowerCase(Locale.ROOT), values.getFirst()));
        RecordedRequest recorded = new RecordedRequest(exchange.getRequestMethod(), path,
                query == null ? "" : query,
                exchange.getRequestHeaders().getFirst("authorization"), requestBody, headers);
        requests.add(recorded);
        Runnable effect = effects.get(exchange.getRequestMethod() + " " + path);
        if (effect != null) {
            effect.run();
        }

        Binary binary = binaries.get(path);
        if (binary != null) {
            binary.writeTo(exchange);
            return;
        }
        Stub stub = interceptor.apply(recorded);
        Queue<Stub> once = onceStubs.get(path);
        if (stub == null && once != null) {
            stub = once.poll();
        }
        if (stub == null) {
            stub = stubs.get(exchange.getRequestMethod() + " " + path);
        }
        if (stub == null && query != null) {
            stub = stubs.get(path + "?" + query);
        }
        if (stub == null) {
            stub = stubs.get(path);
        }
        if (stub == null) {
            stub = new Stub(404, "{\"message\":\"not stubbed: " + path + "\"}", Map.of());
        }

        byte[] body = stub.body().getBytes(StandardCharsets.UTF_8);
        stub.headers().forEach((name, value) -> exchange.getResponseHeaders().add(name, value));
        if (stub.status() == 200) {
            exchange.getResponseHeaders().add("content-type", "application/json");
        }
        if (stub.status() == 204) {
            exchange.sendResponseHeaders(204, -1);
            return;
        }
        exchange.sendResponseHeaders(stub.status(), body.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(body);
        }
    }

    @Override
    public void close() {
        // A held binary would keep the dispatcher from stopping.
        binaries.values().forEach(binary -> binary.allow(binary.body.length));
        server.stop(0);
    }
}
