package ai.pipestream.confluence;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import tools.jackson.databind.JsonNode;
import java.io.InputStream;

/**
 * A stand-in for the event queue web trigger of the Forge app: holds events
 * until they are acknowledged, as the app does.
 */
final class FakeForgeQueue implements AutoCloseable {

    /** The secret the queue expects. */
    static final String SECRET = "queue-secret";

    private final HttpServer server;
    private final Map<String, String> held = new LinkedHashMap<>();
    private final List<List<String>> acknowledged = new CopyOnWriteArrayList<>();
    private final AtomicInteger takes = new AtomicInteger();
    private final AtomicInteger refused = new AtomicInteger();

    private FakeForgeQueue(HttpServer server) {
        this.server = server;
    }

    /**
     * Starts a queue on a free port of this host.
     *
     * @return the queue
     * @throws IOException when no port can be bound
     */
    static FakeForgeQueue start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        FakeForgeQueue queue = new FakeForgeQueue(server);
        server.createContext("/queue", exchange -> {
            String text;
            try (InputStream in = exchange.getRequestBody()) {
                text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
            String answer;
            int status = 200;
            if (!SECRET.equals(exchange.getRequestHeaders().getFirst(ForgeEventQueue.SECRET_HEADER))) {
                queue.refused.incrementAndGet();
                status = 401;
                answer = "{\"message\":\"wrong secret\"}";
            } else {
                JsonNode body = RecordedExchange.JSON.readTree(text);
                answer = queue.answer(body);
            }
            byte[] bytes = answer.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("content-type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        server.start();
        return queue;
    }

    private synchronized String answer(JsonNode body) {
        if (body.path("action").asString("").equals("ack")) {
            List<String> keys = new ArrayList<>();
            body.path("keys").forEach(key -> keys.add(key.asString()));
            keys.forEach(held::remove);
            acknowledged.add(keys);
            return "{}";
        }
        takes.incrementAndGet();
        int max = body.path("max").asInt(100);
        List<String> events = new ArrayList<>();
        for (Map.Entry<String, String> event : held.entrySet()) {
            if (events.size() == max) {
                break;
            }
            events.add("{\"key\":\"" + event.getKey() + "\",\"event\":" + event.getValue() + "}");
        }
        return "{\"events\":[" + String.join(",", events) + "]}";
    }

    /** The URL of the web trigger. */
    String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/queue";
    }

    /**
     * Queues one event.
     *
     * @param key the queue key
     * @param event the product event, as Forge delivers it
     */
    synchronized void add(String key, String event) {
        held.put(key, event);
    }

    /** The keys of the events the queue holds, oldest first. */
    synchronized List<String> held() {
        return List.copyOf(held.keySet());
    }

    /** Every key acknowledged so far, in order. */
    List<String> acknowledged() {
        List<String> keys = new ArrayList<>();
        acknowledged.forEach(keys::addAll);
        return keys;
    }

    /** How many times the queue was read. */
    int takes() {
        return takes.get();
    }

    /** How many requests came with another secret. */
    int refused() {
        return refused.get();
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
