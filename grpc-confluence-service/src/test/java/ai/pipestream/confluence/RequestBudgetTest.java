package ai.pipestream.confluence;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** The order in which a request budget lets callers send. */
class RequestBudgetTest {

    private static final int PER_SECOND = 20;
    private static final int CALLERS = 20;

    @Test
    void callersWaitingForTheRateSendInArrivalOrder() throws Exception {
        try (FakeConfluenceServer server = FakeConfluenceServer.start();
             HttpClient http = HttpClient.newHttpClient()) {
            server.intercept(request -> FakeConfluenceServer.Stub.json("{}"));
            RequestBudget budget = new RequestBudget(new ConfluenceLimits(CALLERS, PER_SECOND, 1));
            for (int spent = 0; spent < PER_SECOND; spent++) {
                send(budget, http, server, "spent");
            }
            server.clearRequests();

            List<FutureTask<Integer>> callers = new ArrayList<>();
            for (int caller = 0; caller < CALLERS; caller++) {
                String name = "caller-" + caller;
                Callable<Integer> call = () -> send(budget, http, server, name);
                FutureTask<Integer> task = new FutureTask<>(call);
                callers.add(task);
                awaitParked(Thread.ofPlatform().start(task));
            }
            for (FutureTask<Integer> caller : callers) {
                assertThat(caller.get()).isEqualTo(200);
            }

            assertThat(server.requests()).extracting(FakeConfluenceServer.RecordedRequest::query)
                    .containsExactlyElementsOf(IntStream.range(0, CALLERS)
                            .mapToObj(caller -> "caller-" + caller).toList());
        }
    }

    private static int send(RequestBudget budget, HttpClient http, FakeConfluenceServer server,
                            String name) throws Exception {
        return budget.send(http, HttpRequest.newBuilder(URI.create(server.baseUrl() + "/order?" + name))
                .build(), HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    /** Waits until {@code caller} waits for its turn or has ended. */
    private static void awaitParked(Thread caller) throws InterruptedException {
        while (true) {
            switch (caller.getState()) {
                case WAITING, TIMED_WAITING, TERMINATED -> {
                    return;
                }
                default -> Thread.sleep(1);
            }
        }
    }
}
