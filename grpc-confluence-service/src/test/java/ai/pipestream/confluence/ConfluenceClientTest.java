package ai.pipestream.confluence;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Client behavior against the fake: basic auth goes out, query params are
 * encoded, cursor pagination follows {@code _links.next} across pages, 429 is
 * retried after {@code Retry-After}, and attachment bytes stream from a
 * relative URL.
 */
class ConfluenceClientTest {

    private FakeConfluenceServer fake;
    private ConfluenceClient client;

    @BeforeEach
    void startFake() throws Exception {
        fake = FakeConfluenceServer.start();
        // No politeness gap in tests.
        client = new ConfluenceClient(fake.baseUrl(), "bot@pipestream.ai", "token-123",
                Duration.ZERO);
    }

    @AfterEach
    void stopFake() {
        fake.close();
    }

    @Test
    void sendsBasicAuthAndAcceptHeaders() throws Exception {
        fake.stub("/wiki/api/v2/spaces", ConfluenceFixtures.emptyListJson());

        client.get("/api/v2/spaces");

        List<FakeConfluenceServer.RecordedRequest> requests = fake.requestsTo("/wiki/api/v2/spaces");
        assertThat(requests).hasSize(1);
        String expected = "Basic " + Base64.getEncoder()
                .encodeToString("bot@pipestream.ai:token-123".getBytes());
        assertThat(requests.get(0).authorization()).isEqualTo(expected);
    }

    @Test
    void encodesQueryParams() throws Exception {
        fake.stub("/wiki/api/v2/pages", ConfluenceFixtures.emptyListJson());

        client.get("/api/v2/pages", Map.of("space-id", "100", "title", "a b&c"));

        assertThat(fake.requestsTo("/wiki/api/v2/pages").get(0).query())
                .contains("space-id=100")
                .contains("title=a+b%26c");
    }

    @Test
    void paginatesAcrossThreePagesViaLinksNext() throws Exception {
        fake.stub("/wiki/api/v2/pages",
                ConfluenceFixtures.pageListJson("c2",
                        ConfluenceFixtures.pageJson("1", "100", "One", "2024-03-01T00:00:00Z")));
        fake.stub("/wiki/api/v2/pages?cursor=c2",
                ConfluenceFixtures.pageListJson("c3",
                        ConfluenceFixtures.pageJson("2", "100", "Two", "2024-03-02T00:00:00Z")));
        fake.stub("/wiki/api/v2/pages?cursor=c3",
                ConfluenceFixtures.pageListJson(null,
                        ConfluenceFixtures.pageJson("3", "100", "Three", "2024-03-03T00:00:00Z")));

        ConfluenceClient.ResultPage first = client.getPage("/api/v2/pages", Map.of());
        assertThat(first.body().path("results").get(0).path("id").asText()).isEqualTo("1");
        assertThat(first.nextUrl()).endsWith("/wiki/api/v2/pages?cursor=c2");

        ConfluenceClient.ResultPage second = client.getPage(first.nextUrl(), Map.of());
        assertThat(second.body().path("results").get(0).path("id").asText()).isEqualTo("2");
        assertThat(second.nextUrl()).endsWith("cursor=c3");

        ConfluenceClient.ResultPage third = client.getPage(second.nextUrl(), Map.of());
        assertThat(third.body().path("results").get(0).path("id").asText()).isEqualTo("3");
        assertThat(third.nextUrl()).isNull();

        assertThat(fake.requestsTo("/wiki/api/v2/pages")).hasSize(3);
    }

    @Test
    void retries429AfterRetryAfter() throws Exception {
        fake.stubOnce("/wiki/api/v2/spaces", new FakeConfluenceServer.Stub(429,
                "{\"message\":\"rate limited\"}", Map.of("Retry-After", "0")));
        fake.stub("/wiki/api/v2/spaces", ConfluenceFixtures.emptyListJson());

        JsonNode body = client.get("/api/v2/spaces");

        assertThat(body.path("results").isArray()).isTrue();
        assertThat(fake.requestsTo("/wiki/api/v2/spaces")).hasSize(2);
    }

    @Test
    void failsAfterExhaustingThrottleRetries() {
        for (int i = 0; i < 6; i++) {
            fake.stubOnce("/wiki/api/v2/spaces", new FakeConfluenceServer.Stub(429,
                    "{}", Map.of("Retry-After", "0")));
        }

        assertThatThrownBy(() -> client.get("/api/v2/spaces"))
                .isInstanceOf(ConfluenceClient.ConfluenceApiException.class)
                .satisfies(e -> assertThat(
                        ((ConfluenceClient.ConfluenceApiException) e).status()).isEqualTo(429));
    }

    @Test
    void retriesAServerFaultOnADelete() throws Exception {
        fake.stubOnce("/wiki/api/v2/pages/7", new FakeConfluenceServer.Stub(500, "{}", Map.of()));
        fake.stub("/wiki/api/v2/pages/7", new FakeConfluenceServer.Stub(204, "", Map.of()));

        client.delete("/api/v2/pages/7", Map.of());

        assertThat(fake.requestsTo("/wiki/api/v2/pages/7")).hasSize(2);
    }

    @Test
    void doesNotRetryAServerFaultOnAPost() {
        fake.stubOnce("/wiki/api/v2/pages", new FakeConfluenceServer.Stub(500, "{}", Map.of()));
        fake.stub("/wiki/api/v2/pages", "{}");

        assertThatThrownBy(() -> client.post("/api/v2/pages", Map.of(),
                com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode()))
                .isInstanceOf(ConfluenceClient.ConfluenceApiException.class)
                .hasMessageContaining("500");
        assertThat(fake.requestsTo("/wiki/api/v2/pages")).hasSize(1);
    }

    @Test
    void surfacesApiErrorsWithStatus() {
        fake.stub("/wiki/api/v2/pages/999",
                new FakeConfluenceServer.Stub(404, "{\"message\":\"no page\"}", Map.of()));

        assertThatThrownBy(() -> client.get("/api/v2/pages/999"))
                .isInstanceOf(ConfluenceClient.ConfluenceApiException.class)
                .hasMessageContaining("404");
    }

    /** Reads an attachment stream to its end and closes it. */
    private static byte[] read(ConfluenceClient.StreamedBinary binary) throws Exception {
        try (java.io.InputStream in = binary.body()) {
            return in.readAllBytes();
        }
    }

    @Test
    void streamsAttachmentBytesFromRelativeUrl() throws Exception {
        byte[] png = new byte[]{1, 2, 3, 4};
        fake.stub("/wiki/download/attachments/a1/diagram.png",
                new FakeConfluenceServer.Stub(200, new String(png, java.nio.charset.StandardCharsets.ISO_8859_1), Map.of()));

        ConfluenceClient.StreamedBinary binary =
                client.openAttachmentStream("/download/attachments/a1/diagram.png");

        assertThat(binary.contentLength()).isEqualTo(png.length);
        assertThat(read(binary)).isEqualTo(png);
    }

    @Test
    void anAttachmentStreamWithNoDeclaredLengthSaysSo() throws Exception {
        byte[] png = new byte[]{1, 2, 3, 4};
        FakeConfluenceServer.Binary chunked = FakeConfluenceServer.Binary.held(png, -1);
        chunked.allow(png.length);
        fake.stub("/wiki/download/attachments/a1/diagram.png", chunked);

        ConfluenceClient.StreamedBinary binary =
                client.openAttachmentStream("/download/attachments/a1/diagram.png");

        assertThat(binary.contentLength()).isEqualTo(-1);
        assertThat(binary.contentType()).isEqualTo("application/octet-stream");
        assertThat(read(binary)).isEqualTo(png);
    }

    @Test
    void downloadFollowsMediaRedirectWithoutForwardingBasicAuth() throws Exception {
        // Confluence Cloud 302s the download route to a pre-signed media URL
        // on another origin (seen live 2026-08-24: api.media.atlassian.com).
        // The credential must stay on the tenant origin.
        try (FakeConfluenceServer media = FakeConfluenceServer.start()) {
            String signed = media.baseUrl().replace("/wiki", "") + "/file/f1/binary?token=sig";
            fake.stub("/wiki/rest/api/content/p1/child/attachment/a1/download",
                    new FakeConfluenceServer.Stub(302, "", Map.of("Location", signed)));
            media.stub("/file/f1/binary",
                    new FakeConfluenceServer.Stub(200, "png-bytes", Map.of()));

            ConfluenceClient.StreamedBinary binary = client.openAttachmentStream(
                    "/rest/api/content/p1/child/attachment/a1/download");

            assertThat(binary.contentLength()).isEqualTo("png-bytes".length());
            assertThat(new String(read(binary), java.nio.charset.StandardCharsets.ISO_8859_1))
                    .isEqualTo("png-bytes");
            assertThat(fake.requestsTo("/wiki/rest/api/content/p1/child/attachment/a1/download")
                    .getFirst().authorization()).startsWith("Basic ");
            assertThat(media.requestsTo("/file/f1/binary").getFirst().authorization()).isNull();
        }
    }

    @Test
    void downloadFailsAfterTooManyRedirects() {
        fake.stub("/wiki/loop",
                new FakeConfluenceServer.Stub(302, "", Map.of("Location", "/wiki/loop")));

        assertThatThrownBy(() -> client.openAttachmentStream("/loop"))
                .isInstanceOf(java.io.IOException.class)
                .hasMessageContaining("redirects");
        // The first request and each of the five redirects it may follow.
        assertThat(fake.requestsTo("/wiki/loop")).hasSize(6);
    }

    @Test
    void credentialOnlyGoesToTheExactTenantOrigin() {
        ConfluenceClient tenant = new ConfluenceClient("https://acme.atlassian.net/wiki",
                "bot@pipestream.ai", "token-123", Duration.ZERO);

        assertThat(tenant.onOrigin("https://acme.atlassian.net/wiki/download/a1")).isTrue();
        assertThat(tenant.onOrigin("https://ACME.atlassian.net:443/wiki/x")).isTrue();
        // A string-prefix test accepted all of these.
        assertThat(tenant.onOrigin("https://acme.atlassian.net.example.com/x")).isFalse();
        assertThat(tenant.onOrigin("https://acme.atlassian.net@example.com/x")).isFalse();
        assertThat(tenant.onOrigin("https://acme.atlassian.net:8443/x")).isFalse();
        assertThat(tenant.onOrigin("http://acme.atlassian.net/x")).isFalse();
        assertThat(tenant.onOrigin("https://api.media.atlassian.com/file/f1")).isFalse();
    }

    @Test
    void refusesToSendTheCredentialToAnOffOriginPageLink() {
        fake.stub("/wiki/api/v2/pages", """
                {"results": [], "_links": {"next": "https://example.com/wiki/api/v2/pages?cursor=x"}}
                """);

        assertThatThrownBy(() -> {
            ConfluenceClient.ResultPage page = client.getPage("/api/v2/pages", Map.of());
            client.getPage(page.nextUrl(), Map.of());
        }).isInstanceOf(java.io.IOException.class).hasMessageContaining("refusing");
    }

    @Test
    void refusesRoutePathsThatAnIdCouldHaveRedirected() {
        for (String path : List.of("/api/v2/pages/1/../../../rest/api/user",
                "/api/v2/pages/1?status=draft", "/api/v2/pages/1#x", "/api/v2/pages/1%2F..", "/api/v2/pages/%2e%2e", "/api/v2/pages/1%zz",
                "/api/v2/pages/1\\..", "/api/v2/pages/1 2", "/api/v2/pages/./1")) {
            assertThatThrownBy(() -> client.get(path))
                    .as(path)
                    .isInstanceOf(ConfluenceClient.UnsafePathException.class);
        }
        assertThat(fake.requests()).isEmpty();
        // A route that percent-encodes a free-form key still works.
        ConfluenceClient.requireSafePath("/api/v2/app/properties/my%20key%3Av1");
    }

    @Test
    void writesSendTheMethodBodyAndQuery() throws Exception {
        fake.stub("PUT", "/wiki/api/v2/pages/5", 200, "{\"id\":\"5\"}");
        fake.stub("DELETE", "/wiki/api/v2/pages/5", 204, "");
        fake.stub("POST", "/wiki/api/v2/pages", 201, "{\"id\":\"6\"}");
        com.fasterxml.jackson.databind.node.ObjectNode body =
                ConfluenceClient.responseJson().createObjectNode().put("title", "t");

        assertThat(client.put("/api/v2/pages/5", Map.of(), body).path("id").asText()).isEqualTo("5");
        FakeConfluenceServer.RecordedRequest put = fake.lastTo("PUT", "/wiki/api/v2/pages/5");
        assertThat(put.body()).isEqualTo("{\"title\":\"t\"}");
        assertThat(put.header("content-type")).isEqualTo("application/json");

        assertThat(client.delete("/api/v2/pages/5", Map.of("purge", "true")).isEmpty()).isTrue();
        assertThat(fake.lastTo("DELETE", "/wiki/api/v2/pages/5").query()).isEqualTo("purge=true");

        ConfluenceClient.JsonResponse created = client.exchange("POST", "/api/v2/pages", Map.of(), body);
        assertThat(created.status()).isEqualTo(201);
        assertThat(created.body().path("id").asText()).isEqualTo("6");
    }

    @Test
    void apiErrorsCarryRetryAfter() {
        for (int i = 0; i < 6; i++) {
            fake.stubOnce("/wiki/api/v2/pages/5", new FakeConfluenceServer.Stub(429,
                    "{}", Map.of("Retry-After", "0")));
        }
        fake.stub("DELETE", "/wiki/api/v2/pages/6",
                new FakeConfluenceServer.Stub(409, "{}", Map.of("Retry-After", "soon")));

        assertThatThrownBy(() -> client.delete("/api/v2/pages/5", Map.of()))
                .isInstanceOfSatisfying(ConfluenceClient.ConfluenceApiException.class,
                        e -> assertThat(e.retryAfterSeconds()).isZero());
        assertThatThrownBy(() -> client.delete("/api/v2/pages/6", Map.of()))
                .isInstanceOfSatisfying(ConfluenceClient.ConfluenceApiException.class, e -> {
                    assertThat(e.status()).isEqualTo(409);
                    assertThat(e.retryAfterSeconds()).isEqualTo(-1);
                });
    }

    @Test
    void multipartUploadsStreamTheFileOnce() throws Exception {
        fake.stub("POST", "/wiki/rest/api/content/5/child/attachment", 200, "{\"results\":[]}");
        java.util.Map<String, String> fields = new java.util.LinkedHashMap<>();
        fields.put("minorEdit", "true");

        client.uploadMultipart("POST", "/rest/api/content/5/child/attachment", fields, "a.txt",
                "text/plain", new java.io.ByteArrayInputStream("hello".getBytes()));

        FakeConfluenceServer.RecordedRequest request =
                fake.lastTo("POST", "/wiki/rest/api/content/5/child/attachment");
        assertThat(request.header("x-atlassian-token")).isEqualTo("no-check");
        assertThat(request.header("transfer-encoding")).isEqualTo("chunked");
        assertThat(request.body()).contains("name=\"minorEdit\"\r\n\r\ntrue\r\n")
                .contains("filename=\"a.txt\"\r\nContent-Type: text/plain\r\n\r\nhello\r\n");
        assertThatThrownBy(() -> client.uploadMultipart("POST",
                "/rest/api/content/5/child/attachment", fields, "a\nb", "text/plain",
                new java.io.ByteArrayInputStream(new byte[0])))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void appPropertyCallsGoThroughTheForgeAppWhenOneIsSet() throws Exception {
        fake.stub("POST", "/trigger", 200,
                "{\"status\":201,\"body\":{\"key\":\"k 1\",\"value\":{\"a\":1}}}");
        fake.stub("/wiki/api/v2/spaces", ConfluenceFixtures.emptyListJson());
        client.forgeApp(new ConfluenceClient.ForgeApp(fake.baseUrl().replace("/wiki", "") + "/trigger",
                "trigger-secret"));

        ConfluenceClient.JsonResponse answer = client.exchange("PUT", "/api/v2/app/properties/k%201",
                Map.of("x", "y z"), ConfluenceClient.responseJson().readTree("{\"a\":1}"));
        client.get("/api/v2/spaces");

        assertThat(answer.status()).isEqualTo(201);
        assertThat(answer.body().path("key").asText()).isEqualTo("k 1");
        FakeConfluenceServer.RecordedRequest sent = fake.lastTo("POST", "/trigger");
        assertThat(sent.authorization()).isNull();
        assertThat(sent.headers().get("x-pipestream-queue-secret")).isEqualTo("trigger-secret");
        assertThat(ConfluenceClient.responseJson().readTree(sent.body()))
                .isEqualTo(ConfluenceClient.responseJson().readTree(
                        "{\"method\":\"PUT\",\"path\":\"/wiki/api/v2/app/properties/k%201?x=y+z\","
                                + "\"body\":{\"a\":1}}"));
        assertThat(fake.requestsTo("/wiki/api/v2/app/properties/k 1")).isEmpty();
        assertThat(fake.requestsTo("/wiki/api/v2/spaces")).hasSize(1)
                .allMatch(request -> request.headers().get("x-pipestream-queue-secret") == null);
    }

    @Test
    void anErrorFromConfluenceThroughTheForgeAppKeepsItsStatus() {
        fake.stub("POST", "/trigger", 200, "{\"status\":404,\"body\":{\"errors\":[]}}");
        client.forgeApp(new ConfluenceClient.ForgeApp(fake.baseUrl().replace("/wiki", "") + "/trigger",
                "trigger-secret"));

        assertThatThrownBy(() -> client.get("/api/v2/app/properties/missing"))
                .isInstanceOfSatisfying(ConfluenceClient.ConfluenceApiException.class,
                        e -> assertThat(e.status()).isEqualTo(404));
    }

    @Test
    void aForgeAppNeedsBothItsUrlAndItsSecret() {
        assertThat(ConfluenceClient.ForgeApp.fromEnvironment(Map.of())).isNull();
        assertThatThrownBy(() -> ConfluenceClient.ForgeApp.fromEnvironment(
                Map.of(ConfluenceClient.ForgeApp.ENV_URL, "https://example.com/t")))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
