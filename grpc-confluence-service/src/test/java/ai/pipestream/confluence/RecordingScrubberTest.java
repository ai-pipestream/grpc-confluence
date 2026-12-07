package ai.pipestream.confluence;

import tools.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RecordingScrubberTest {

    private static final String ACCOUNT = "712020:0a1b2c3d-1111-4222-8333-444455556666";
    private static final String LEGACY_ACCOUNT = "5b10a2844c20165700ede21a";
    private static final String CLOUD = "9f8e7d6c-aaaa-4bbb-8ccc-ddddeeeeffff";
    private static final String JWT =
            "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.c2lnbmF0dXJlLXZhbHVl";
    private static final String CURSOR = "eyJpZCI6IjEyMzQ1Njc4OSIsImNvbnRlbnRPcmRlciI6ImlkIn0=";

    private static JsonNode json(String text) throws Exception {
        return RecordedExchange.JSON.readTree(text);
    }

    @Test
    void siteAccountAndCredentialValuesBecomePlaceholders() throws Exception {
        RecordingScrubber scrubber = new RecordingScrubber();
        JsonNode out = scrubber.scrub(json("""
                {"authorId":"%s","lastOwnerId":"%s",
                 "accountId":"unusual-account-form",
                 "email":"ada@acme.example","displayName":"Ada Lovelace","publicName":"Ada",
                 "profilePicture":{"path":"/wiki/aa-avatar/abc","isDefault":false},
                 "ari":"ari:cloud:confluence:%s:page/123",
                 "location":"https://api.media.atlassian.com/file/1/binary?token=%s&client=x",
                 "header":"Basic Ym90QHBpcGVzdHJlYW0uYWk6dG9rZW4xMjM=",
                 "apiToken":"ATATT3xFfGF0T4JNjabcdefGHIJ1234567890",
                 "_links":{"base":"https://acme.atlassian.net/wiki",
                           "next":"/wiki/api/v2/pages?cursor=%s"}}
                """.formatted(ACCOUNT, LEGACY_ACCOUNT, CLOUD, JWT, CURSOR)));

        assertThat(out.path("authorId").asString()).isEqualTo("account-1");
        assertThat(out.path("lastOwnerId").asString()).isEqualTo("account-2");
        assertThat(out.path("accountId").asString()).isEqualTo("account-3");
        assertThat(out.path("email").asString()).isEqualTo("user-1@example.invalid");
        assertThat(out.path("displayName").asString()).isEqualTo("User 1");
        assertThat(out.path("publicName").asString()).isEqualTo("User 2");
        assertThat(out.path("profilePicture").path("path").asString()).isEqualTo("/avatars/avatar-1.png");
        assertThat(out.path("profilePicture").path("isDefault").asBoolean()).isFalse();
        assertThat(out.path("ari").asString())
                .isEqualTo("ari:cloud:confluence:00000000-0000-0000-0000-000000000001:page/123");
        assertThat(out.path("location").asString())
                .isEqualTo("https://api.media.atlassian.com/file/1/binary?token=token-1&client=x");
        assertThat(out.path("header").asString()).isEqualTo("token-2");
        assertThat(out.path("apiToken").asString()).isEqualTo("token-3");
        assertThat(out.path("_links").path("base").asString())
                .isEqualTo("https://site-1.example.invalid/wiki");
        assertThat(out.path("_links").path("next").asString())
                .isEqualTo("/wiki/api/v2/pages?cursor=opaque-1");
        assertThat(RecordingScrubber.leaks(out.toString())).isEmpty();
    }

    @Test
    void aValueKeepsItsPlaceholderWhereverItAppears() throws Exception {
        RecordingScrubber scrubber = new RecordingScrubber();
        scrubber.site("wiki.internal.example:8443");
        scrubber.email("bot@pipestream.ai");
        scrubber.secret("s3cret-Token-value");
        scrubber.scrub(json("{\"accountId\":\"unusual-account-form\",\"displayName\":\"Ada Lovelace\","
                + "\"cloudId\":\"" + CLOUD + "\"}"));

        assertThat(scrubber.scrub("/wiki/api/v2/users/unusual-account-form"))
                .isEqualTo("/wiki/api/v2/users/account-1");
        assertThat(scrubber.scrub("<p>Written by Ada Lovelace for bot@pipestream.ai</p>"))
                .isEqualTo("<p>Written by User 1 for user-1@example.invalid</p>");
        assertThat(scrubber.scrub("https://wiki.internal.example:8443/wiki/x?key=s3cret-Token-value&c="
                + CLOUD)).isEqualTo("https://site-1.example.invalid/wiki/x?key=token-1&c="
                        + "00000000-0000-0000-0000-000000000001");
        assertThat(scrubber.scrub("first " + ACCOUNT + " then " + LEGACY_ACCOUNT + " then " + ACCOUNT))
                .isEqualTo("first account-2 then account-3 then account-2");
    }

    @Test
    void anAccountIdUsedAsADisplayNameKeepsOnePlaceholder() throws Exception {
        RecordingScrubber scrubber = new RecordingScrubber();
        JsonNode out = scrubber.scrub(json("""
                {"user":{"displayName":"712020:0a1b2c3d","accountId":"712020:0a1b2c3d"},
                 "authorId":"712020:0a1b2c3d",
                 "restrictions":{"user":[{"accountId":"712020:0a1b2c3d"}]}}"""));

        String placeholder = out.path("authorId").asString();
        assertThat(placeholder).doesNotContain("712020");
        assertThat(out.path("user").path("accountId").asString()).isEqualTo(placeholder);
        assertThat(out.path("user").path("displayName").asString()).isEqualTo(placeholder);
        assertThat(out.path("restrictions").path("user").path(0).path("accountId").asString())
                .isEqualTo(placeholder);
    }

    @Test
    void ordinaryValuesAreKept() throws Exception {
        RecordingScrubber scrubber = new RecordingScrubber();
        scrubber.scrub(json("{\"displayName\":\"Page\"}"));
        String kept = """
                {"id":"123456789","type":"Page","title":"pipestream-live-write-20261110T120000Z-ab12cd34",
                 "localId":"0a1b2c3d-1111-4222-8333-444455556666",
                 "sha256":"ba0c6921a1cfcbbc79de31f15a30d7e6a1f86790997ca88a64899eb22dbe1c27",
                 "text":"Basic information about a Bearer of news",
                 "embedUrl":"https://www.atlassian.com/",
                 "webui":"/spaces/CLAUDEGRPC/pages/123456789/pipestream-live-write-20261110T120000Z",
                 "number":1.50}""";
        JsonNode in = json(kept);
        assertThat(scrubber.scrub(in)).isEqualTo(in);
        assertThat(RecordingScrubber.leaks(kept)).isEmpty();
    }

    @Test
    void scrubbingAgainChangesNothing() throws Exception {
        RecordingScrubber scrubber = new RecordingScrubber();
        JsonNode once = scrubber.scrub(json("{\"accountId\":\"" + ACCOUNT + "\",\"displayName\":\"Ada\","
                + "\"email\":\"ada@acme.example\",\"profilePicture\":{\"path\":\"/a.png\"},"
                + "\"self\":\"https://acme.atlassian.net/wiki/rest/api/user?accountId=" + ACCOUNT + "\"}"));
        assertThat(scrubber.scrub(once)).isEqualTo(once);
    }

    @Test
    void anAccountIdInAUrlBecomesItsPlaceholder() throws Exception {
        RecordingScrubber scrubber = new RecordingScrubber();
        String encoded = ACCOUNT.replace(":", "%3A");
        JsonNode out = scrubber.scrub(json("{\"accountId\":\"" + ACCOUNT + "\","
                + "\"self\":\"/wiki/rest/api/user/memberof?accountId=" + encoded + "\"}"));

        assertThat(out.path("self").asString())
                .isEqualTo("/wiki/rest/api/user/memberof?accountId=account-1");
        assertThat(scrubber.scrub("user%3D%22" + ACCOUNT.replace(":", "%3a") + "%22"))
                .isEqualTo("user%3D%22account-1%22");
        assertThat(RecordingScrubber.leaks("accountId=" + encoded)).containsExactly("account id");
    }

    @Test
    void leaksNamesWhatAScrubMustRemove() {
        assertThat(RecordingScrubber.leaks("https://acme.atlassian.net/wiki")).contains("site hostname");
        assertThat(RecordingScrubber.leaks("mail ada@acme.example")).containsExactly("email address");
        assertThat(RecordingScrubber.leaks("Authorization: Basic Ym90QHBpcGVzdHJlYW0uYWk6dG9rZW4xMjM="))
                .contains("authorization credential");
        assertThat(RecordingScrubber.leaks(JWT)).containsExactly("token");
        assertThat(RecordingScrubber.leaks("ATATT3xFfGF0T4JNjabcdefGHIJ1234567890")).contains("token");
        assertThat(RecordingScrubber.leaks("cursor=" + CURSOR)).containsExactly("token");
        assertThat(RecordingScrubber.leaks(ACCOUNT)).containsExactly("account id");
        assertThat(RecordingScrubber.leaks("id " + LEGACY_ACCOUNT)).containsExactly("account id");
        assertThat(RecordingScrubber.leaks("user-1@example.invalid at site-1.example.invalid")).isEmpty();
    }

    @Test
    void theSharedAddressGetsTheJoinPlaceholderInAnyCase() throws Exception {
        RecordingScrubber scrubber = new RecordingScrubber();
        scrubber.joinEmail("Ada.Lovelace@Acme.example");
        scrubber.email("Ada.Lovelace@Acme.example");

        assertThat(scrubber.scrub(json("{\"email\":\"ada.lovelace@acme.example\"}")).path("email").asString())
                .isEqualTo(RecordingScrubber.JOIN_EMAIL);
        assertThat(scrubber.scrub("login Ada.Lovelace@Acme.example, other bob@acme.example"))
                .startsWith("login join-proof@example.invalid, other user-").doesNotContain("acme");
    }
}
