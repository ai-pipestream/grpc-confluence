package ai.pipestream.confluence;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.StringNode;
import org.junit.jupiter.api.Test;

import java.util.Locale;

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
    void theNameInAnAdfMentionIsADisplayName() throws Exception {
        String adf = "{\"type\":\"mention\",\"attrs\":{\"id\":\"" + ACCOUNT + "\",\"text\":\"@Ada Lovelace\"}},"
                + "{\"type\":\"text\",\"text\":\"by Ada Lovelace, mail @ noon\"}";
        String file = "{\"value\":" + StringNode.valueOf(adf) + "}";
        assertThat(RecordingScrubber.leaks(file)).contains("name of a mentioned user");

        String scrubbed = new RecordingScrubber().scrub(json(file)).toString();
        assertThat(scrubbed).contains("@User 1", "by User 1, mail @ noon").doesNotContain("Lovelace");
        assertThat(RecordingScrubber.leaks(scrubbed)).isEmpty();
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

    @Test
    void anAuthorizationCredentialNeedsItsSchemeAsAWordAndSixteenCharacters() {
        String credential = "Ym90QHBpcGVzdHJlYW0uYWk6dG9rZW4xMjM=";
        assertThat(RecordingScrubber.leaks("Bearer\t" + credential)).contains("authorization credential");
        assertThat(RecordingScrubber.leaks("Basic \r\n " + credential)).contains("authorization credential");
        assertThat(RecordingScrubber.leaks("xBasic " + credential)).doesNotContain("authorization credential");
        assertThat(RecordingScrubber.leaks("_Bearer " + credential)).doesNotContain("authorization credential");
        assertThat(RecordingScrubber.leaks("basic " + credential)).doesNotContain("authorization credential");
        assertThat(RecordingScrubber.leaks("Basic" + credential)).doesNotContain("authorization credential");
        assertThat(RecordingScrubber.leaks("Basic\u00A0" + credential)).doesNotContain("authorization credential");
        assertThat(RecordingScrubber.leaks("Basic Abcdefghij12345")).isEmpty();
        assertThat(RecordingScrubber.leaks("Basic Abcdefghij123456")).containsExactly("authorization credential");
        assertThat(new RecordingScrubber().scrub("(Bearer Abc.def/123+456=xyz) next"))
                .isEqualTo("(token-1) next");
    }

    @Test
    void aJwtNeedsTwoPartsOfEightCharactersAndMayEndAfterTheSecondDot() {
        assertThat(RecordingScrubber.leaks("eyJhbGci.eyJzdWIiOiIx.sig")).isEmpty();
        assertThat(RecordingScrubber.leaks("eyJhbGciOiJ.short.sig")).isEmpty();
        assertThat(RecordingScrubber.leaks("eyJhbGciOiJ.eyJzdWIiOiIx")).isEmpty();
        assertThat(RecordingScrubber.leaks("eyJhbGciOiJ.eyJzdWIiOiIx.")).containsExactly("token");
        assertThat(new RecordingScrubber().scrub("t=xeyJhbGciOiJ.eyJzdWIi-_Ix.c2ln.tail"))
                .isEqualTo("t=xtoken-1.tail");
    }

    @Test
    void anApiTokenNeedsItsPrefixAsAWordAndEightCharacters() {
        assertThat(RecordingScrubber.leaks("ATBTT3xFfGF0T")).containsExactly("token");
        assertThat(RecordingScrubber.leaks("ATBTT3xFfGF0")).isEmpty();
        assertThat(RecordingScrubber.leaks("ATaTT3xFfGF0T4JN")).isEmpty();
        assertThat(RecordingScrubber.leaks("xATATT3xFfGF0T4JN")).isEmpty();
        assertThat(RecordingScrubber.leaks("AT")).isEmpty();
        assertThat(new RecordingScrubber().scrub("key:ATCTT3x-F_G=0T4;")).isEqualTo("key:token-1;");
    }

    @Test
    void aSiteHostIsReplacedInAnyCaseWithEveryLabelBeforeTheSuffix() {
        RecordingScrubber scrubber = new RecordingScrubber();
        assertThat(scrubber.scrub("https://Acme.Sub-1.ATLASSIAN.Net/wiki"))
                .isEqualTo("https://site-1.example.invalid/wiki");
        assertThat(scrubber.scrub("see acme.sub-1.atlassian.net.")).isEqualTo("see site-1.example.invalid.");
        assertThat(scrubber.scrub("host ..atlassian.net and atlassian.net and x.atlassian.ne"))
                .isEqualTo("host ..atlassian.net and atlassian.net and x.atlassian.ne");
    }

    @Test
    void aCloudIdIsFoundAfterEachOfItsPrefixes() {
        String zero = "00000000-0000-0000-0000-000000000001";
        for (String prefix : new String[] {"/ex/confluence/", "cloudId=", "/tenantinfo/",
                "ari:cloud:confluence:", "ari:cloud::", "ari:cloud:a.b-c:"}) {
            assertThat(new RecordingScrubber().scrub(prefix + CLOUD + "/x"))
                    .as(prefix).isEqualTo(prefix + zero + "/x");
        }
        for (String prefix : new String[] {"cloudid=", "ari:cloud:Confluence:", "ari:cloud:confluence", "/ex/"}) {
            assertThat(new RecordingScrubber().scrub(prefix + CLOUD)).as(prefix).isEqualTo(prefix + CLOUD);
        }
        assertThat(new RecordingScrubber().scrub("cloudId=" + CLOUD.substring(0, 35)))
                .isEqualTo("cloudId=" + CLOUD.substring(0, 35));
    }

    @Test
    void anAccountIdNeedsFourToEightDigitsAndWordBoundaries() {
        String uuid = ACCOUNT.substring(ACCOUNT.indexOf(':') + 1);
        assertThat(RecordingScrubber.leaks("1234:" + uuid)).containsExactly("account id");
        assertThat(RecordingScrubber.leaks("12345678:" + uuid + ".")).containsExactly("account id");
        assertThat(RecordingScrubber.leaks("123:" + uuid)).isEmpty();
        assertThat(RecordingScrubber.leaks("123456789:" + uuid)).isEmpty();
        assertThat(RecordingScrubber.leaks("x" + ACCOUNT)).isEmpty();
        assertThat(RecordingScrubber.leaks(ACCOUNT + "x")).isEmpty();
        assertThat(RecordingScrubber.leaks(ACCOUNT + "_")).isEmpty();
        assertThat(RecordingScrubber.leaks(ACCOUNT.replace(':', ';'))).isEmpty();
    }

    @Test
    void aLegacyAccountIdIsExactlyTwentyFourLowerCaseHexDigits() {
        assertThat(RecordingScrubber.leaks("/" + LEGACY_ACCOUNT + "/")).containsExactly("account id");
        assertThat(RecordingScrubber.leaks("x" + LEGACY_ACCOUNT + "z")).containsExactly("account id");
        assertThat(RecordingScrubber.leaks(LEGACY_ACCOUNT + "a")).isEmpty();
        assertThat(RecordingScrubber.leaks("F" + LEGACY_ACCOUNT)).isEmpty();
        assertThat(RecordingScrubber.leaks("-" + LEGACY_ACCOUNT)).isEmpty();
        assertThat(RecordingScrubber.leaks(LEGACY_ACCOUNT + "-")).isEmpty();
        assertThat(RecordingScrubber.leaks(LEGACY_ACCOUNT.substring(1))).isEmpty();
        assertThat(RecordingScrubber.leaks(LEGACY_ACCOUNT.toUpperCase(Locale.ROOT))).isEmpty();
    }

    @Test
    void anEncodedAccountIdStartsAfterAnEscapeOrANonAlphanumeric() {
        String encoded = ACCOUNT.replace(":", "%3A");
        assertThat(RecordingScrubber.leaks("%22" + encoded)).containsExactly("account id");
        assertThat(RecordingScrubber.leaks("=" + encoded + "&")).containsExactly("account id");
        assertThat(RecordingScrubber.leaks("x" + encoded)).isEmpty();
        assertThat(RecordingScrubber.leaks("%2G" + encoded)).isEmpty();
        assertThat(RecordingScrubber.leaks(encoded + "x")).isEmpty();
        assertThat(RecordingScrubber.leaks(ACCOUNT.replace(":", "%3B"))).isEmpty();
        assertThat(RecordingScrubber.leaks("123%3A" + ACCOUNT.substring(ACCOUNT.indexOf(':') + 1))).isEmpty();
    }

    @Test
    void anEmailNeedsAHostOfTwoLabelsAndStopsAtTheLastWholeLabel() {
        assertThat(RecordingScrubber.leaks("ada@localhost")).isEmpty();
        assertThat(RecordingScrubber.leaks("ada@acme..example")).isEmpty();
        assertThat(RecordingScrubber.leaks("@acme.example")).isEmpty();
        assertThat(RecordingScrubber.leaks("ada@.example")).isEmpty();
        RecordingScrubber scrubber = new RecordingScrubber();
        assertThat(scrubber.scrub("<a.b+c%d_e-f@x-1.co.uk.>")).isEqualTo("<user-1@example.invalid.>");
        assertThat(scrubber.scrub("to:a@b.c,d@e.f;")).isEqualTo("to:user-2@example.invalid,user-3@example.invalid;");
    }

    @Test
    void anOpaqueValueIsThirtyTwoMixedWordCharactersAndItsPadding() {
        String mixed = "Abcdefghij0123456789ABCDEFGHIJ_k";
        assertThat(RecordingScrubber.leaks(mixed)).containsExactly("token");
        assertThat(RecordingScrubber.leaks(mixed.substring(1))).isEmpty();
        assertThat(RecordingScrubber.leaks(mixed.toLowerCase(Locale.ROOT))).isEmpty();
        assertThat(RecordingScrubber.leaks(mixed.substring(0, 16) + "-" + mixed.substring(16))).isEmpty();
        RecordingScrubber scrubber = new RecordingScrubber();
        assertThat(scrubber.scrub("c=" + mixed + "==&x")).isEqualTo("c=opaque-1&x");
        assertThat(scrubber.scrub("c=" + mixed + "x===")).isEqualTo("c=opaque-2=");
    }

    @Test
    void textOutsideAsciiNeverJoinsOrSplitsAMatch() {
        RecordingScrubber scrubber = new RecordingScrubber();
        assertThat(scrubber.scrub("\uD83D\uDE00ada@acme.example\u4E2D")).isEqualTo("\uD83D\uDE00user-1@example.invalid\u4E2D");
        assertThat(scrubber.scrub("\u00E9" + ACCOUNT + "\u00E9")).isEqualTo("\u00E9account-1\u00E9");
        assertThat(scrubber.scrub("x.atlass\u0131an.net")).isEqualTo("x.atlass\u0131an.net");
        assertThat(RecordingScrubber.leaks("\u00E9Basic Abcdefghij123456")).containsExactly("authorization credential");
    }
}
