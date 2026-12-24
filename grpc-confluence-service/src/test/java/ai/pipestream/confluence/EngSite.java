package ai.pipestream.confluence;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import opennlp.tools.util.StringUtil;

/**
 * The fake site the platform tests read: the space ENG (id 100) with two
 * pages, a blog post, comments, an attachment, a tree of non-page content,
 * permissions and the principals they name.
 */
final class EngSite {

    static final String SPACES = "/wiki/api/v2/spaces";
    static final String PAGES = "/wiki/api/v2/pages";
    static final String BLOG_POSTS = "/wiki/api/v2/blogposts";
    /** When the blog post and the child page were last changed. */
    static final Instant T1 = Instant.parse("2024-03-01T00:00:00Z");
    /** When the first page was last changed. */
    static final Instant T2 = Instant.parse("2024-03-02T00:00:00Z");

    private EngSite() {
    }

    /**
     * Stubs one ENG space with two pages, a blog post, a tree under the first page, permissions and principals.
     *
     * @param fake the fake site
     * @param spaces takes ENG; the site lists these spaces, as id, key and name, and one with a fourth
     *        element only when a request names it
     */
    static void stub(FakeConfluenceServer fake, List<String[]> spaces) {
        spaces.add(new String[] {"100", "ENG", "Engineering"});
        fake.intercept(request -> {
            if (!request.method().equals("GET")) {
                return null;
            }
            if (request.path().equals(SPACES)) {
                List<String> ids = named(request.params().get("ids"));
                List<String> keys = named(request.params().get("keys"));
                return FakeConfluenceServer.Stub.json(ConfluenceFixtures.spaceListJson(null, spaces.stream()
                        .filter(space -> ids.isEmpty() && keys.isEmpty() && space.length == 3 || ids.contains(space[0])
                                || keys.contains(space[1]))
                        .map(space -> ConfluenceFixtures.spaceJson(space[0], space[1], space[2]))
                        .toArray(String[]::new)));
            }
            boolean list = request.path().equals(PAGES) || request.path().equals(BLOG_POSTS);
            boolean properties = request.path().startsWith(SPACES + "/") && request.path().endsWith("/properties");
            if (list && !request.params().getOrDefault("space-id", "100").equals("100")
                    || properties && !request.path().equals(SPACES + "/100/properties")) {
                return FakeConfluenceServer.Stub.json(ConfluenceFixtures.emptyListJson());
            }
            return null;
        });
        fake.stub(SPACES + "/100/properties", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.spacePropertyJson("sp1", "custom-theme", "\"blue\"")));
        fake.stub(SPACES + "/100/permissions", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"sp-1\",\"principal\":{\"type\":\"group\",\"id\":\"g1\"},"
                        + "\"operation\":{\"key\":\"read\",\"targetType\":\"space\"}}"));
        fake.stub(PAGES, ConfluenceFixtures.pageListJson(null,
                ConfluenceFixtures.pageJson("200", "100", "Design Doc", T2.toString()), childPage()));
        fake.stub(PAGES + "/200/footer-comments", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.footerCommentJson("c1", "200")));
        fake.stub(PAGES + "/200/inline-comments", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.inlineCommentJson("c2", "200")));
        fake.stub(PAGES + "/200/attachments", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.attachmentJson("a1", "200")));
        fake.stub(PAGES + "/200/labels", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.labelJson("l1", "design")));
        fake.stub(PAGES + "/200/properties", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.propertyJson("p1", "editor", "\"v2\"")));
        fake.stub(PAGES + "/200/properties/p1", ConfluenceFixtures.propertyJson("p1", "editor", "\"v2\""));
        fake.stub(SPACES + "/100/properties/sp1",
                ConfluenceFixtures.spacePropertyJson("sp1", "custom-theme", "\"blue\""));
        fake.stub(PAGES + "/200/restriction-state", "{\"state\":\"VIEW_RESTRICTED\"}");
        fake.stub(PAGES + "/200/permissions", ConfluenceFixtures.listJson(null, "",
                "{\"operation\":\"read\",\"principal\":{\"principalType\":\"user\",\"principalId\":\"abc\"}}"));
        fake.stub(BLOG_POSTS, ConfluenceFixtures.blogPostListJson(null,
                ConfluenceFixtures.blogPostJson("300", "100", "Release notes", T1.toString())));
        stubEmptyChildren(fake, "pages/201");
        stubEmptyChildren(fake, "blogposts/300");
        // Under the first page: a folder holding a whiteboard and a Smart Link, and a database.
        fake.stub(PAGES + "/200/direct-children", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"f1\",\"type\":\"folder\",\"title\":\"Folder\",\"status\":\"current\"}",
                "{\"id\":\"d1\",\"type\":\"database\",\"title\":\"Tracker\",\"status\":\"current\"}"));
        fake.stub("/wiki/api/v2/folders/f1", "{\"id\":\"f1\",\"type\":\"folder\",\"title\":\"Folder\","
                + "\"spaceId\":\"100\",\"status\":\"current\",\"parentId\":\"200\",\"parentType\":\"page\"}");
        fake.stub("/wiki/api/v2/folders/f1/direct-children", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"w1\",\"type\":\"whiteboard\",\"title\":\"Board\",\"status\":\"current\"}",
                "{\"id\":\"e1\",\"type\":\"embed\",\"title\":\"Link\",\"status\":\"current\"}"));
        fake.stub("/wiki/api/v2/whiteboards/w1", "{\"id\":\"w1\",\"type\":\"whiteboard\",\"title\":\"Board\","
                + "\"spaceId\":\"100\",\"status\":\"current\",\"parentId\":\"f1\",\"parentType\":\"folder\"}");
        fake.stub("/wiki/api/v2/embeds/e1", "{\"id\":\"e1\",\"type\":\"embed\",\"title\":\"Link\","
                + "\"spaceId\":\"100\",\"status\":\"current\",\"embedUrl\":\"https://x\","
                + "\"parentId\":\"f1\",\"parentType\":\"folder\"}");
        fake.stub("/wiki/api/v2/databases/d1", "{\"id\":\"d1\",\"type\":\"database\",\"title\":\"Tracker\","
                + "\"spaceId\":\"100\",\"status\":\"current\",\"parentId\":\"200\",\"parentType\":\"page\"}");
        fake.stub("/wiki/api/v2/databases/d1/fields", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"fld1\",\"name\":\"Done\",\"type\":\"checkbox\"}"));
        fake.stub("/wiki/api/v2/databases/d1/entries", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"row1\",\"databaseId\":\"d1\",\"values\":{\"fld1\":{\"type\":\"checkbox\","
                        + "\"value\":true}}}"));
        for (String leaf : List.of("whiteboards/w1", "embeds/e1", "databases/d1")) {
            fake.stub("/wiki/api/v2/" + leaf + "/direct-children", ConfluenceFixtures.emptyListJson());
        }
        // The directory lists one group; the page's permission names a user outside it.
        fake.stub("/wiki/rest/api/group", "{\"results\":[{\"type\":\"group\",\"name\":\"staff\",\"id\":\"g1\"}],"
                + "\"start\":0,\"limit\":25,\"size\":1}");
        fake.stub("/wiki/rest/api/group/g1/membersByGroupId", "{\"results\":[{\"accountId\":\"m1\","
                + "\"accountType\":\"atlassian\",\"email\":\"m1@example.com\",\"displayName\":\"M\"}]}");
        fake.stub("/wiki/rest/api/user?accountId=abc&expand=operations", "{\"accountId\":\"abc\","
                + "\"accountType\":\"atlassian\",\"email\":\"abc@example.com\",\"displayName\":\"A\"}");
        fake.stub("/wiki/rest/api/user?accountId=m1&expand=operations", "{\"accountId\":\"m1\","
                + "\"accountType\":\"atlassian\",\"email\":\"m1@example.com\",\"displayName\":\"M\"}");
    }

    /**
     * Answers one page of the page or blog post list of the space, whether a pass follows the page
     * before it or begins with its cursor.
     *
     * @param list {@link #PAGES} or {@link #BLOG_POSTS}
     * @param cursor the {@code cursor} parameter of the page
     * @param answer the page
     */
    static void stubListed(FakeConfluenceServer fake, String list, String cursor, FakeConfluenceServer.Stub answer) {
        fake.stub(list + "?cursor=" + cursor, answer);
        fake.stub(list + "?body-format=storage&cursor=" + cursor + "&limit=100&space-id=100", answer);
    }

    /** The second page of the space: a child of the first. */
    static String childPage() {
        return ConfluenceFixtures.pageJson("201", "100", "Child", T1.toString())
                .replace("\"parentId\": null", "\"parentId\": \"200\"");
    }

    /** Answers empty lists for everything under a content item ({@code pages/<id>}). */
    static void stubEmptyChildren(FakeConfluenceServer fake, String owner) {
        for (String sub : List.of("footer-comments", "inline-comments", "attachments", "labels", "properties",
                "direct-children")) {
            fake.stub("/wiki/api/v2/" + owner + "/" + sub, ConfluenceFixtures.emptyListJson());
        }
    }

    private static List<String> named(String commaSeparated) {
        return commaSeparated == null || commaSeparated.isEmpty() ? List.of()
                : Arrays.asList(StringUtil.split(commaSeparated, ','));
    }
}
