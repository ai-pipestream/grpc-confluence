package ai.pipestream.confluence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.confluence.v1.Space;
import com.google.protobuf.ByteString;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The comparison of the access of a space's items with what the pass before saw, over a fake site. */
class AccessListingTest {

    private static final Space SPACE = Space.newBuilder().setId("100").setKey("ENG").build();
    private static final ByteString SALT = ByteString.copyFromUtf8("page,blog_post");
    /** Pages 1 to 200: 1 is the home page, 2 to 9 are below it, and page n above 9 is below page n % 8 + 2. */
    private static final int PAGES = 200;

    private final AccessSearch search = new AccessSearch();
    private final Map<String, String> owners = new LinkedHashMap<>();
    private FakeConfluenceServer fake;
    private ConfluenceClient client;

    @BeforeEach
    void start() throws Exception {
        fake = FakeConfluenceServer.start();
        client = new ConfluenceClient(fake.baseUrl(), "bot@pipestream.ai", "token-123", Duration.ZERO);
        for (int page = 1; page <= PAGES; page++) {
            search.item(String.valueOf(page), "page", parent(page), 1);
            owners.put(String.valueOf(page), "acc-1");
        }
        search.item("b1", "blogpost", "", 1);
        search.item("w1", "whiteboard", "3", 1);
        search.item("f1", "folder", "2", 1);
        fake.stub(EngSite.BLOG_POSTS, ConfluenceFixtures.blogPostListJson(null,
                ConfluenceFixtures.blogPostJson("b1", "100", "Notes", EngSite.T1.toString())));
    }

    @AfterEach
    void stop() {
        fake.close();
    }

    private static String parent(int page) {
        return page == 1 ? "" : page <= 9 ? "1" : String.valueOf(page % 8 + 2);
    }

    /** Lists the access of the site as it is now. */
    private AccessListing read(ByteString known) throws Exception {
        List<String> pages = new ArrayList<>();
        owners.forEach((id, owner) -> {
            AccessSearch.Item item = search.get(id);
            String parent = item == null ? parent(Integer.parseInt(id)) : item.parent();
            pages.add(ConfluenceFixtures.pageJson(id, "100", "Page " + id, EngSite.T1.toString())
                    .replace("\"parentId\": null", "\"parentId\": \"" + parent + "\"")
                    .replace("\"ownerId\": \"acc-1\"", "\"ownerId\": \"" + owner + "\""));
        });
        fake.stub(EngSite.PAGES, ConfluenceFixtures.pageListJson(null, pages.toArray(String[]::new)));
        search.stub(fake);
        return AccessListing.read(client, SPACE, 250, SALT, known).orElseThrow();
    }

    private ByteString first() throws Exception {
        return read(ByteString.EMPTY).digests();
    }

    private static List<String> below(int page) {
        return IntStream.rangeClosed(10, PAGES).filter(other -> parent(other).equals(String.valueOf(page)))
                .mapToObj(String::valueOf).toList();
    }

    @Test
    void withNothingKnownEveryItemMayHaveChanged() throws Exception {
        AccessListing listing = read(ByteString.EMPTY);

        assertThat(listing.changed(ContentKind.PAGE)).hasSize(PAGES);
        assertThat(listing.changed(ContentKind.BLOG_POST)).containsExactly("b1");
        assertThat(listing.changed(ContentKind.WHITEBOARD)).containsExactly("w1");
        assertThat(listing.changed(ContentKind.FOLDER)).containsExactly("f1");
        assertThat(listing.digests().size()).as("16 buckets for 203 items").isEqualTo(16 * AccessListing.DIGEST_BYTES);
    }

    @Test
    void aSiteWhoseAccessIsTheSameHasNoChangedItemWhateverTheOrderOfTheAnswers() throws Exception {
        search.item("7", "page", "1", 1, "read/group/g1", "read/user/a1", "update/user/a1");
        ByteString known = first();
        search.remove("7");
        search.item("7", "page", "1", 9, "update/user/a1", "read/user/a1", "read/group/g1");

        AccessListing listing = read(known);

        for (ContentKind kind : ContentKind.values()) {
            assertThat(listing.changed(kind)).as(kind.name()).isEmpty();
        }
        assertThat(listing.digests()).isEqualTo(known);
        assertThat(listing.groupIds()).containsExactly("g1");
        assertThat(listing.accountIds()).containsExactlyInAnyOrder("a1", "acc-1");
    }

    @Test
    void aRestrictionOfOnePageChangesItAndTheFewItemsOfItsBucket() throws Exception {
        ByteString known = first();
        search.item("150", "page", parent(150), 1, "read/user/a1");

        List<String> changed = read(known).changed(ContentKind.PAGE);

        assertThat(changed).contains("150").hasSizeLessThan(40);
        assertThat(read(read(known).digests()).changed(ContentKind.PAGE)).isEmpty();
    }

    @Test
    void aChangeOfWhatIsAboveAnItemChangesTheItem() throws Exception {
        search.item("w2", "whiteboard", "3", 1);
        ByteString known = first();
        search.item("3", "page", "1", 1, "read/group/g1");

        AccessListing listing = read(known);

        assertThat(listing.changed(ContentKind.PAGE)).contains("3").containsAll(below(3));
        assertThat(listing.changed(ContentKind.WHITEBOARD)).containsExactlyInAnyOrder("w1", "w2");
    }

    @Test
    void eachKindOfChangeIsSeen() throws Exception {
        search.item("20", "page", parent(20), 1, "read/group/g1");
        ByteString known = first();

        search.item("20", "page", parent(20), 1);
        assertThat(read(known).changed(ContentKind.PAGE)).as("a restriction taken away").contains("20");
        search.item("20", "page", parent(20), 1, "update/group/g1");
        assertThat(read(known).changed(ContentKind.PAGE)).as("another operation").contains("20");
        search.item("20", "page", parent(20), 1, "read/user/g1");
        assertThat(read(known).changed(ContentKind.PAGE)).as("another kind of principal").contains("20");
        search.item("20", "page", "9", 1, "read/group/g1");
        assertThat(read(known).changed(ContentKind.PAGE)).as("another parent").contains("20");
        search.item("20", "page", parent(20), 1, "read/group/g1");
        owners.put("20", "acc-2");
        assertThat(read(known).changed(ContentKind.PAGE)).as("another owner").contains("20");
        owners.put("20", "acc-1");
        search.item("w1", "whiteboard", "3", 2);
        assertThat(read(known).changed(ContentKind.WHITEBOARD)).as("a new version").containsExactly("w1");
        search.item("w1", "whiteboard", "3", 1);
        assertThat(read(known).changed(ContentKind.PAGE)).as("the site as it was").isEmpty();
        search.item("f2", "folder", "1", 1);
        assertThat(read(known).changed(ContentKind.FOLDER)).as("a new folder").contains("f2");
    }

    @Test
    void aPassThatReadsSomethingElseReadsEveryItem() throws Exception {
        ByteString known = first();

        AccessListing listing = AccessListing.read(client, SPACE, 250, ByteString.copyFromUtf8("page"), known)
                .orElseThrow();

        assertThat(listing.changed(ContentKind.PAGE)).hasSize(PAGES);
    }

    @Test
    void anItemTheSearchLeavesOutIsReadUntilTheSearchHoldsIt() throws Exception {
        ByteString known = first();
        search.remove("150");

        AccessListing without = read(known);
        ByteString after = without.digests();

        assertThat(without.changed(ContentKind.PAGE)).contains("150");
        assertThat(read(after).changed(ContentKind.PAGE)).contains("150");
        search.item("150", "page", parent(150), 1);
        assertThat(read(after).changed(ContentKind.PAGE)).contains("150");
        assertThat(read(read(after).digests()).changed(ContentKind.PAGE)).isEmpty();
    }

    @Test
    void aParentTheSearchLeavesOutIsAskedForById() throws Exception {
        ByteString known = first();
        String home = search.answer(List.of("1"), "");
        AccessSearch.Item item = search.get("1");
        search.remove("1");
        fake.intercept(request -> request.path().equals(AccessSearch.ROUTE)
                && request.params().getOrDefault("cql", "").startsWith("id in (")
                ? FakeConfluenceServer.Stub.json(home) : null);

        AccessListing listing = read(known);

        assertThat(item).isNotNull();
        assertThat(listing.changed(ContentKind.PAGE)).isEmpty();
        assertThat(fake.lastTo(AccessSearch.ROUTE).params()).containsEntry("cql", "id in (1)");
    }

    @Test
    void everythingBelowAParentTheSearchDoesNotHoldIsRead() throws Exception {
        ByteString known = first();
        search.remove("3");

        assertThat(read(known).changed(ContentKind.PAGE)).contains("3").containsAll(below(3));
        assertThat(read(read(known).digests()).changed(ContentKind.PAGE)).containsAll(below(3));
    }

    @Test
    void anItemWhoseListOfPrincipalsIsCutShortIsAlwaysRead() throws Exception {
        String[] many = IntStream.range(0, 200).mapToObj(i -> "read/user/a" + i).toArray(String[]::new);
        search.item("150", "page", parent(150), 1, many);
        ByteString known = first();

        assertThat(read(known).changed(ContentKind.PAGE)).contains("150");
    }

    @Test
    void anItemWhoseAccessWasNotReadInFullIsReadAgain() throws Exception {
        AccessListing listing = read(ByteString.EMPTY);
        listing.incomplete("150");
        ByteString known = listing.digests();

        assertThat(read(known).changed(ContentKind.PAGE)).contains("150");
        assertThat(read(read(known).digests()).changed(ContentKind.PAGE)).isEmpty();
    }

    @Test
    void theNumberOfBucketsFollowsTheItemsWithoutReadingThemAgain() throws Exception {
        ByteString known = first();
        for (int page = PAGES + 1; page <= 3 * PAGES; page++) {
            search.item(String.valueOf(page), "page", "1", 1);
            owners.put(String.valueOf(page), "acc-1");
        }
        ByteString grown = read(known).digests();

        assertThat(grown.size()).isEqualTo(64 * AccessListing.DIGEST_BYTES);
        assertThat(read(grown).changed(ContentKind.PAGE)).isEmpty();
    }

    @Test
    void theSearchIsReadToItsLastPage() throws Exception {
        ByteString known = first();
        List<String> ids = IntStream.rangeClosed(1, PAGES).mapToObj(String::valueOf).toList();
        AccessListing before = read(known);
        fake.intercept(request -> {
            if (!request.path().equals(AccessSearch.ROUTE)) {
                return null;
            }
            return FakeConfluenceServer.Stub.json(request.params().containsKey("cursor")
                    ? search.answer(List.of("b1", "w1", "f1"), "")
                    : search.answer(ids, "/rest/api/content/search?cursor=second"));
        });

        AccessListing listing = AccessListing.read(client, SPACE, 250, SALT, known).orElseThrow();

        assertThat(listing.digests()).isEqualTo(before.digests());
        assertThat(fake.requestsTo(AccessSearch.ROUTE)).last().satisfies(request ->
                assertThat(request.params()).containsEntry("cursor", "second"));
    }

    @Test
    void aSearchConfluenceRefusesGivesNoListingAndAFailedOneFailsThePass() throws Exception {
        first();
        fake.stub(AccessSearch.ROUTE, new FakeConfluenceServer.Stub(403, "{}", Map.of()));
        assertThat(AccessListing.read(client, SPACE, 250, SALT, ByteString.EMPTY)).isEqualTo(Optional.empty());

        fake.stub(AccessSearch.ROUTE, new FakeConfluenceServer.Stub(500, "{}", Map.of()));
        assertThatThrownBy(() -> AccessListing.read(client, SPACE, 250, SALT, ByteString.EMPTY))
                .isInstanceOf(ConfluenceApiException.class);
    }
}
