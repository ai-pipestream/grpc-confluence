package ai.pipestream.confluence;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * How {@link CqlSearch} reads the query of a next link: pairs split on
 * {@code '&'}, decoded, first value wins, empty pairs between separators kept
 * and trailing ones dropped.
 */
class CqlSearchQueryTest {

    private static final String SEARCH = "/wiki/rest/api/search";

    @Test
    void readsOneDecodedParameter() {
        assertThat(CqlSearch.queryParam(SEARCH + "?cql=type%3Dpage&cursor=a%2Bb", "cursor")).isEqualTo("a+b");
        assertThat(CqlSearch.queryParam(SEARCH + "?cql=type%3Dpage&cursor=a%2Bb", "cql")).isEqualTo("type=page");
        assertThat(CqlSearch.queryParam(SEARCH + "?cursor=first&cursor=second", "cursor")).isEqualTo("first");
        assertThat(CqlSearch.queryParam(SEARCH + "?cursor", "cursor")).isEmpty();
        assertThat(CqlSearch.queryParam(SEARCH + "?cursor=", "cursor")).isEmpty();
        assertThat(CqlSearch.queryParam(SEARCH, "cursor")).isEmpty();
        assertThat(CqlSearch.queryParam(SEARCH + "?", "cursor")).isEmpty();
    }

    @Test
    void emptyAndTrailingPairs() {
        assertThat(CqlSearch.queryParam(SEARCH + "?cursor=c&", "cursor")).isEqualTo("c");
        assertThat(CqlSearch.queryParam(SEARCH + "?cursor=c&&", "cursor")).isEqualTo("c");
        assertThat(CqlSearch.queryParam(SEARCH + "?&cursor=c", "cursor")).isEqualTo("c");
        assertThat(CqlSearch.queryParam(SEARCH + "?a=1&&cursor=c", "cursor")).isEqualTo("c");
        assertThat(CqlSearch.queryParam(SEARCH + "?&&", "cursor")).isEmpty();
    }

    @Test
    void anEmptyPairBetweenSeparatorsNamesTheEmptyParameter() {
        // A pair kept by the split is a parameter with an empty name, so a
        // query parameter with that name is not added again.
        Map<String, String> query = Map.of("", "x");
        assertThat(CqlSearch.completed(SEARCH + "?&cursor=c", query)).isEqualTo(SEARCH + "?&cursor=c");
        assertThat(CqlSearch.completed(SEARCH + "?a=1&&cursor=c", query)).isEqualTo(SEARCH + "?a=1&&cursor=c");
        // Trailing separators, and a query of separators alone, hold no pair.
        assertThat(CqlSearch.completed(SEARCH + "?cursor=c&", query)).isEqualTo(SEARCH + "?cursor=c&&=x");
        assertThat(CqlSearch.completed(SEARCH + "?&&", query)).isEqualTo(SEARCH + "?&&&=x");
    }

    @Test
    void addsTheParametersTheLinkDoesNotCarry() {
        assertThat(CqlSearch.completed(SEARCH + "?cursor=c&limit=25",
                Map.of("limit", "50", "cql", "type=page")))
                .startsWith(SEARCH + "?cursor=c&limit=25&")
                .contains("&cql=type%3Dpage")
                .doesNotContain("limit=50");
    }
}
