package ai.pipestream.confluence;

/** The Confluence credentials of a live test, read from the environment. */
final class LiveCredentials {

    private LiveCredentials() {
    }

    /**
     * The account email.
     *
     * @return {@code CONFLUENCE_EMAIL}, or null when unset or blank
     */
    static String email() {
        return value(ConfluenceConnectorConfig.ENV_EMAIL);
    }

    /**
     * The API token.
     *
     * @return {@code CONFLUENCE_API_TOKEN}, or null when unset or blank
     */
    static String token() {
        return value(ConfluenceConnectorConfig.ENV_API_TOKEN);
    }

    private static String value(String name) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? null : value.strip();
    }
}
