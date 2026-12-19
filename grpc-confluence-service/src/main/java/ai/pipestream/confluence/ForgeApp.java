package ai.pipestream.confluence;

import java.util.Map;

/**
 * A Forge app's web trigger that makes Confluence calls as the app.
 * Confluence serves app properties to a Forge app only.
 *
 * @param triggerUrl the web trigger's URL
 * @param secret value of the {@link #SECRET_HEADER} header the trigger expects
 */
public record ForgeApp(String triggerUrl, String secret) {

    /** Environment variable holding the web trigger's URL. */
    public static final String ENV_URL = "CONFLUENCE_FORGE_APP_URL";
    /** Environment variable holding the trigger's secret. */
    public static final String ENV_SECRET = "CONFLUENCE_FORGE_APP_SECRET";
    /** Header the secret is sent in. */
    public static final String SECRET_HEADER = "x-pipestream-queue-secret";

    /** Requires both values. */
    public ForgeApp {
        if (triggerUrl == null || triggerUrl.isBlank() || secret == null || secret.isBlank()) {
            throw new IllegalArgumentException(ENV_URL + " and " + ENV_SECRET
                    + " must both be set");
        }
    }

    /**
     * Reads the trigger from the environment.
     *
     * @param env the environment
     * @return the trigger, or {@code null} when neither variable is set
     */
    static ForgeApp fromEnvironment(Map<String, String> env) {
        String url = env.get(ENV_URL);
        String secret = env.get(ENV_SECRET);
        boolean noUrl = url == null || url.isBlank();
        boolean noSecret = secret == null || secret.isBlank();
        return noUrl && noSecret ? null : new ForgeApp(url, secret);
    }
}
