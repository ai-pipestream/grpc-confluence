package ai.pipestream.confluence;

/** An app property call of a client that sends them through a Forge app only and has none. */
public final class ForgeAppRequiredException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    ForgeAppRequiredException() {
        super("Confluence serves app properties to an app only, and no Forge app is set");
    }
}
