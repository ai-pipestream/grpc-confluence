package ai.pipestream.confluence;

import io.grpc.Status;
import java.util.Set;

/**
 * The calls of the live suites whose scope the non-admin test account's scoped API token was not
 * granted (database, Smart Link, watcher, relation, user property, space property, space and custom
 * content state scopes). Such a call is refused with PERMISSION_DENIED and "scope does not match";
 * the step's outcome is {@value #OUTCOME}. The same refusal of any other call fails its step.
 */
final class ScopeLeftOut {

    /** The outcome of a step refused for a scope the token was not granted. */
    static final String OUTCOME = "SCOPE_REFUSED";

    /** What Confluence answers for a scope the token was not granted. */
    private static final String ANSWER = "scope does not match";

    /** The rpcs of {@code ConfluenceService} whose scope the token lacks. */
    private static final Set<String> RPCS = Set.of("AddWatcher", "RemoveWatcher", "CreateDatabase",
            "CreateSmartLink", "CreateRelation", "CreateSpaceProperty", "CreateUserProperty",
            "ListCustomContentStates", "CreateSpace", "DeleteSpace");

    /** The platform kinds whose create through {@code Write} needs a scope the token lacks. */
    private static final Set<String> KINDS = Set.of("database", "smart_link", "space_property");

    /** The steps of {@link LiveWriteProof} that create an entity of those kinds. */
    private static final Set<String> WRITE_STEPS = Set.of("create a database under the page",
            "create a Smart Link under the page", "create a property of the space");

    private ScopeLeftOut() {
    }

    /**
     * Whether a failure is Confluence refusing a scope the token was not granted.
     *
     * @param code the code the call ended with
     * @param message its description; may be null
     * @return whether it is that refusal
     */
    static boolean refused(Status.Code code, String message) {
        return code == Status.Code.PERMISSION_DENIED && message != null && message.contains(ANSWER);
    }

    /**
     * Whether a failure is Confluence refusing a scope the token was not granted.
     *
     * @param status what the call ended with
     * @return whether it is that refusal
     */
    static boolean refused(Status status) {
        return refused(status.getCode(), status.getDescription());
    }

    /**
     * Whether an rpc of {@code ConfluenceService} needs a scope the token lacks.
     *
     * @param rpc the rpc's name
     * @return whether it is listed
     */
    static boolean rpc(String rpc) {
        return RPCS.contains(rpc);
    }

    /**
     * Whether the step of an action proof is named for an action that runs an rpc the token lacks
     * a scope for: its label starts with the action's id.
     *
     * @param label the step's label
     * @return whether it is listed
     */
    static boolean actionStep(String label) {
        int end = label.indexOf(' ');
        String id = end < 0 ? label : label.substring(0, end);
        return RPCS.stream().map(ConfluenceActions::id).anyMatch(id::equals);
    }

    /**
     * Whether a platform kind's create through {@code Write} needs a scope the token lacks.
     *
     * @param kind the platform kind
     * @return whether it is listed
     */
    static boolean kind(String kind) {
        return KINDS.contains(kind);
    }

    /**
     * Whether a step of {@link LiveWriteProof} creates an entity of a kind the token lacks a scope for.
     *
     * @param label the step's label
     * @return whether it is listed
     */
    static boolean writeStep(String label) {
        return WRITE_STEPS.contains(label);
    }
}
