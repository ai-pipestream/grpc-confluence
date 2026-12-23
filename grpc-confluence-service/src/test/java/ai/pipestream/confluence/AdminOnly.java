package ai.pipestream.confluence;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.function.UnaryOperator;

/**
 * What the live suites do that Confluence serves to an admin only, with the refusal it gives the
 * non-admin test account. A run signed in as that account must get exactly this refusal: a call
 * that succeeds, another code and a scope the API token was not granted all fail the step.
 */
enum AdminOnly {

    /** Deleting a trashed page, blog post, attachment or custom content for good. */
    PURGE(Status.Code.NOT_FOUND, "Confluence 404"),
    /** Reading a page that is in the trash. */
    READ_TRASHED(Status.Code.NOT_FOUND, "Confluence 404"),
    /** Deleting an old version of the account's own page. */
    DELETE_CONTENT_VERSION(Status.Code.INVALID_ARGUMENT, "manage all content in space"),
    /** Putting a label on the space that is not a personal one. */
    ADD_SPACE_LABELS(Status.Code.INVALID_ARGUMENT, "only.personal.labels.permitted"),
    /** Reading the content state settings of the space. */
    CONTENT_STATE_SETTINGS(Status.Code.PERMISSION_DENIED, "Confluence 403"),
    /** Making a property of the space. */
    CREATE_SPACE_PROPERTY(Status.Code.NOT_FOUND, "Confluence 404"),
    /** Asking for the access of another user. */
    CHECK_ANOTHER_USER(Status.Code.PERMISSION_DENIED, "Confluence 403"),
    /** Making a space. */
    CREATE_SPACE(Status.Code.PERMISSION_DENIED, "Confluence 403"),
    /** Deleting a space; asked for a key that names none, as the account can make none. */
    DELETE_SPACE(Status.Code.NOT_FOUND, "Confluence 404");

    /** {@code 1} when the live run signs in as an account that is no admin. */
    static final String ENV_NON_ADMIN = "CONFLUENCE_LIVE_NON_ADMIN";
    /** {@code 1} when the live write run also runs its tenant-level steps. */
    static final String ENV_ADMIN_STEPS = "CONFLUENCE_LIVE_WRITE_ADMIN";
    /** The outcome of an admin-only step that was not refused. */
    static final String NOT_REFUSED = "NOT_REFUSED";

    private final Status.Code code;
    private final String answer;

    AdminOnly(Status.Code code, String answer) {
        this.code = code;
        this.answer = answer;
    }

    /**
     * Whether the live run signs in as the non-admin account.
     *
     * @param env reads an environment variable
     * @return whether {@value #ENV_NON_ADMIN} is {@code 1}
     * @throws IllegalStateException for another value, and for a non-admin run of the tenant-level steps
     */
    static boolean nonAdmin(UnaryOperator<String> env) {
        String value = env.apply(ENV_NON_ADMIN);
        if (value == null || value.isBlank()) {
            return false;
        }
        if (!value.equals("1")) {
            throw new IllegalStateException(ENV_NON_ADMIN + " must be 1 or unset");
        }
        if ("1".equals(env.apply(ENV_ADMIN_STEPS))) {
            throw new IllegalStateException(ENV_NON_ADMIN + " and " + ENV_ADMIN_STEPS
                    + " are both 1: the tenant-level steps need an admin");
        }
        return true;
    }

    /**
     * Whether a failure is the refusal the non-admin account gets.
     *
     * @param failed the code the call ended with
     * @param message its description; may be null
     * @return whether both are those of the refusal
     */
    boolean isRefusal(Status.Code failed, String message) {
        return failed == code && message != null && message.contains(answer);
    }

    /**
     * Makes a call the account must be refused.
     *
     * @param call the call
     * @return the refusal
     * @throws StatusRuntimeException what the call ended with, when it is another failure
     * @throws AssertionError when the call succeeded
     */
    StatusRuntimeException refusal(Runnable call) {
        try {
            call.run();
        } catch (StatusRuntimeException e) {
            if (isRefusal(e.getStatus().getCode(), e.getStatus().getDescription())) {
                return e;
            }
            throw e;
        }
        throw new AssertionError(this + " " + NOT_REFUSED + ": the non-admin account must get " + code);
    }

    /**
     * Makes a call the account must be refused, for the row of a step.
     *
     * @param call the call
     * @return the detail of the step
     */
    String refused(Runnable call) {
        return "refused to the non-admin account with " + refusal(call).getStatus().getCode();
    }

    /**
     * Makes a call: an admin's must succeed, the non-admin account's must be refused.
     *
     * @param nonAdmin whether the run signs in as the non-admin account
     * @param call the call
     * @return whether it was refused, so that a purge has left its item in the trash
     */
    boolean call(boolean nonAdmin, Runnable call) {
        if (nonAdmin) {
            refusal(call);
        } else {
            call.run();
        }
        return nonAdmin;
    }
}
