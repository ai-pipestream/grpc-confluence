package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.integration.v1.AclCompleteness;
import com.google.protobuf.Timestamp;
import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

/**
 * The access-control read steps: a parent page restricted to the caller with
 * an open child page under it, read back through GetContentAccess, and the
 * group rpcs on a group of the caller. The same steps run against the real
 * workspace and against a recording of it.
 */
final class AclScenarios {

    /** The scenario that deletes what the run created. */
    static final String CLEANUP = "cleanup";
    /** The rpcs these scenarios prove. */
    static final List<String> RPCS = List.of("GetContentAccess", "GetGroup", "ListGroupMembers",
            "ListUserGroups", "Extract", "CheckContentPermission", "CreateSpace", "DeleteSpace");
    /** How many other users the permission steps grant and check at most. */
    private static final int MAX_CHECKED_USERS = 8;
    private static final long CALL_DEADLINE_SECONDS = 120;

    /**
     * What the steps run against.
     *
     * @param spaceKey the space everything is created in
     * @param run the title of the parent page, and the prefix of every name the run creates
     * @param secrets values that must never reach a row
     * @param tape the recording or replay the calls go through
     * @param loginEmail the email the run signs in with, or empty when replaying
     * @param config the connection's config, for the crawl passes
     * @param client the connection's client over {@code tape}, for the crawl passes
     * @param nonAdmin whether the account is no admin, so that each {@link AdminOnly} step must be refused
     */
    record Backend(String spaceKey, String run, List<String> secrets, ExchangeTape tape, String loginEmail,
            ConfluenceConnectorConfig config, ConfluenceClient client, boolean nonAdmin) {

        /** A run whose account may do every step. */
        Backend(String spaceKey, String run, List<String> secrets, ExchangeTape tape, String loginEmail,
                ConfluenceConnectorConfig config, ConfluenceClient client) {
            this(spaceKey, run, secrets, tape, loginEmail, config, client, false);
        }
    }

    /** One report row. */
    record Row(String rpc, String label, String outcome, String detail) {
    }

    /** One named group of steps. */
    record Scenario(String name, Runnable body) {
    }

    @FunctionalInterface
    private interface Step {
        String run() throws Exception;
    }

    private final List<Row> rows = new ArrayList<>();
    private final List<String> leftBehind = new ArrayList<>();
    /** What a non-admin run leaves in the trash, as its purge is refused. */
    private final List<String> inTrash = new ArrayList<>();
    private final List<String> created = new ArrayList<>();
    private final Channel channel;
    private final Backend backend;
    private Space space;
    private Page parent;
    private Page child;
    private String callerGroup;
    private final List<ConfluenceEntity> extractRecords = new ArrayList<>();
    private final Set<String> otherUsers = new LinkedHashSet<>();
    private final List<String> granted = new ArrayList<>();
    private final List<Check> checks = new ArrayList<>();
    private final List<ConfluenceEntity> privateRecords = new ArrayList<>();
    private Space privateSpace;

    /** One permission check Confluence answered. */
    record Check(CheckContentPermissionRequest request, CheckContentPermissionResponse response) {
    }

    AclScenarios(Channel channel, Backend backend) {
        this.channel = channel;
        this.backend = backend;
    }

    /** The scenario names, in the order they run; {@link #CLEANUP} is last. */
    static List<String> names() {
        return List.of("setup", "content-access", "groups", "permission-grants", "extract", "permission-checks",
                "private-space", CLEANUP);
    }

    /** The scenarios in the order of {@link #names()}. */
    List<Scenario> scenarios() {
        return List.of(new Scenario("setup", this::setup),
                new Scenario("content-access", () -> {
                    if (child != null) {
                        contentAccess();
                    }
                }),
                new Scenario("groups", () -> {
                    if (parent != null) {
                        groups();
                    }
                }),
                new Scenario("permission-grants", () -> {
                    if (parent != null) {
                        permissionGrants();
                    }
                }),
                new Scenario("extract", () -> {
                    if (child != null) {
                        extract();
                    }
                }),
                new Scenario("permission-checks", () -> {
                    if (child != null) {
                        permissionChecks();
                    }
                }),
                new Scenario("private-space", () -> {
                    if (!granted.isEmpty()) {
                        privateSpace();
                    }
                }),
                new Scenario(CLEANUP, this::cleanUp));
    }

    List<Row> rows() {
        return List.copyOf(rows);
    }

    /** The ACL and directory records the Extract pass received, by entity id. */
    List<ConfluenceEntity> extractRecords() {
        return List.copyOf(extractRecords);
    }

    /** The ACL and directory records the full pass of the private space received. */
    List<ConfluenceEntity> privateExtractRecords() {
        return List.copyOf(privateRecords);
    }

    /** The permission checks Confluence answered, in order. */
    List<Check> checks() {
        return List.copyOf(checks);
    }

    List<String> leftBehind() {
        return List.copyOf(leftBehind);
    }

    // ======================================================================
    // THE STEPS
    // ======================================================================

    private void setup() {
        step("CreatePage", "parent page restricted to the caller, open child page", () -> {
            space = stub().getSpace(GetSpaceRequest.newBuilder().setKey(backend.spaceKey()).build()).getSpace();
            parent = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setTitle(backend.run()).setBody(storage("<p>Parent of the ACL run.</p>")).build()).getPage();
            created.add(parent.getId());
            child = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(backend.run() + " child")
                    .setBody(storage("<p>Child of the ACL run.</p>")).build()).getPage();
            created.add(child.getId());
            ContentRef ref = page(parent.getId());
            stub().addContentPermissions(AddContentPermissionsRequest.newBuilder().setContent(ref)
                    .addPermissions(ContentPermissionGrant.newBuilder()
                            .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_READ)
                            .addPrincipals(self()))
                    .addPermissions(ContentPermissionGrant.newBuilder()
                            .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UPDATE)
                            .addPrincipals(self())).build());
            stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(ref)
                    .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_VIEW_RESTRICTED).build());
            return "parent " + parent.getId() + " view-restricted, child " + child.getId();
        });
    }

    private void contentAccess() {
        step("GetContentAccess", "GetContentAccess (child under a view-restricted parent)", () -> {
            GetContentAccessResponse access = stub().getContentAccess(GetContentAccessRequest.newBuilder()
                    .setContent(page(child.getId())).build());
            check(access.getSpaceId().equals(space.getId()), "space " + access.getSpaceId());
            check(access.getSpacePermissionsCount() > 0, "no space permissions");
            check(access.getCompleteness() == AclCompleteness.ACL_COMPLETENESS_COMPLETE,
                    "completeness " + access.getCompleteness());
            access.getSpacePermissionsList().stream().map(SpacePermissionAssignment::getPrincipal)
                    .filter(p -> p.getType() == SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_USER)
                    .map(SpacePermissionPrincipal::getId).forEach(otherUsers::add);
            List<String> owners = access.getOwnersList().stream().map(o -> o.getContent().getId()).toList();
            check(owners.size() >= 2 && owners.get(0).equals(child.getId()) && owners.get(1).equals(parent.getId()),
                    "owners " + owners);
            ContentAccessOwner own = access.getOwners(0);
            check(own.getRestrictionState().getState() == ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN,
                    "child state " + own.getRestrictionState().getState());
            check(own.getPermissionsCount() == 0, "child has direct permissions");
            ContentAccessOwner restricted = access.getOwners(1);
            check(restricted.getRestrictionState().getState()
                    == ContentRestrictionState.CONTENT_RESTRICTION_STATE_VIEW_RESTRICTED,
                    "parent state " + restricted.getRestrictionState().getState());
            check(restricted.getPermissionsList().stream().anyMatch(p ->
                    p.getPrincipal().getPrincipalId().equals(parent.getAuthorId())),
                    "the parent's permissions do not list the caller");
            return owners.size() + " owners, parent VIEW_RESTRICTED to the caller, "
                    + access.getSpacePermissionsCount() + " space permissions";
        });
    }

    private void groups() {
        String caller = parent.getAuthorId();
        Set<String> callerGroups = new LinkedHashSet<>();
        step("ListUserGroups", "ListUserGroups (the caller)", () -> {
            stub().listUserGroups(ListUserGroupsRequest.newBuilder().setAccountId(caller).build())
                    .forEachRemaining(r -> callerGroups.add(r.getGroup().getId()));
            check(!callerGroups.isEmpty(), "the caller is in no group");
            return callerGroups.size() + " groups";
        });
        String groupId = callerGroups.stream().sorted().findFirst().orElse(null);
        callerGroup = groupId;
        if (groupId == null) {
            for (String rpc : List.of("GetGroup", "ListGroupMembers")) {
                rows.add(new Row(rpc, rpc, "SKIPPED", "the caller's groups could not be read"));
            }
            return;
        }
        step("GetGroup", "GetGroup (a group of the caller)", () -> {
            Group group = stub().getGroup(GetGroupRequest.newBuilder().setGroupId(groupId).build()).getGroup();
            check(group.getId().equals(groupId), "id " + group.getId());
            check(!group.getName().isEmpty(), "no name");
            return "group has a name";
        });
        step("ListGroupMembers", "ListGroupMembers (same group)", () -> {
            List<User> members = new ArrayList<>();
            stub().listGroupMembers(ListGroupMembersRequest.newBuilder().setGroupId(groupId).build())
                    .forEachRemaining(r -> members.add(r.getUser()));
            check(members.stream().allMatch(u -> !u.getAccountId().isEmpty()), "a member without account id");
            members.forEach(u -> otherUsers.add(u.getAccountId()));
            check(members.stream().anyMatch(u -> u.getAccountId().equals(caller)),
                    "the members do not include the caller");
            return members.size() + " members, including the caller";
        });
    }

    private void extract() {
        step("Extract", "Extract pass (incremental, after granting one of the caller's groups READ on the parent)",
                () -> {
            String caller = parent.getAuthorId();
            ContentRef ref = page(parent.getId());
            if (callerGroup != null) {
                stub().addContentPermissions(AddContentPermissionsRequest.newBuilder().setContent(ref)
                        .addPermissions(ContentPermissionGrant.newBuilder()
                                .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_READ)
                                .addPrincipals(ContentPermissionPrincipal.newBuilder()
                                        .setPrincipalType(ContentPermissionPrincipalType
                                                .CONTENT_PERMISSION_PRINCIPAL_TYPE_GROUP)
                                        .setPrincipalId(callerGroup))).build());
            }
            Timestamp created = parent.getCreatedAt();
            String since = Instant.ofEpochSecond(created.getSeconds() - 120).toString();
            Map<String, ConfluenceEntity> byId = new HashMap<>();
            String cursor = null;
            List<CrawlPass.Unread> unread = List.of();
            backend.tape().unordered(true);
            try {
                CrawlPass.Result pass = CrawlPass.since(backend.config(), backend.client(),
                        List.of(backend.spaceKey()), since, false);
                pass.changes().forEach(change -> byId.put(change.getEntity().getEntityId(), change.getEntity()));
                cursor = pass.resumeCursor();
                unread = pass.unread();
            } finally {
                backend.tape().unordered(false);
            }
            check(unread.stream().allMatch(CrawlPass.Unread::scopeRefused), "items the pass could not read: "
                    + unread.stream().map(u -> u.kind() + " " + u.status().getCode()).toList());
            String skipped = unread.isEmpty() ? "" : ", " + unread.size() + " item(s) left out for a scope the "
                    + "token lacks (" + unread.stream().map(CrawlPass.Unread::kind).sorted().distinct().toList() + ")";
            extractRecords.clear();
            byId.values().stream().filter(e -> e.hasSpaceAccess() || e.hasAccessChain() || e.hasUser()
                    || e.hasGroup() || e.hasGroupMember())
                    .sorted(Comparator.comparing(ConfluenceEntity::getEntityId))
                    .forEach(extractRecords::add);
            check(cursor != null, "no resume cursor");
            ConfluenceEntity chain = byId.get("page:" + child.getId() + "/access");
            check(chain != null, "no access chain for the child");
            List<String> owners = chain.getAccessChain().getOwnersList().stream()
                    .map(o -> o.getContent().getId()).toList();
            check(chain.getAccessChain().getSpaceId().equals(space.getId()), "chain space "
                    + chain.getAccessChain().getSpaceId());
            check(owners.size() >= 2 && owners.get(0).equals(child.getId()) && owners.get(1).equals(parent.getId()),
                    "chain owners " + owners);
            check(chain.getSecurityCompleteness() == AclCompleteness.ACL_COMPLETENESS_COMPLETE,
                    "chain completeness " + chain.getSecurityCompleteness());
            ContentAccessOwner chainParent = chain.getAccessChain().getOwners(1);
            check(chainParent.getRestrictionState().getState()
                    == ContentRestrictionState.CONTENT_RESTRICTION_STATE_VIEW_RESTRICTED,
                    "the chain's parent state " + chainParent.getRestrictionState().getState());
            check(chainParent.getPermissionsList().stream().anyMatch(p ->
                    p.getPrincipal().getPrincipalId().equals(caller)), "the chain's parent does not list the caller");
            ConfluenceEntity spaceAccess = byId.get("space:" + space.getId() + "/access");
            check(spaceAccess != null && spaceAccess.getSpaceAccess().getPermissionsCount() > 0,
                    "no space grants record");
            check(spaceAccess.getSecurityCompleteness() == AclCompleteness.ACL_COMPLETENESS_COMPLETE,
                    "space grants completeness " + spaceAccess.getSecurityCompleteness());
            ConfluenceEntity state = byId.get("page:" + parent.getId() + "/restriction-state");
            check(state != null && state.getRestrictionState().getState()
                    == ContentRestrictionState.CONTENT_RESTRICTION_STATE_VIEW_RESTRICTED, "parent state " + state);
            List<String> parentPermissions = byId.entrySet().stream()
                    .filter(e -> e.getKey().startsWith("page:" + parent.getId() + "/permission/"))
                    .map(Map.Entry::getKey).sorted().toList();
            check(byId.entrySet().stream().anyMatch(e -> e.getValue().hasContentPermission()
                    && e.getKey().startsWith("page:" + parent.getId() + "/permission/")
                    && e.getValue().getContentPermission().getPrincipal().getPrincipalId().equals(caller)),
                    "no permission record for the caller on the parent; parent records " + parentPermissions);
            String groups = "no caller group";
            if (callerGroup != null) {
                check(byId.entrySet().stream().anyMatch(e -> e.getValue().hasContentPermission()
                        && e.getKey().startsWith("page:" + parent.getId() + "/permission/")
                        && e.getValue().getContentPermission().getPrincipal().getPrincipalId()
                                .equals(callerGroup)),
                        "no permission record for the group on the parent; parent records " + parentPermissions);
                ConfluenceEntity group = byId.get(callerGroup);
                check(group != null && group.hasGroup() && !group.getGroup().getName().isEmpty(),
                        "no group record");
                check(group.getSecurityCompleteness() == AclCompleteness.ACL_COMPLETENESS_COMPLETE,
                        "group completeness " + group.getSecurityCompleteness());
                check(byId.containsKey("group:" + callerGroup + "/member/" + caller),
                        "the group's members do not include the caller");
                groups = "the group with the caller as member";
            }
            List<User> users = byId.values().stream().filter(ConfluenceEntity::hasUser)
                    .map(ConfluenceEntity::getUser).toList();
            check(users.stream().anyMatch(u -> u.getAccountId().equals(caller)), "no user record for the caller");
            long withEmail = users.stream().filter(u -> !u.getEmail().isEmpty()).count();
            long licensed = users.stream().filter(u -> u.getOperationsList().stream().anyMatch(o ->
                    o.getOperation().equals("use") && o.getTargetType().equals("application"))).count();
            check(users.stream().allMatch(u -> u.getOperationsCount() > 0), "a user record without operations");
            String callerEmail = users.stream().filter(u -> u.getAccountId().equals(caller)).findFirst()
                    .map(User::getEmail).orElse("");
            check(!callerEmail.isEmpty(), "the caller's user record has no email");
            String login = "";
            if (!backend.loginEmail().isEmpty()) {
                check(callerEmail.equalsIgnoreCase(backend.loginEmail()),
                        "the caller's email is not the login email");
                login = ", the caller's email is the login email";
            }
            var domains = new TreeMap<String, Integer>();
            users.stream().map(User::getEmail).filter(e -> e.indexOf('@') > 0)
                    .forEach(e -> domains.merge(domainClass(e), 1, Integer::sum));
            return "chain of " + owners.size() + " owners, parent VIEW_RESTRICTED, " + groups + ", "
                    + users.size() + " users of which " + withEmail + " with an email (domains " + domains + ") and "
                    + licensed + " may use Confluence" + login + skipped;
        });
    }

    private void permissionGrants() {
        String caller = parent.getAuthorId();
        otherUsers.remove(caller);
        step("AddContentPermissions", "READ on the parent for up to " + MAX_CHECKED_USERS
                + " other users of the space and the caller's group", () -> {
            List<String> refused = new ArrayList<>();
            backend.tape().unordered(true);
            try {
            for (String user : otherUsers.stream().limit(MAX_CHECKED_USERS).toList()) {
                try {
                    stub().addContentPermissions(AddContentPermissionsRequest.newBuilder()
                            .setContent(page(parent.getId()))
                            .addPermissions(ContentPermissionGrant.newBuilder()
                                    .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_READ)
                                    .addPrincipals(user(user))).build());
                    granted.add(user);
                } catch (StatusRuntimeException e) {
                    refused.add(e.getStatus().getCode().name());
                }
            }
            } finally {
                backend.tape().unordered(false);
            }
            check(!granted.isEmpty(), "no other user could be granted; refused " + refused);
            return granted.size() + " users granted READ on the parent, " + refused.size() + " refused " + refused;
        });
    }

    private void permissionChecks() {
        String caller = parent.getAuthorId();
        step("CheckContentPermission", "Confluence's own READ answer for each user granted on the parent", () -> {
            check(read(caller, parent.getId()).getHasPermission(), "the caller cannot read its own parent page");
            if (backend.nonAdmin()) {
                for (String user : granted) {
                    for (String id : List.of(space.getHomepageId(), parent.getId(), child.getId())) {
                        AdminOnly.CHECK_ANOTHER_USER.refusal(() -> read(user, id));
                    }
                }
                return "the caller reads its parent page; the checks of " + granted.size()
                        + " other users are refused to the non-admin account";
            }
            int withSpace = 0;
            int withoutSpace = 0;
            backend.tape().unordered(true);
            try {
            for (String user : granted) {
                boolean inSpace = read(user, space.getHomepageId()).getHasPermission();
                boolean onParent = read(user, parent.getId()).getHasPermission();
                boolean onChild = read(user, child.getId()).getHasPermission();
                check(onParent == onChild, "the child answers differently from its parent");
                check(onParent == inSpace, inSpace
                        ? "a user with space access and a grant on the parent cannot read it"
                        : "a user without space access reads the parent through the page grant alone");
                if (inSpace) withSpace++; else withoutSpace++;
            }
            } finally {
                backend.tape().unordered(false);
            }
            return granted.size() + " users granted on the parent: " + withSpace + " with space access read it, "
                    + withoutSpace + " without space access are denied";
        });
    }

    private void privateSpace() {
        String caller = parent.getAuthorId();
        step("CreateSpace", "a private space with a page granted to users who cannot view the space", () -> {
            String key = privateSpaceKey();
            Runnable create = () -> privateSpace = stub().createSpace(CreateSpaceRequest.newBuilder()
                    .setName(backend.run() + " private").setKey(key).setCreatePrivateSpace(true)
                    .setDescription("Private space of the ACL run " + backend.run()).build()).getSpace();
            if (backend.nonAdmin()) {
                return AdminOnly.CREATE_SPACE.refused(create);
            }
            create.run();
            Space read = stub().getSpace(GetSpaceRequest.newBuilder().setId(privateSpace.getId()).build()).getSpace();
            Page page = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(privateSpace.getId())
                    .setTitle(backend.run() + " private page").setBody(storage("<p>Private page.</p>")).build())
                    .getPage();
            ContentRef ref = page(page.getId());
            List<String> refused = new ArrayList<>();
            List<String> onPage = new ArrayList<>();
            stub().addContentPermissions(AddContentPermissionsRequest.newBuilder().setContent(ref)
                    .addPermissions(ContentPermissionGrant.newBuilder()
                            .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_READ)
                            .addPrincipals(self()))
                    .addPermissions(ContentPermissionGrant.newBuilder()
                            .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UPDATE)
                            .addPrincipals(self())).build());
            for (String user : granted) {
                try {
                    stub().addContentPermissions(AddContentPermissionsRequest.newBuilder().setContent(ref)
                            .addPermissions(ContentPermissionGrant.newBuilder()
                                    .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_READ)
                                    .addPrincipals(user(user))).build());
                    onPage.add(user);
                } catch (StatusRuntimeException e) {
                    refused.add(e.getStatus().getCode().name());
                }
            }
            stub().setRestrictionState(SetRestrictionStateRequest.newBuilder().setContent(ref)
                    .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_VIEW_RESTRICTED).build());
            check(!onPage.isEmpty(), "no user could be granted on the private page; refused " + refused);

            check(read(caller, page.getId()).getHasPermission(), "the caller cannot read its own private page");
            int denied = 0;
            int viewers = 0;
            backend.tape().unordered(true);
            try {
                for (String user : onPage) {
                    boolean inSpace = read(user, read.getHomepageId()).getHasPermission();
                    boolean reads = read(user, page.getId()).getHasPermission();
                    check(reads == inSpace, inSpace
                            ? "a user who can view the private space cannot read a page granted to it"
                            : "a user who cannot view the private space reads a page through the page grant alone");
                    if (inSpace) viewers++; else denied++;
                }
            } finally {
                backend.tape().unordered(false);
            }
            check(denied > 0, "every granted user can view the private space");

            Map<String, ConfluenceEntity> byId = new HashMap<>();
            backend.tape().unordered(true);
            try {
                CrawlPass.full(backend.config(), backend.client(), List.of(key)).changes()
                        .forEach(change -> byId.put(change.getEntity().getEntityId(), change.getEntity()));
            } finally {
                backend.tape().unordered(false);
            }
            privateRecords.clear();
            byId.values().stream().filter(e -> e.hasSpaceAccess() || e.hasAccessChain() || e.hasUser()
                    || e.hasGroup() || e.hasGroupMember())
                    .sorted(Comparator.comparing(ConfluenceEntity::getEntityId))
                    .forEach(privateRecords::add);
            check(byId.containsKey("page:" + page.getId() + "/access"), "no access chain for the private page");
            check(byId.containsKey("space:" + privateSpace.getId() + "/access"), "no space grants record");
            return onPage.size() + " users granted on a page of a private space (" + refused.size()
                    + " refused): " + denied + " who cannot view the space are denied, " + viewers
                    + " who can view it read the page";
        });
    }

    private String privateSpaceKey() {
        return "ACLP" + Integer.toHexString(backend.run().hashCode() & 0x7fffffff).toUpperCase(Locale.ROOT);
    }

    /** Asks for the delete of the space the non-admin account could not make, once no space has its key. */
    private void deleteNoSpace() {
        step("DeleteSpace", "DeleteSpace of the key the refused CreateSpace named", () -> {
            String key = privateSpaceKey();
            try {
                stub().getSpace(GetSpaceRequest.newBuilder().setKey(key).build());
                leftBehind.add("space " + key + ": it has the key of the run and was not deleted");
                throw new AssertionError("a space has the key " + key + " of the run: it is not deleted");
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                    throw e;
                }
            }
            return AdminOnly.DELETE_SPACE.refused(() -> stub().deleteSpace(
                    DeleteSpaceRequest.newBuilder().setKey(key).build()));
        });
    }

    private void deletePrivateSpace() {
        if (privateSpace == null) {
            if (backend.nonAdmin() && parent != null) {
                deleteNoSpace();
            }
            return;
        }
        step("DeleteSpace", "delete the private space", () -> {
            String task = stub().deleteSpace(DeleteSpaceRequest.newBuilder().setKey(privateSpace.getKey()).build())
                    .getTaskId();
            check(!task.isEmpty(), "no task id was answered");
            for (int attempt = 0; attempt < 60; attempt++) {
                LongRunningTask state = stub().getLongRunningTask(GetLongRunningTaskRequest.newBuilder()
                        .setTaskId(task).build()).getTask();
                if (state.getFinished()) {
                    check(state.getSuccessful(), "the delete ended with errors " + state.getErrorsList());
                    privateSpace = null;
                    return "the private space is deleted";
                }
                backend.tape().pause(Duration.ofSeconds(2));
            }
            leftBehind.add("space " + privateSpace.getKey() + ": the delete did not finish in two minutes");
            throw new AssertionError("the delete did not finish in two minutes");
        });
    }

    private CheckContentPermissionResponse read(String account, String contentId) {
        CheckContentPermissionRequest request = CheckContentPermissionRequest.newBuilder().setContentId(contentId)
                .setSubject(user(account)).setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_READ)
                .build();
        CheckContentPermissionResponse response = stub().checkContentPermission(request);
        checks.add(new Check(request, response));
        return response;
    }

    private static ContentPermissionPrincipal user(String account) {
        return ContentPermissionPrincipal.newBuilder()
                .setPrincipalType(ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_USER)
                .setPrincipalId(account).build();
    }

    private static final Set<String> CONSUMER_DOMAINS = Set.of("gmail.com", "googlemail.com",
            "outlook.com", "hotmail.com", "live.com", "msn.com", "yahoo.com", "icloud.com", "me.com", "proton.me",
            "protonmail.com", "example.invalid");

    /** A consumer mail domain by name; any other domain only as onmicrosoft.com or custom. */
    private static String domainClass(String email) {
        String domain = email.substring(email.indexOf('@') + 1).toLowerCase(Locale.ROOT);
        if (CONSUMER_DOMAINS.contains(domain)) return domain;
        return domain.endsWith(".onmicrosoft.com") ? "onmicrosoft.com" : "custom";
    }

    private void cleanUp() {
        deletePrivateSpace();
        for (int i = created.size() - 1; i >= 0; i--) {
            String id = created.get(i);
            try {
                stub().deletePage(DeletePageRequest.newBuilder().setId(id).build());
                if (AdminOnly.PURGE.call(backend.nonAdmin(), () -> stub().deletePage(
                        DeletePageRequest.newBuilder().setId(id).setPurge(true).build()))) {
                    inTrash.add("page " + id + " (in the trash, not purged)");
                }
            } catch (AssertionError e) {
                leftBehind.add("page " + id + ": " + e.getMessage());
            } catch (StatusRuntimeException e) {
                if (e.getStatus().getCode() != Status.Code.NOT_FOUND) {
                    leftBehind.add("page " + id + ": " + describe(e));
                }
            }
        }
        Set<String> seen = new LinkedHashSet<>();
        rows.forEach(row -> seen.add(row.rpc()));
        for (String rpc : RPCS) {
            if (!seen.contains(rpc)) {
                rows.add(parent == null ? new Row(rpc, rpc, "SKIPPED", "the parent page could not be created")
                        : new Row(rpc, rpc, "FAIL", "not exercised by this test"));
            }
        }
    }

    // ======================================================================
    // STEPS, ROWS, CALLS
    // ======================================================================

    private void step(String rpc, String label, Step body) {
        try {
            rows.add(new Row(rpc, label, "PASS", scrub(body.run())));
        } catch (StatusRuntimeException e) {
            rows.add(new Row(rpc, label, ScopeLeftOut.rpc(rpc) && ScopeLeftOut.refused(e.getStatus())
                    ? ScopeLeftOut.OUTCOME : "FAIL", describe(e)));
        } catch (Throwable t) {
            if (t instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            rows.add(new Row(rpc, label, "FAIL", scrub(t.getClass().getSimpleName() + ": " + t.getMessage())));
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private String describe(StatusRuntimeException e) {
        String description = String.valueOf(e.getStatus().getDescription()).replace('\n', ' ');
        return scrub(e.getStatus().getCode() + ": "
                + (description.length() > 300 ? description.substring(0, 300) + "..." : description));
    }

    private String scrub(String text) {
        String out = text == null ? "" : text;
        for (String secret : backend.secrets()) {
            out = out.replace(secret, "***");
        }
        return out;
    }

    /** The run as a Markdown report, one table row per step. */
    String report(String host) {
        StringBuilder md = new StringBuilder("# Confluence live ACL run\n\n");
        md.append("- Site: ").append(host).append(", space ").append(backend.spaceKey()).append('\n');
        Map<String, Integer> outcomes = new TreeMap<>();
        rows.forEach(row -> outcomes.merge(row.outcome(), 1, Integer::sum));
        md.append("- Rows: ").append(rows.size()).append(", outcomes ").append(outcomes).append("\n\n");
        md.append("| rpc | step | outcome | detail |\n|---|---|---|---|\n");
        rows.forEach(row -> md.append("| ").append(row.rpc()).append(" | ").append(row.label()).append(" | ")
                .append(row.outcome()).append(" | ").append(row.detail().replace("|", "\\|")).append(" |\n"));
        List<String> left = new ArrayList<>(leftBehind);
        left.addAll(inTrash);
        md.append("\n## Left behind\n\n").append(left.isEmpty() ? "Nothing.\n" : String.join("\n", left) + "\n");
        return md.toString();
    }

    private ContentPermissionPrincipal self() {
        return ContentPermissionPrincipal.newBuilder()
                .setPrincipalType(ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_USER)
                .setPrincipalId(parent.getAuthorId()).build();
    }

    private ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub() {
        return ConfluenceServiceGrpc.newBlockingStub(channel).withDeadlineAfter(CALL_DEADLINE_SECONDS, TimeUnit.SECONDS);
    }

    private static ContentRef page(String id) {
        return ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE).setId(id).build();
    }

    private static ContentBody storage(String xhtml) {
        return ContentBody.newBuilder().setStorage(StorageBody.newBuilder().setValue(xhtml)).build();
    }
}
