package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.assertj.core.groups.Tuple;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The restriction, permission, space role, transition, operation and content type rpcs end to end
 * against the fake REST server.
 */
class ConfluencePermissionRpcTest extends ConfluenceRpcTestBase {

    @Test
    void getRestrictionStateServesThePermissionTargets() {
        fake.stub("/wiki/api/v2/folders/f1/restriction-state",
                "{\"state\":\"VIEW_RESTRICTED\",\"createdAt\":\"2024-02-01T10:00:00.000Z\","
                        + "\"createdByAaid\":\"acc-1\"}");

        RestrictionState state = stub.getRestrictionState(GetRestrictionStateRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_FOLDER).setId("f1"))
                .build()).getRestrictionState();

        assertThat(state.getState()).isEqualTo(ContentRestrictionState.CONTENT_RESTRICTION_STATE_VIEW_RESTRICTED);
        assertThat(state.getCreatedBy()).isEqualTo("acc-1");
        assertInvalid(() -> stub.getRestrictionState(GetRestrictionStateRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_ATTACHMENT)
                        .setId("a1")).build()));
    }

    @Test
    void listContentPermissionsForwardsOperationAndPrincipal() {
        fake.stub("/wiki/api/v2/blogposts/300/permissions", ConfluenceFixtures.listJson(null, "",
                "{\"operation\":\"read\",\"principal\":{\"principalType\":\"group\","
                        + "\"principalId\":\"g1\"},\"createdAt\":\"2024-02-01T10:00:00.000Z\","
                        + "\"createdBy\":\"acc-1\"}"));

        List<ContentPermission> permissions = new ArrayList<>();
        stub.listContentPermissions(ListContentPermissionsRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_BLOG_POST)
                        .setId("300"))
                .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_READ)
                .setPrincipalType(ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_GROUP)
                .setPrincipalId("g1").build()).forEachRemaining(r -> permissions.add(r.getPermission()));

        assertThat(permissions).singleElement().satisfies(p -> {
            assertThat(p.getOperation()).isEqualTo(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_READ);
            assertThat(p.getPrincipal().getPrincipalType())
                    .isEqualTo(ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_GROUP);
            assertThat(p.getPrincipal().getPrincipalId()).isEqualTo("g1");
        });
        assertThat(fake.lastTo("/wiki/api/v2/blogposts/300/permissions").params())
                .containsExactlyInAnyOrderEntriesOf(Map.of("limit", "100",
                        "operation", "read", "principal-type", "group", "principal-id", "g1"));
        assertInvalid(() -> stub.listContentPermissions(ListContentPermissionsRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE).setId("200"))
                .setPrincipalId("g1").build()).hasNext());
    }

    @Test
    void spacePermissionAssignmentsRolesAndRoleAssignments() {
        fake.stub("/wiki/api/v2/spaces/100/permissions", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"sp-1\",\"principal\":{\"type\":\"role\",\"id\":\"r1\"},"
                        + "\"operation\":{\"key\":\"administer\",\"targetType\":\"space\"}}"));
        fake.stub("/wiki/api/v2/space-roles", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"r1\",\"type\":\"SYSTEM\",\"name\":\"Admin\",\"description\":\"d\","
                        + "\"spacePermissions\":[\"sp-1\"]}"));
        fake.stub("/wiki/api/v2/spaces/100/role-assignments", ConfluenceFixtures.listJson(null, "",
                "{\"principal\":{\"principalType\":\"ACCESS_CLASS\",\"principalId\":"
                        + "\"authenticated-users\"},\"roleId\":\"r1\"}"));
        fake.stub("/wiki/api/v2/space-role-mode", "{\"mode\":\"ROLES_TRANSITION\"}");
        Principal user = Principal.newBuilder().setPrincipalType(PrincipalType.PRINCIPAL_TYPE_USER)
                .setPrincipalId("acc-1").build();

        List<SpacePermissionAssignment> assignments = new ArrayList<>();
        stub.listSpacePermissionAssignments(ListSpacePermissionAssignmentsRequest.newBuilder()
                .setSpaceId("100").build()).forEachRemaining(r -> assignments.add(r.getAssignment()));
        assertThat(assignments).singleElement().satisfies(a -> {
            assertThat(a.getPrincipal().getType())
                    .isEqualTo(SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_ROLE);
            assertThat(a.getOperation().getKey())
                    .isEqualTo(SpacePermissionOperationKey.SPACE_PERMISSION_OPERATION_KEY_ADMINISTER);
        });

        List<SpaceRole> roles = new ArrayList<>();
        stub.listSpaceRoles(ListSpaceRolesRequest.newBuilder().setSpaceId("100")
                .setRoleType(RoleType.ROLE_TYPE_SYSTEM).setPrincipal(user).build())
                .forEachRemaining(r -> roles.add(r.getRole()));
        assertThat(roles).singleElement().satisfies(r -> {
            assertThat(r.getType()).isEqualTo(RoleType.ROLE_TYPE_SYSTEM);
            assertThat(r.getSpacePermissionsList()).containsExactly("sp-1");
        });
        assertThat(fake.lastTo("/wiki/api/v2/space-roles").params()).containsExactlyInAnyOrderEntriesOf(
                Map.of("limit", "100", "space-id", "100", "role-type", "SYSTEM",
                        "principal-type", "USER", "principal-id", "acc-1"));

        List<SpaceRoleAssignment> roleAssignments = new ArrayList<>();
        stub.listSpaceRoleAssignments(ListSpaceRoleAssignmentsRequest.newBuilder().setSpaceId("100")
                .setRoleId("r1").setRoleType(RoleType.ROLE_TYPE_CUSTOM).build())
                .forEachRemaining(r -> roleAssignments.add(r.getAssignment()));
        assertThat(roleAssignments).singleElement().satisfies(a -> {
            assertThat(a.getRoleId()).isEqualTo("r1");
            assertThat(a.getPrincipal().getPrincipalType()).isEqualTo(PrincipalType.PRINCIPAL_TYPE_ACCESS_CLASS);
        });
        assertThat(fake.lastTo("/wiki/api/v2/spaces/100/role-assignments").params())
                .containsExactlyInAnyOrderEntriesOf(Map.of("limit", "100", "role-id", "r1",
                        "role-type", "CUSTOM"));
        assertInvalid(() -> stub.listSpaceRoleAssignments(ListSpaceRoleAssignmentsRequest.newBuilder()
                .setSpaceId("100").setPrincipal(Principal.newBuilder().setPrincipalId("x")).build())
                .hasNext());

        assertThat(stub.getSpaceRoleMode(GetSpaceRoleModeRequest.getDefaultInstance()).getMode())
                .isEqualTo(SpaceRoleMode.SPACE_ROLE_MODE_ROLES_TRANSITION);
    }

    @Test
    void aLongRunningTaskIsReadWithItsState() {
        fake.stub("/wiki/rest/api/longtask/77", "{\"id\":\"77\",\"name\":{\"key\":\"space.delete\","
                + "\"args\":[]},\"elapsedTime\":1234,\"percentageComplete\":100,\"successful\":true,"
                + "\"finished\":true,\"status\":\"done\","
                + "\"messages\":[{\"translation\":\"Space removed\",\"args\":[]}],"
                + "\"errors\":[{\"translation\":\"one page skipped\",\"args\":[]}]}");

        LongRunningTask task = stub.getLongRunningTask(GetLongRunningTaskRequest.newBuilder()
                .setTaskId("77").build()).getTask();

        assertThat(task).isEqualTo(LongRunningTask.newBuilder().setId("77").setNameKey("space.delete")
                .setElapsedTimeMs(1234).setPercentageComplete(100).setSuccessful(true).setFinished(true)
                .setStatus("done").addMessages("Space removed").addErrors("one page skipped")
                .addMessageDetails(LongRunningTaskMessage.newBuilder().setTranslation("Space removed"))
                .addErrorDetails(LongRunningTaskMessage.newBuilder()
                        .setTranslation("one page skipped")).build());
        assertInvalid(() -> stub.getLongRunningTask(GetLongRunningTaskRequest.getDefaultInstance()));
    }

    @Test
    void resolveContentTypesChunksAndTypesTheResults() throws Exception {
        fake.stub("/wiki/api/v2/content/convert-ids-to-types", "{\"results\":{\"1\":\"page\","
                + "\"2\":\"inline-comment\",\"3\":\"ac:my-app:thing\"}}");
        ResolveContentTypesRequest.Builder request = ResolveContentTypesRequest.newBuilder();
        for (int i = 1; i <= 150; i++) {
            request.addIds(String.valueOf(i));
        }

        ResolveContentTypesResponse response = stub.resolveContentTypes(request.build());

        List<FakeConfluenceServer.RecordedRequest> calls =
                fake.requestsTo("/wiki/api/v2/content/convert-ids-to-types");
        assertThat(calls).hasSize(2);
        ObjectMapper json = new ObjectMapper();
        assertThat(json.readTree(calls.get(0).body()).path("contentIds")).hasSize(100);
        assertThat(json.readTree(calls.get(1).body()).path("contentIds")).hasSize(50);
        assertThat(response.getResultsList().subList(0, 3)).extracting(
                ResolvedContentType::getId, ResolvedContentType::getType, ResolvedContentType::getCustomType)
                .containsExactly(
                        Tuple.tuple("1", ContentType.CONTENT_TYPE_PAGE, ""),
                        Tuple.tuple("2", ContentType.CONTENT_TYPE_INLINE_COMMENT, ""),
                        Tuple.tuple("3", ContentType.CONTENT_TYPE_UNSPECIFIED,
                                "ac:my-app:thing"));
    }

    @Test
    void listOperationsReadsTheFullListForContentAndSpaces() {
        String ops = "{\"operations\":[{\"operation\":\"read\",\"targetType\":\"page\"},"
                + "{\"operation\":\"update\",\"targetType\":\"page\"}]}";
        fake.stub("/wiki/api/v2/embeds/e1/operations", ops);
        fake.stub("/wiki/api/v2/spaces/100/operations",
                "{\"operations\":[{\"operation\":\"administer\",\"targetType\":\"space\"}]}");

        assertThat(stub.listOperations(ListOperationsRequest.newBuilder()
                .setContent(ref(ContentType.CONTENT_TYPE_SMART_LINK, "e1")).build()).getOperationsList())
                .extracting(Operation::getOperation, Operation::getTargetType).containsExactly(
                        Tuple.tuple("read", "page"),
                        Tuple.tuple("update", "page"));
        assertThat(stub.listOperations(ListOperationsRequest.newBuilder().setSpaceId("100").build())
                .getOperationsList()).extracting(Operation::getOperation).containsExactly("administer");
        assertInvalid(() -> stub.listOperations(ListOperationsRequest.getDefaultInstance()));
    }

    @Test
    void getSpaceRoleAndListSpacePermissions() {
        fake.stub("/wiki/api/v2/space-roles/r1", "{\"id\":\"r1\",\"type\":\"CUSTOM\",\"name\":\"Editor\","
                + "\"description\":\"d\",\"spacePermissions\":[\"read/space\"],\"_links\":{\"base\":\"b\"}}");
        fake.stub("/wiki/api/v2/space-permissions", ConfluenceFixtures.listJson(null, "",
                "{\"id\":\"read/space\",\"displayName\":\"View space\",\"description\":\"d\","
                        + "\"requiredPermissionIds\":[]}",
                "{\"id\":\"create/page\",\"displayName\":\"Add pages\",\"description\":\"d2\","
                        + "\"requiredPermissionIds\":[\"read/space\"]}"));

        SpaceRole role = stub.getSpaceRole(GetSpaceRoleRequest.newBuilder().setId("r1").build()).getRole();
        assertThat(role.getType()).isEqualTo(RoleType.ROLE_TYPE_CUSTOM);
        assertThat(role.getSpacePermissionsList()).containsExactly("read/space");

        List<SpacePermission> permissions = new ArrayList<>();
        stub.listSpacePermissions(ListSpacePermissionsRequest.getDefaultInstance())
                .forEachRemaining(r -> permissions.add(r.getPermission()));
        assertThat(permissions).extracting(SpacePermission::getId, SpacePermission::getDisplayName)
                .containsExactly(Tuple.tuple("read/space", "View space"),
                        Tuple.tuple("create/page", "Add pages"));
        assertThat(permissions.get(1).getRequiredPermissionIdsList()).containsExactly("read/space");
        assertThat(fake.lastTo("/wiki/api/v2/space-permissions").params())
                .containsExactlyEntriesOf(Map.of("limit", "100"));
    }

    @Test
    void transitionCombinationsFollowTheBodyCursorAndTypePrincipals() {
        fake.stub("/wiki/api/v2/space-permissions/transition/combinations?limit=100",
                "{\"results\":[{\"combinationId\":\"k1\",\"spaceCount\":3,\"principalCount\":9,"
                        + "\"permissions\":[{\"id\":\"VIEW_CONTENT\",\"displayName\":\"View\"}],"
                        + "\"principalTypes\":[\"USER\",\"ALL_LICENSED_USERS_USER_CLASS\",\"ROBOT\"]}],"
                        + "\"generatedAt\":\"2024-03-02T00:00:00Z\",\"cursor\":\"c2\"}");
        fake.stub("/wiki/api/v2/space-permissions/transition/combinations?cursor=c2&limit=100",
                "{\"results\":[{\"combinationId\":\"k2\",\"spaceCount\":1,\"principalCount\":1,"
                        + "\"permissions\":[],\"principalTypes\":[\"GROUP\"]}],"
                        + "\"generatedAt\":\"2024-03-02T00:00:00Z\",\"cursor\":null}");

        List<ListSpacePermissionTransitionCombinationsResponse> out = new ArrayList<>();
        stub.listSpacePermissionTransitionCombinations(
                ListSpacePermissionTransitionCombinationsRequest.getDefaultInstance())
                .forEachRemaining(out::add);

        assertThat(out).extracting(r -> r.getCombination().getCombinationId()).containsExactly("k1", "k2");
        BulkTransitionCombinationEntry first = out.get(0).getCombination();
        assertThat(first.getSpaceCount()).isEqualTo(3);
        assertThat(first.getPrincipalCount()).isEqualTo(9);
        assertThat(first.getPermissions(0).getDisplayName()).isEqualTo("View");
        assertThat(first.getPrincipalTypesList())
                .containsExactly("USER", "ALL_LICENSED_USERS_USER_CLASS", "ROBOT");
        assertThat(first.getTypedPrincipalTypesList()).containsExactly(
                BulkTransitionPrincipalType.BULK_TRANSITION_PRINCIPAL_TYPE_USER,
                BulkTransitionPrincipalType.BULK_TRANSITION_PRINCIPAL_TYPE_ALL_LICENSED_USERS_USER_CLASS,
                BulkTransitionPrincipalType.BULK_TRANSITION_PRINCIPAL_TYPE_UNSPECIFIED);
        assertThat(out).allSatisfy(r -> assertThat(r.getGeneratedAt().getSeconds())
                .isEqualTo(T2.getEpochSecond()));
        assertThat(fake.requestsTo("/wiki/api/v2/space-permissions/transition/combinations")).hasSize(2);
    }

    @Test
    void transitionCombinationsRefuseARepeatedCursor() {
        fake.stub("/wiki/api/v2/space-permissions/transition/combinations",
                "{\"results\":[],\"cursor\":\"same\"}");
        assertThatThrownBy(() -> stub.listSpacePermissionTransitionCombinations(
                ListSpacePermissionTransitionCombinationsRequest.getDefaultInstance()).forEachRemaining(r -> { }))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(
                        e.getStatus().getCode()).isEqualTo(Status.Code.INTERNAL));
    }

    @Test
    void getSpacePermissionTransitionTaskTypesTheStatus() {
        fake.stub("/wiki/api/v2/space-permissions/transition/tasks/t1",
                "{\"taskId\":\"t1\",\"status\":\"FAILED\",\"errorMessage\":\"boom\"}");
        fake.stub("/wiki/api/v2/space-permissions/transition/tasks/t2",
                "{\"taskId\":\"t2\",\"status\":\"IN_PROGRESS\",\"errorMessage\":null}");

        BulkTransitionTaskStatusResponse failed = stub.getSpacePermissionTransitionTask(
                GetSpacePermissionTransitionTaskRequest.newBuilder().setTaskId("t1").build()).getTask();
        assertThat(failed.getStatus()).isEqualTo(BulkTransitionTaskStatus.BULK_TRANSITION_TASK_STATUS_FAILED);
        assertThat(failed.getErrorMessage()).isEqualTo("boom");
        BulkTransitionTaskStatusResponse running = stub.getSpacePermissionTransitionTask(
                GetSpacePermissionTransitionTaskRequest.newBuilder().setTaskId("t2").build()).getTask();
        assertThat(running.getStatus())
                .isEqualTo(BulkTransitionTaskStatus.BULK_TRANSITION_TASK_STATUS_IN_PROGRESS);
        assertThat(running.hasErrorMessage()).isFalse();
    }

    @Test
    void getAdminKeyReadsTheCallersKeyAndMapsAbsenceToNotFound() {
        fake.stub("/wiki/api/v2/admin-key",
                "{\"accountId\":\"acc-1\",\"expirationTime\":\"2024-03-03T00:00:00.000Z\"}");
        AdminKeyResponse key = stub.getAdminKey(GetAdminKeyRequest.getDefaultInstance()).getAdminKey();
        assertThat(key.getAccountId()).isEqualTo("acc-1");
        assertThat(key.getExpirationTime().getSeconds()).isEqualTo(T3.getEpochSecond());
        assertThat(fake.lastTo("/wiki/api/v2/admin-key").method()).isEqualTo("GET");

        fake.stub("/wiki/api/v2/admin-key", new FakeConfluenceServer.Stub(404, "{}", Map.of()));
        assertThatThrownBy(() -> stub.getAdminKey(GetAdminKeyRequest.getDefaultInstance()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> assertThat(
                        e.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND));
    }

    @Test
    void checkAccessByEmailChunksAndMergesTheResults() throws Exception {
        fake.stub("/wiki/api/v2/user/access/check-access-by-email",
                "{\"emailsWithoutAccess\":[\"u1@x.io\"],\"invalidEmails\":[\"bad\"]}");
        CheckAccessByEmailRequest.Builder request = CheckAccessByEmailRequest.newBuilder();
        for (int i = 0; i < 150; i++) {
            request.addEmails("u" + i + "@x.io");
        }
        request.addEmails("u0@x.io").addEmails(" "); // duplicates and blanks drop

        CheckAccessByEmailResponse response = stub.checkAccessByEmail(request.build());

        assertThat(response.getEmailsWithoutAccessList()).containsExactly("u1@x.io", "u1@x.io");
        assertThat(response.getInvalidEmailsList()).containsExactly("bad", "bad");
        List<FakeConfluenceServer.RecordedRequest> calls =
                fake.requestsTo("/wiki/api/v2/user/access/check-access-by-email");
        assertThat(calls).hasSize(2).allSatisfy(c -> assertThat(c.method()).isEqualTo("POST"));
        ObjectMapper json = new ObjectMapper();
        assertThat(json.readTree(calls.get(0).body()).path("emails")).hasSize(100);
        assertThat(json.readTree(calls.get(1).body()).path("emails")).hasSize(50);
    }
}
