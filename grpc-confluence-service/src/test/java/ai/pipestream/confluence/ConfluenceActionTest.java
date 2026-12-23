package ai.pipestream.confluence;

import opennlp.tools.util.StringUtil;
import ai.pipestream.confluence.v1.AddContentPermissionsRequest;
import ai.pipestream.confluence.v1.AddContentPermissionsResponse;
import ai.pipestream.confluence.v1.AddGroupMemberRequest;
import ai.pipestream.confluence.v1.AddLabelsRequest;
import ai.pipestream.confluence.v1.AddLabelsResponse;
import ai.pipestream.confluence.v1.AddSpacePermissionRequest;
import ai.pipestream.confluence.v1.ArchivePagesRequest;
import ai.pipestream.confluence.v1.BulkAssignSpaceRolesRequest;
import ai.pipestream.confluence.v1.BulkAssignSpaceRolesResponse;
import ai.pipestream.confluence.v1.BulkRemoveSpaceAccessRequest;
import ai.pipestream.confluence.v1.BulkRemoveSpaceAccessResponse;
import ai.pipestream.confluence.v1.BulkTransitionPrincipalType;
import ai.pipestream.confluence.v1.BulkTransitionPrincipalTypeAssignment;
import ai.pipestream.confluence.v1.BulkTransitionRoleAssignment;
import ai.pipestream.confluence.v1.BulkTransitionSpaceSelection;
import ai.pipestream.confluence.v1.BulkTransitionSpaceTarget;
import ai.pipestream.confluence.v1.BulkTransitionSpaceType;
import ai.pipestream.confluence.v1.BulkTransitionTask;
import ai.pipestream.confluence.v1.ConfluenceServiceGrpc;
import ai.pipestream.confluence.v1.ConfluenceServiceOuterClass;
import ai.pipestream.confluence.v1.ConnectorSecrets;
import ai.pipestream.confluence.v1.ConnectorSettings;
import ai.pipestream.confluence.v1.ContentPermissionGrant;
import ai.pipestream.confluence.v1.ContentPermissionOperation;
import ai.pipestream.confluence.v1.ContentPermissionPrincipal;
import ai.pipestream.confluence.v1.ContentPermissionPrincipalType;
import ai.pipestream.confluence.v1.ContentRef;
import ai.pipestream.confluence.v1.ContentRestrictionState;
import ai.pipestream.confluence.v1.ContentStateInput;
import ai.pipestream.confluence.v1.ContentStateTarget;
import ai.pipestream.confluence.v1.ContentType;
import ai.pipestream.confluence.v1.CopyPageHierarchyRequest;
import ai.pipestream.confluence.v1.CopyPageHierarchyResponse;
import ai.pipestream.confluence.v1.CreateContentPropertyRequest;
import ai.pipestream.confluence.v1.CreateContentPropertyResponse;
import ai.pipestream.confluence.v1.CreateGroupRequest;
import ai.pipestream.confluence.v1.CreateInlineCommentRequest;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.CreatePageResponse;
import ai.pipestream.confluence.v1.CreateSpacePropertyRequest;
import ai.pipestream.confluence.v1.DeleteAppPropertyRequest;
import ai.pipestream.confluence.v1.DeleteAppPropertyResponse;
import ai.pipestream.confluence.v1.DeleteContentPermissionsRequest;
import ai.pipestream.confluence.v1.DeleteContentPropertyRequest;
import ai.pipestream.confluence.v1.DeleteContentTemplateRequest;
import ai.pipestream.confluence.v1.DeleteContentTemplateResponse;
import ai.pipestream.confluence.v1.DeleteContentVersionRequest;
import ai.pipestream.confluence.v1.DeleteContentVersionResponse;
import ai.pipestream.confluence.v1.DeleteCustomContentRequest;
import ai.pipestream.confluence.v1.DeleteCustomContentResponse;
import ai.pipestream.confluence.v1.DeleteFolderRequest;
import ai.pipestream.confluence.v1.DeleteGroupRequest;
import ai.pipestream.confluence.v1.DeletePageRequest;
import ai.pipestream.confluence.v1.DeletePageResponse;
import ai.pipestream.confluence.v1.DeletePageTreeRequest;
import ai.pipestream.confluence.v1.DeletePageTreeResponse;
import ai.pipestream.confluence.v1.DeleteSpacePropertyRequest;
import ai.pipestream.confluence.v1.DeleteSpaceRequest;
import ai.pipestream.confluence.v1.DeleteSpaceResponse;
import ai.pipestream.confluence.v1.DeleteSpaceRoleRequest;
import ai.pipestream.confluence.v1.DeleteSpaceRoleResponse;
import ai.pipestream.confluence.v1.GenerateSpacePermissionTransitionCombinationsRequest;
import ai.pipestream.confluence.v1.GenerateSpacePermissionTransitionCombinationsResponse;
import ai.pipestream.confluence.v1.GetAppPropertyRequest;
import ai.pipestream.confluence.v1.GetBlogPostRequest;
import ai.pipestream.confluence.v1.GetPageRequest;
import ai.pipestream.confluence.v1.GetPageResponse;
import ai.pipestream.confluence.v1.GetSpaceRequest;
import ai.pipestream.confluence.v1.InlineCommentSelection;
import ai.pipestream.confluence.v1.LabelInput;
import ai.pipestream.confluence.v1.ListAppPropertiesRequest;
import ai.pipestream.confluence.v1.ListAppPropertiesResponse;
import ai.pipestream.confluence.v1.ListPagesRequest;
import ai.pipestream.confluence.v1.ListPagesResponse;
import ai.pipestream.confluence.v1.Principal;
import ai.pipestream.confluence.v1.PrincipalType;
import ai.pipestream.confluence.v1.PropertyEntry;
import ai.pipestream.confluence.v1.PropertyKey;
import ai.pipestream.confluence.v1.PropertyObject;
import ai.pipestream.confluence.v1.PropertyValue;
import ai.pipestream.confluence.v1.RemoveContentStateRequest;
import ai.pipestream.confluence.v1.RemoveGroupMemberRequest;
import ai.pipestream.confluence.v1.RemoveLabelRequest;
import ai.pipestream.confluence.v1.RpcKind;
import ai.pipestream.confluence.v1.RpcRole;
import ai.pipestream.confluence.v1.RpcRoleProto;
import ai.pipestream.confluence.v1.SetAppPropertyRequest;
import ai.pipestream.confluence.v1.SetAppPropertyResponse;
import ai.pipestream.confluence.v1.SetContentStateRequest;
import ai.pipestream.confluence.v1.SetContentStateResponse;
import ai.pipestream.confluence.v1.SetRestrictionStateRequest;
import ai.pipestream.confluence.v1.SetSpaceRoleAssignmentsRequest;
import ai.pipestream.confluence.v1.SpaceRoleAssignment;
import ai.pipestream.confluence.v1.TaskStatus;
import ai.pipestream.confluence.v1.UpdateContentPropertyRequest;
import ai.pipestream.confluence.v1.UpdatePageTitleRequest;
import ai.pipestream.confluence.v1.UpdateTaskRequest;
import ai.pipestream.confluence.v1.UpdateTaskResponse;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.CustomAction;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.InvokeActionRequest;
import ai.pipestream.integration.v1.InvokeActionResponse;
import ai.pipestream.integration.v1.WriteReceipt;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.grpc.ClientInterceptors;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * InvokeAction of the connector platform's {@code ConnectorService} against
 * the fake site, called with the context the platform's catalog resolves:
 * every rpc of {@code ConfluenceService} that reads is a custom action that
 * answers what the rpc answers.
 */
class ConfluenceActionTest {

    private static final String V2 = "/wiki/api/v2/";

    private final List<String[]> spaces = new CopyOnWriteArrayList<>();
    private FakeConfluenceServer fake;
    private ConfluenceConnectorGrpcService service;
    private PlatformStack platform;
    private String connectionId;

    @BeforeEach
    void startStack() throws Exception {
        fake = FakeConfluenceServer.start();
        service = new ConfluenceConnectorGrpcService(ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO));
        platform = PlatformStack.start(service);
        EngSite.stub(fake, spaces);
        fake.stub(V2 + "spaces/100", ConfluenceFixtures.spaceJson("100", "ENG", "Engineering"));
        fake.stub(V2 + "pages/200", ConfluenceFixtures.pageJson("200", "100", "Design Doc", EngSite.T2.toString()));
        connectionId = platform.connect(settings().build(), "token-123").getConnectionId();
    }

    @AfterEach
    void stopStack() {
        platform.close();
        service.close();
        fake.close();
    }

    // ======================================================================
    // WHAT THE CONNECTOR DECLARES
    // ======================================================================

    @Test
    void everyRpcIsServedByAGenericActionOrIsDeclaredOrChangesConfluence() {
        Set<String> declared = new TreeSet<>();
        actions().forEach(action -> declared.add(action.getCustomActionId()));
        Set<String> reading = new TreeSet<>();
        Set<String> changing = new TreeSet<>();
        for (MethodDescriptor<?, ?> method : ConfluenceServiceGrpc.getServiceDescriptor().getMethods()) {
            String rpc = method.getBareMethodName();
            boolean action = declared.contains(ConfluenceActions.id(rpc));
            boolean changes = ConfluenceActions.MUTATING.contains(rpc);
            int claims = (ConfluenceActions.GENERIC.containsKey(rpc) ? 1 : 0) + (action || changes ? 1 : 0);
            assertThat(claims).as("rpc %s is one of: served by a generic action; a custom action or changing", rpc)
                    .isEqualTo(1);
            if (action) {
                (changes ? changing : reading).add(rpc);
            }
        }
        assertThat(reading).hasSize(106);
        // A changing rpc is an action once what it writes is known: one entity Fetch reads, or none.
        assertThat(ConfluenceActions.receipted()).hasSize(61).doesNotContainAnyElementsOf(ConfluenceActions.NO_ENTITY);
        assertThat(ConfluenceActions.NO_ENTITY).hasSize(29);
        Set<String> known = new TreeSet<>(ConfluenceActions.receipted());
        known.addAll(ConfluenceActions.NO_ENTITY);
        assertThat(changing).isEqualTo(known);
        assertThat(declared).hasSize(196);
        Set<String> writes = new TreeSet<>(ConfluenceWriteRoutes.rpcs());
        writes.removeAll(ConfluenceWriteRoutes.STREAMING);
        assertThat(ConfluenceActions.MUTATING).as("the rpcs that change Confluence are the write rpcs")
                .containsExactlyInAnyOrderElementsOf(writes);
    }

    @Test
    void everyRpcCarriesItsRoleInTheContract() {
        Map<RpcKind, Integer> kinds = new EnumMap<>(RpcKind.class);
        for (Descriptors.MethodDescriptor method : ConfluenceServiceOuterClass.getDescriptor()
                .findServiceByName("ConfluenceService").getMethods()) {
            RpcRole role = method.getOptions().getExtension(RpcRoleProto.rpcRole);
            assertThat(role.getKind()).as("the rpc_role of %s", method.getName())
                    .isNotIn(RpcKind.RPC_KIND_UNSPECIFIED, RpcKind.UNRECOGNIZED);
            kinds.merge(role.getKind(), 1, Integer::sum);
        }
        assertThat(kinds).containsExactlyInAnyOrderEntriesOf(Map.of(RpcKind.RPC_KIND_READ, 106,
                RpcKind.RPC_KIND_GENERIC, 2, RpcKind.RPC_KIND_WRITE, 47, RpcKind.RPC_KIND_NO_ENTITY, 29,
                RpcKind.RPC_KIND_ACCESS, 8, RpcKind.RPC_KIND_TASK, 4, RpcKind.RPC_KIND_TRANSITION, 2,
                RpcKind.RPC_KIND_UNDECLARED_CHANGE, 7));
        assertThat(ConfluenceActions.PARENTS).containsExactlyInAnyOrder("DeletePage", "DeleteFolder",
                "DeleteWhiteboard", "DeleteDatabase", "DeleteSmartLink");
    }

    @Test
    void anActionNamesItsRpcAndTheTypesTheDescriptorCarries() {
        ConnectorDescriptor descriptor = platform.connector().describe(DescribeRequest.getDefaultInstance())
                .getConnector();
        Set<String> messages = new HashSet<>();
        for (FileDescriptorProto file : descriptor.getTypes().getFileList()) {
            file.getMessageTypeList().forEach(type -> messages.add(file.getPackage() + "." + type.getName()));
        }
        assertThat(descriptor.getCustomActionsList()).allSatisfy(action -> {
            assertThat(isSnakeCaseIdentifier(action.getCustomActionId())).as(action.getCustomActionId()).isTrue();
            assertThat(action.getDisplayName()).isNotBlank();
            assertThat(action.getDescription()).isNotBlank();
            assertThat(action.getKindsList()).as("an action runs on the connection").isEmpty();
            assertThat(ConfluenceActions.mutating(ConfluenceActions.method(action.getCustomActionId())))
                    .isEqualTo(action.getMutating());
            assertThat(messages).contains(action.getRequestType(), action.getResponseType());
        });
        CustomAction getPage = descriptor.getCustomActionsList().stream()
                .filter(action -> action.getCustomActionId().equals("get_page")).findFirst().orElseThrow();
        assertThat(getPage.getMutating()).isFalse();
        assertThat(descriptor.getCustomActionsList().stream().filter(CustomAction::getMutating)).hasSize(90)
                .anyMatch(action -> action.getCustomActionId().equals("create_page"));
        assertThat(getPage.getDisplayName()).isEqualTo("Get page");
        assertThat(getPage.getRequestType()).isEqualTo("ai.pipestream.confluence.v1.GetPageRequest");
        assertThat(getPage.getResponseType()).isEqualTo("ai.pipestream.confluence.v1.GetPageResponse");
    }

    // ======================================================================
    // RUNNING AN ACTION
    // ======================================================================

    @Test
    void aUnaryActionAnswersTheRpcsResponseAsOneResult() throws Exception {
        List<InvokeActionResponse> frames = invoke("get_page", GetPageRequest.newBuilder().setId("200").build());

        assertThat(frames).hasSize(1);
        GetPageResponse response = frames.getFirst().getResult().unpack(GetPageResponse.class);
        assertThat(response.getPage().getId()).isEqualTo("200");
        assertThat(response.getPage().getTitle()).isEqualTo("Design Doc");
        assertThat(fake.lastTo(V2 + "pages/200").authorization()).startsWith("Basic ");
    }

    @Test
    void aStreamingActionAnswersOneResultForEachResponse() throws Exception {
        List<InvokeActionResponse> frames = invoke("list_pages", ListPagesRequest.newBuilder().setSpaceId("100")
                .build());

        assertThat(frames).hasSize(2).allSatisfy(frame -> assertThat(frame.hasResult()).isTrue());
        assertThat(frames.getFirst().getResult().unpack(ListPagesResponse.class).getPage().getId())
                .isEqualTo("200");
    }

    @Test
    void theCallsOfAStubAnswerTheSameThroughTheirActions() throws Exception {
        ConfluenceConnectorConfig config = ConfluenceConnectorConfig.builder().baseUrl(fake.baseUrl())
                .email("bot@pipestream.ai").apiToken("token-123").build();
        String name = InProcessServerBuilder.generateName();
        Server server = InProcessServerBuilder.forName(name).executor(Executors.newVirtualThreadPerTaskExecutor())
                .addService(ConfluenceGrpcService.builder()
                        .defaultConnection(config, new ConfluenceClient(config))
                        .build())
                .build().start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).build();
        ActionShadow shadow = new ActionShadow();
        try {
            ConfluenceServiceGrpc.ConfluenceServiceBlockingStub stub = ConfluenceServiceGrpc
                    .newBlockingStub(ClientInterceptors.intercept(channel, shadow));
            stub.getPage(GetPageRequest.newBuilder().setId("200").build());
            stub.getSpace(GetSpaceRequest.newBuilder().setId("100").build());
            stub.listPages(ListPagesRequest.newBuilder().setSpaceId("100").build()).forEachRemaining(page -> { });
            // A caller that stops after the first page.
            Context.CancellableContext context = Context.current().withCancellation();
            context.run(() -> stub.listPages(ListPagesRequest.newBuilder().setSpaceId("100").build()).next());
            context.cancel(null);
            assertThat(code(() -> stub.getPage(GetPageRequest.newBuilder().setId("999").build())))
                    .isEqualTo(Status.Code.NOT_FOUND);
            // A 401 is the rpc's PERMISSION_DENIED and the action's UNAUTHENTICATED.
            fake.stub(V2 + "pages/401", new FakeConfluenceServer.Stub(401, "{\"message\":\"no\"}", Map.of()));
            assertThat(code(() -> stub.getPage(GetPageRequest.newBuilder().setId("401").build())))
                    .isEqualTo(Status.Code.PERMISSION_DENIED);
            // A 401 for a scope the token lacks is PERMISSION_DENIED for both.
            fake.stub(V2 + "blogposts/402", new FakeConfluenceServer.Stub(401,
                    "{\"code\":401,\"message\":\"Unauthorized; scope does not match\"}", Map.of()));
            assertThat(code(() -> stub.getBlogPost(GetBlogPostRequest.newBuilder().setId("402").build())))
                    .isEqualTo(Status.Code.PERMISSION_DENIED);
            // The connection names no Forge app: the action is refused, the rpc asks Confluence.
            fake.stub(V2 + "app/properties", new FakeConfluenceServer.Stub(401, "{\"message\":\"no\"}", Map.of()));
            assertThat(code(() -> stub.listAppProperties(ListAppPropertiesRequest.getDefaultInstance())
                    .forEachRemaining(property -> { }))).isEqualTo(Status.Code.PERMISSION_DENIED);
            // Not an action: a write is not made again.
            fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(
                    ConfluenceFixtures.pageJson("900", "100", "New", EngSite.T2.toString())));
            stub.createPage(CreatePageRequest.newBuilder().setSpaceId("100").setTitle("New").build());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (shadow.calls().size() < 9 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            fake.clearRequests();

            Map<String, String> outcomes = shadow.replay(platform.connector(), platform.context(connectionId),
                    Map.of("list_app_properties", Status.Code.FAILED_PRECONDITION));

            assertThat(outcomes).containsOnlyKeys("get_page", "get_space", "list_pages", "get_blog_post",
                    "list_app_properties");
            assertThat(outcomes).containsEntry("list_app_properties", "REFUSED_FAILED_PRECONDITION");
            assertThat(outcomes.values()).allMatch(ActionShadow::passed);
            outcomes.remove("list_app_properties");
            assertThat(outcomes.values()).containsOnly(ActionShadow.OK);
            assertThat(ActionShadow.passed("STATUS_UNAUTHENTICATED_NOT_PERMISSION_DENIED")).isFalse();
            assertThat(fake.requests()).extracting(FakeConfluenceServer.RecordedRequest::method)
                    .containsOnly("GET");
        } finally {
            channel.shutdownNow();
            server.shutdownNow();
        }
    }

    @Test
    void everyDeclaredActionReachesTheHandlerOfItsRpc() {
        for (CustomAction action : actions()) {
            MethodDescriptor<?, ?> method = ConfluenceActions.method(action.getCustomActionId());
            Message empty = (Message) ((MethodDescriptor.PrototypeMarshaller<?>) method.getRequestMarshaller())
                    .getMessagePrototype();
            Status.Code code = code(() -> invoke(action.getCustomActionId(), empty));
            assertThat(code).as("%s with an empty request", action.getCustomActionId())
                    .isNotIn(Status.Code.UNIMPLEMENTED, Status.Code.UNKNOWN);
        }
    }

    // ======================================================================
    // ACTIONS THAT CHANGE CONFLUENCE
    // ======================================================================

    @Test
    void anActionThatCreatesAPageAnswersItsResultAndAReceiptWithTheRevisionTheNextReadSends() throws Exception {
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(
                ConfluenceFixtures.pageJson("900", "100", "Runbook", EngSite.T2.toString())));
        fake.stub(V2 + "pages/900", ConfluenceFixtures.pageJson("900", "100", "Runbook", EngSite.T2.toString()));

        List<InvokeActionResponse> frames = invoke("create_page",
                CreatePageRequest.newBuilder().setSpaceId("100").setTitle("Runbook").build());

        assertThat(frames).hasSize(2);
        assertThat(frames.get(0).getResult().unpack(CreatePageResponse.class).getPage().getId()).isEqualTo("900");
        WriteReceipt receipt = frames.get(1).getReceipt();
        assertThat(receipt.getEntity()).isEqualTo(ref("page", "900"));
        assertThat(receipt.getRevisionId()).hasSize(64).isEqualTo(fetch("page", "900").getRevisionId());
        assertThat(receipt.getWebUrl()).isEqualTo(fake.baseUrl() + "/spaces/ENG/pages/900/Runbook");
        assertThat(receipt.hasWrittenAt()).isTrue();
        assertThat(receipt.getReplayed()).isFalse();
        assertThat(receipt.getWarningsList()).isEmpty();
        assertThat(fake.requestsTo(V2 + "pages")).filteredOn(request -> request.method().equals("POST")).hasSize(1);
    }

    @Test
    void anActionThatChangesAnEntityNamedByItsRequestSendsThatEntitysReceipt() throws Exception {
        fake.stub("PUT", V2 + "pages/200/title", FakeConfluenceServer.Stub.json(
                ConfluenceFixtures.pageJson("200", "100", "Design Doc", EngSite.T2.toString())));

        List<InvokeActionResponse> frames = invoke("update_page_title",
                UpdatePageTitleRequest.newBuilder().setId("200").setTitle("Design Doc").build());

        assertThat(frames).hasSize(2);
        assertThat(frames.get(0).hasResult()).isTrue();
        assertThat(frames.get(1).getReceipt().getEntity()).isEqualTo(ref("page", "200"));
        assertThat(frames.get(1).getReceipt().getRevisionId()).isEqualTo(fetch("page", "200").getRevisionId());
    }

    @Test
    void anInlineCommentOnASelectionAlsoSendsTheReceiptOfThePageItsMarkerGoesInto() throws Exception {
        fake.stub("POST", V2 + "inline-comments",
                FakeConfluenceServer.Stub.json(ConfluenceFixtures.inlineCommentJson("c8", "200")));
        fake.stub(V2 + "inline-comments/c8", ConfluenceFixtures.inlineCommentJson("c8", "200"));

        List<InvokeActionResponse> frames = invoke("create_inline_comment", CreateInlineCommentRequest.newBuilder()
                .setPageId("200").setSelection(InlineCommentSelection.newBuilder().setTextSelection("pool")
                        .setTextSelectionMatchCount(1)).build());

        assertThat(frames).hasSize(3);
        assertThat(frames.get(0).hasResult()).isTrue();
        assertThat(frames.get(1).getReceipt().getEntity()).isEqualTo(ref("comment", "c8"));
        assertThat(frames.get(2).getReceipt().getEntity()).isEqualTo(ref("page", "200"));
        assertThat(frames.get(2).getReceipt().getRevisionId()).isEqualTo(fetch("page", "200").getRevisionId());

        // A reply marks nothing in the page.
        List<InvokeActionResponse> reply = invoke("create_inline_comment",
                CreateInlineCommentRequest.newBuilder().setParentCommentId("c2").build());
        assertThat(reply).hasSize(2);
        assertThat(reply.get(1).getReceipt().getEntity()).isEqualTo(ref("comment", "c8"));
    }

    @Test
    void anActionThatNamesAContentItemByIdAloneSendsTheReceiptOfTheKindConfluenceAnswers() throws Exception {
        fake.stub("POST", V2 + "content/convert-ids-to-types",
                FakeConfluenceServer.Stub.json("{\"results\":{\"200\":\"page\",\"77\":\"forge:app:note\"}}"));
        fake.stub("PUT", "/wiki/rest/api/content/200/state", FakeConfluenceServer.Stub.json(
                "{\"contentState\":{\"id\":5,\"name\":\"In review\",\"color\":\"#ffc400\"}}"));

        List<InvokeActionResponse> frames = invoke("set_content_state", SetContentStateRequest.newBuilder()
                .setContentId("200").setTarget(ContentStateTarget.CONTENT_STATE_TARGET_CURRENT).setNewState(ContentStateInput.newBuilder().setName("In review")
                        .setColor("#ffc400")).build());

        assertThat(frames).hasSize(2);
        assertThat(frames.get(0).getResult().is(SetContentStateResponse.class)).isTrue();
        assertThat(frames.get(1).getReceipt().getEntity()).isEqualTo(ref("page", "200"));
        assertThat(frames.get(1).getReceipt().getRevisionId()).isEqualTo(fetch("page", "200").getRevisionId());

        // The delete of an old version leaves the item, with another version number: a receipt with a revision.
        fake.stub("DELETE", "/wiki/rest/api/content/200/version/1", 204, "");
        List<InvokeActionResponse> pruned = invoke("delete_content_version", DeleteContentVersionRequest.newBuilder()
                .setContentId("200").setVersionNumber(1).build());
        assertThat(pruned).hasSize(2);
        assertThat(pruned.get(0).getResult().is(DeleteContentVersionResponse.class)).isTrue();
        assertThat(pruned.get(1).getReceipt().getEntity()).isEqualTo(ref("page", "200"));
        assertThat(pruned.get(1).getReceipt().getRevisionId()).isEqualTo(fetch("page", "200").getRevisionId());

        // A kind that is not read by id, and an id Confluence does not know: refused before anything is written.
        assertThat(code(() -> invoke("set_content_state", SetContentStateRequest.newBuilder().setContentId("77")
                .setStateId(5).build()))).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(code(() -> invoke("remove_content_state", RemoveContentStateRequest.newBuilder()
                .setContentId("78").build()))).isEqualTo(Status.Code.NOT_FOUND);
        assertThat(fake.requestsTo("/wiki/rest/api/content/77/state")).isEmpty();
        assertThat(fake.requestsTo("/wiki/rest/api/content/78/state")).isEmpty();
    }

    @Test
    void aLabelActionSendsTheReceiptOfEachLabelItWroteOnAPageOrBlogPost() throws Exception {
        fake.stub("POST", V2 + "content/convert-ids-to-types",
                FakeConfluenceServer.Stub.json("{\"results\":{\"200\":\"page\",\"a1\":\"attachment\"}}"));
        // Confluence answers every label of the page, the one it already had too.
        fake.stub("POST", "/wiki/rest/api/content/200/label", FakeConfluenceServer.Stub.json(
                "{\"results\":[{\"prefix\":\"global\",\"name\":\"design\",\"id\":\"l1\"},"
                        + "{\"prefix\":\"global\",\"name\":\"reviewed\",\"id\":\"l2\"}],\"size\":2}"));
        fake.stub(V2 + "pages/200/labels", ConfluenceFixtures.listJson(null, "",
                ConfluenceFixtures.labelJson("l1", "design"), ConfluenceFixtures.labelJson("l2", "reviewed")));

        List<InvokeActionResponse> added = invoke("add_labels", AddLabelsRequest.newBuilder().setContentId("200")
                .addLabels(LabelInput.newBuilder().setName("reviewed")).build());

        assertThat(added).hasSize(2);
        assertThat(added.get(0).getResult().unpack(AddLabelsResponse.class).getLabelsCount()).isEqualTo(2);
        WriteReceipt receipt = added.get(1).getReceipt();
        assertThat(receipt.getEntity()).isEqualTo(ref("label", "page:200/label/l2"));
        assertThat(receipt.getRevisionId()).isEqualTo(fetch("label", "page:200/label/l2").getRevisionId());

        // The label's id is read before the delete, which names it by its name alone.
        fake.stub("DELETE", "/wiki/rest/api/content/200/label", 204, "");
        List<InvokeActionResponse> removed = invoke("remove_label",
                RemoveLabelRequest.newBuilder().setContentId("200").setName("reviewed").build());
        assertThat(removed).hasSize(2);
        assertThat(removed.get(1).getReceipt().getEntity()).isEqualTo(ref("label", "page:200/label/l2"));
        assertThat(removed.get(1).getReceipt().getRevisionId()).isEmpty();

        // A name the page does not carry: the rpc runs and no label is named.
        assertThat(invoke("remove_label", RemoveLabelRequest.newBuilder().setContentId("200").setName("absent")
                .build())).hasSize(1);

        // A pass reads the labels of pages and blog posts only: refused before anything is written.
        assertThat(code(() -> invoke("add_labels", AddLabelsRequest.newBuilder().setContentId("a1")
                .addLabels(LabelInput.newBuilder().setName("reviewed")).build())))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(fake.requestsTo("/wiki/rest/api/content/a1/label")).isEmpty();
    }

    @Test
    void anAccessControlActionSendsTheReceiptOfEachAccessEntityItChanged() throws Exception {
        String permissions = V2 + "pages/200/permissions";
        String had = "{\"operation\":\"read\",\"principal\":{\"principalType\":\"user\",\"principalId\":\"abc\"}}";
        String granted = "{\"operation\":\"update\",\"principal\":{\"principalType\":\"group\","
                + "\"principalId\":\"g1\"}}";
        ContentRef page = ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE).setId("200").build();
        ContentPermissionPrincipal group = ContentPermissionPrincipal.newBuilder()
                .setPrincipalType(ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_GROUP)
                .setPrincipalId("g1").build();

        // A grant: the new permission and the chain that lists it; the state is as it was.
        fake.stub("POST", permissions, FakeConfluenceServer.Stub.json(ConfluenceFixtures.listJson(null, "", granted)));
        fake.when("POST", permissions,
                () -> fake.stub(permissions, ConfluenceFixtures.listJson(null, "", had, granted)));
        List<InvokeActionResponse> added = invoke("add_content_permissions", AddContentPermissionsRequest
                .newBuilder().setContent(page).addPermissions(ContentPermissionGrant.newBuilder()
                        .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_UPDATE)
                        .addPrincipals(group)).build());
        assertThat(added.getFirst().getResult().is(AddContentPermissionsResponse.class)).isTrue();
        assertThat(receipts(added)).containsExactlyInAnyOrder(
                "content_permission page:200/permission/update/group/g1", "access_chain page:200/access");
        for (InvokeActionResponse frame : added.subList(1, added.size())) {
            EntityRef written = frame.getReceipt().getEntity();
            assertThat(frame.getReceipt().getRevisionId())
                    .isEqualTo(fetch(written.getKind(), written.getNativeId()).getRevisionId());
        }

        // Another state: the state and the chain.
        fake.stub("PUT", V2 + "pages/200/restriction-state", 200, "{\"state\":\"OPEN\"}");
        fake.when("PUT", V2 + "pages/200/restriction-state",
                () -> fake.stub(V2 + "pages/200/restriction-state", "{\"state\":\"OPEN\"}"));
        assertThat(receipts(invoke("set_restriction_state", SetRestrictionStateRequest.newBuilder()
                .setContent(page).setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN).build())))
                .containsExactlyInAnyOrder("restriction_state page:200/restriction-state",
                        "access_chain page:200/access");

        // A permission removed: its receipt has no revision.
        fake.stub("DELETE", permissions, 204, "");
        fake.when("DELETE", permissions, () -> fake.stub(permissions, ConfluenceFixtures.listJson(null, "", granted)));
        List<InvokeActionResponse> removed = invoke("delete_content_permissions", DeleteContentPermissionsRequest
                .newBuilder().setContent(page)
                .setOperation(ContentPermissionOperation.CONTENT_PERMISSION_OPERATION_READ)
                .setPrincipal(ContentPermissionPrincipal.newBuilder()
                        .setPrincipalType(ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_USER)
                        .setPrincipalId("abc")).build());
        assertThat(receipts(removed)).containsExactlyInAnyOrder(
                "content_permission page:200/permission/read/user/abc", "access_chain page:200/access");
        assertThat(removed.stream().map(InvokeActionResponse::getReceipt)
                .filter(receipt -> receipt.getEntity().getKind().equals("content_permission")).findFirst()
                .orElseThrow().getRevisionId()).isEmpty();

        // A write that changes nothing sends its result alone.
        assertThat(invoke("set_restriction_state", SetRestrictionStateRequest.newBuilder().setContent(page)
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN).build())).hasSize(1);

        // A pass reads no access control of an attachment: refused before anything is written.
        assertThat(code(() -> invoke("set_restriction_state", SetRestrictionStateRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_ATTACHMENT).setId("a1"))
                .setState(ContentRestrictionState.CONTENT_RESTRICTION_STATE_OPEN).build())))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(fake.requestsTo(V2 + "attachments/a1/restriction-state")).isEmpty();
    }

    @Test
    void aSpaceAccessActionSendsTheReceiptOfEachAssignmentItChanged() throws Exception {
        String assignments = V2 + "spaces/100/role-assignments";
        String assigned = "{\"principal\":{\"principalType\":\"USER\",\"principalId\":\"acc-1\"},\"roleId\":\"r1\"}";
        fake.stub(assignments, ConfluenceFixtures.emptyListJson());
        fake.stub("POST", assignments, 200, "{\"results\":[" + assigned + "],\"_links\":{}}");
        fake.when("POST", assignments, () -> fake.stub(assignments, ConfluenceFixtures.listJson(null, "", assigned)));

        List<InvokeActionResponse> set = invoke("set_space_role_assignments", SetSpaceRoleAssignmentsRequest
                .newBuilder().setSpaceId("100").addAssignments(SpaceRoleAssignment.newBuilder().setRoleId("r1")
                        .setPrincipal(Principal.newBuilder().setPrincipalType(PrincipalType.PRINCIPAL_TYPE_USER)
                                .setPrincipalId("acc-1"))).build());

        assertThat(receipts(set)).containsExactlyInAnyOrder(
                "space_role_assignment space:100/role-assignment/r1/user/acc-1", "space_access space:100/access");
        WriteReceipt access = set.stream().map(InvokeActionResponse::getReceipt)
                .filter(receipt -> receipt.getEntity().getKind().equals("space_access")).findFirst().orElseThrow();
        assertThat(access.getRevisionId()).isEqualTo(fetch("space_access", "space:100/access").getRevisionId());

        // A space named by its key: the id is read before the rpc; the site refuses the write, so no frame.
        fake.stub("POST", "/wiki/rest/api/space/ENG/permission", 400, "{\"message\":\"no\"}");
        assertThat(code(() -> invoke("add_space_permission", AddSpacePermissionRequest.newBuilder()
                .setSpaceKey("ENG").build()))).isNotEqualTo(Status.Code.OK);
        assertThat(code(() -> invoke("add_space_permission", AddSpacePermissionRequest.newBuilder()
                .setSpaceKey("NOPE").build()))).isEqualTo(Status.Code.NOT_FOUND);
    }

    @Test
    void aGroupActionSendsTheReceiptOfTheGroupOrMemberItWrote() throws Exception {
        String group = "{\"type\":\"group\",\"name\":\"writers\",\"id\":\"g9\"}";
        String members = "/wiki/rest/api/group/g9/membersByGroupId";
        String member = "{\"accountId\":\"acc-1\",\"accountType\":\"atlassian\",\"displayName\":\"A\"}";
        fake.stub("POST", "/wiki/rest/api/group", 201, group);
        fake.stub("/wiki/rest/api/group/by-id", group);
        fake.stub(members, "{\"results\":[]}");
        fake.stub("POST", "/wiki/rest/api/group/userByGroupId", 201, "");
        fake.when("POST", "/wiki/rest/api/group/userByGroupId",
                () -> fake.stub(members, "{\"results\":[" + member + "]}"));
        fake.stub("DELETE", "/wiki/rest/api/group/userByGroupId", 204, "");
        fake.stub("DELETE", "/wiki/rest/api/group/by-id", 204, "");

        List<InvokeActionResponse> created = invoke("create_group",
                CreateGroupRequest.newBuilder().setName("writers").build());
        List<InvokeActionResponse> added = invoke("add_group_member",
                AddGroupMemberRequest.newBuilder().setGroupId("g9").setAccountId("acc-1").build());

        assertThat(receipts(created)).containsExactly("group g9");
        assertThat(created.get(1).getReceipt().getRevisionId()).isEqualTo(fetch("group", "g9").getRevisionId());
        assertThat(receipts(added)).containsExactly("group_member group:g9/member/acc-1");
        assertThat(added.get(1).getReceipt().getRevisionId())
                .isEqualTo(fetch("group_member", "group:g9/member/acc-1").getRevisionId());

        // The delete of a group names the group and each member it had, read before the rpc.
        List<InvokeActionResponse> deleted = invoke("delete_group",
                DeleteGroupRequest.newBuilder().setGroupId("g9").build());
        List<InvokeActionResponse> removed = invoke("remove_group_member",
                RemoveGroupMemberRequest.newBuilder().setGroupId("g9").setAccountId("acc-1").build());

        assertThat(receipts(deleted)).containsExactly("group g9", "group_member group:g9/member/acc-1");
        assertThat(receipts(removed)).containsExactly("group_member group:g9/member/acc-1");
        assertThat(deleted.stream().skip(1)).allSatisfy(
                frame -> assertThat(frame.getReceipt().getRevisionId()).isEmpty());
        assertThat(removed.get(1).getReceipt().getRevisionId()).isEmpty();

        // A group Confluence does not know: refused before the delete is sent.
        fake.stub("/wiki/rest/api/group/by-id", new FakeConfluenceServer.Stub(404, "{\"message\":\"no\"}", Map.of()));
        int before = fake.requests().size();
        assertThat(code(() -> invoke("delete_group", DeleteGroupRequest.newBuilder().setGroupId("g9").build())))
                .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(fake.requests().subList(before, fake.requests().size()))
                .extracting(FakeConfluenceServer.RecordedRequest::method).doesNotContain("DELETE");
    }

    @Test
    void aPropertyActionSendsTheReceiptOfThePropertyUnderItsPageOrSpace() throws Exception {
        String made = ConfluenceFixtures.propertyJson("p7", "reviewer", "\"sam\"");
        fake.stub("POST", V2 + "pages/200/properties", FakeConfluenceServer.Stub.json(made));
        fake.stub("PUT", V2 + "pages/200/properties/p7", FakeConfluenceServer.Stub.json(made));
        fake.stub("DELETE", V2 + "pages/200/properties/p7", 204, "");
        fake.stub(V2 + "pages/200/properties/p7", made);
        ContentRef page = ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_PAGE).setId("200").build();
        PropertyValue value = PropertyValue.newBuilder().setStringValue("sam").build();

        List<InvokeActionResponse> created = invoke("create_content_property", CreateContentPropertyRequest
                .newBuilder().setContent(page).setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey("reviewer").setValue(value).build());
        List<InvokeActionResponse> updated = invoke("update_content_property", UpdateContentPropertyRequest
                .newBuilder().setContent(page).setPropertyId("p7").setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey("reviewer").setValue(value)
                .setExpectedVersion(2).build());
        List<InvokeActionResponse> deleted = invoke("delete_content_property", DeleteContentPropertyRequest
                .newBuilder().setContent(page).setPropertyId("p7").build());

        EntityRef property = ref("content_property", "page:200/property/p7");
        String revision = fetch("content_property", "page:200/property/p7").getRevisionId();
        assertThat(created).hasSize(2);
        assertThat(created.get(0).getResult().unpack(CreateContentPropertyResponse.class).getProperty().getId())
                .isEqualTo("p7");
        assertThat(created.get(1).getReceipt().getEntity()).isEqualTo(property);
        assertThat(created.get(1).getReceipt().getRevisionId()).isEqualTo(revision);
        assertThat(updated.get(1).getReceipt().getEntity()).isEqualTo(property);
        assertThat(updated.get(1).getReceipt().getRevisionId()).isEqualTo(revision);
        assertThat(deleted.get(1).getReceipt().getEntity()).isEqualTo(property);
        assertThat(deleted.get(1).getReceipt().getRevisionId()).isEmpty();

        // A property of a space.
        String ofSpace = ConfluenceFixtures.spacePropertyJson("sp7", "owner", "\"docs\"");
        fake.stub("POST", V2 + "spaces/100/properties", FakeConfluenceServer.Stub.json(ofSpace));
        fake.stub("DELETE", V2 + "spaces/100/properties/sp7", 204, "");
        fake.stub(V2 + "spaces/100/properties/sp7", ofSpace);
        List<InvokeActionResponse> onSpace = invoke("create_space_property", CreateSpacePropertyRequest.newBuilder()
                .setSpaceId("100").setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey("owner").setValue(PropertyValue.newBuilder().setStringValue("docs"))
                .build());
        assertThat(onSpace.get(1).getReceipt().getEntity())
                .isEqualTo(ref("space_property", "space:100/property/sp7"));
        assertThat(onSpace.get(1).getReceipt().getRevisionId())
                .isEqualTo(fetch("space_property", "space:100/property/sp7").getRevisionId());
        List<InvokeActionResponse> offSpace = invoke("delete_space_property",
                DeleteSpacePropertyRequest.newBuilder().setSpaceId("100").setPropertyId("sp7").build());
        assertThat(offSpace.get(1).getReceipt().getEntity())
                .isEqualTo(ref("space_property", "space:100/property/sp7"));
        assertThat(offSpace.get(1).getReceipt().getRevisionId()).isEmpty();

        // A pass reads the properties of pages and blog posts only: refused before anything is written.
        assertThat(code(() -> invoke("create_content_property", CreateContentPropertyRequest.newBuilder()
                .setContent(ContentRef.newBuilder().setType(ContentType.CONTENT_TYPE_ATTACHMENT).setId("a1"))
                .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey("reviewer").setValue(value).build()))).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(fake.requestsTo(V2 + "attachments/a1/properties")).isEmpty();
    }

    @Test
    void anActionThatDeletesSendsAReceiptWithNoRevision() throws Exception {
        fake.stub("DELETE", V2 + "pages/200", 204, "");

        List<InvokeActionResponse> frames = invoke("delete_page", DeletePageRequest.newBuilder().setId("200").build());

        assertThat(frames).hasSize(2);
        assertThat(frames.get(0).getResult().is(DeletePageResponse.class)).isTrue();
        WriteReceipt receipt = frames.get(1).getReceipt();
        assertThat(receipt.getEntity()).isEqualTo(ref("page", "200"));
        assertThat(receipt.getRevisionId()).isEmpty();
        assertThat(receipt.getReceipt()).isEqualTo("DeletePage deleted page 200");
        // Nothing is read back after a delete: the page is not read, and what is under it is listed once.
        assertThat(fake.requestsTo(V2 + "pages/200")).extracting(FakeConfluenceServer.RecordedRequest::method)
                .containsExactly("DELETE");
        assertThat(fake.requestsTo(V2 + "pages/200/descendants")).hasSize(1);
    }

    @Test
    void aDeleteOfAPageSendsTheReceiptOfEachItemItMovesOrDeletesUnderThePage() throws Exception {
        String moved = ConfluenceFixtures.pageJson("201", "100", "Child", EngSite.T2.toString());
        fake.stub(V2 + "pages/200/descendants", ConfluenceFixtures.listJson(null, "", descendant("201", "200", 1),
                descendant("202", "201", 2), descendant("204", "200", 1), descendant("205", "204", 2),
                descendant("206", "200", 1)));
        fake.stub("DELETE", V2 + "pages/200", 204, "");
        // Confluence moves one page up, takes one with the page under it, and leaves one where it was.
        fake.stub(V2 + "pages/201", moved.replace("\"parentId\": null", "\"parentId\": \"150\""));
        fake.stub(V2 + "pages/204", moved.replace("\"id\": \"201\"", "\"id\": \"204\"")
                .replace("\"status\": \"current\"", "\"status\": \"trashed\""));
        fake.stub(V2 + "pages/205", new FakeConfluenceServer.Stub(404, "{\"message\":\"gone\"}", Map.of()));
        fake.stub(V2 + "pages/206", moved.replace("\"id\": \"201\"", "\"id\": \"206\"")
                .replace("\"parentId\": null", "\"parentId\": \"200\""));

        List<InvokeActionResponse> frames = invoke("delete_page", DeletePageRequest.newBuilder().setId("200").build());

        assertThat(receipts(frames)).containsExactly("page 200", "page 201", "page 204", "page 205");
        assertThat(frames.get(1).getReceipt().getRevisionId()).isEmpty();
        assertThat(frames.get(2).getReceipt().getRevisionId()).isEqualTo(fetch("page", "201").getRevisionId());
        assertThat(frames.get(3).getReceipt().getRevisionId()).isEmpty();
        assertThat(frames.get(4).getReceipt().getRevisionId()).isEmpty();
        // What is under a page that is still there stays under it and is not read.
        assertThat(fake.requestsTo(V2 + "pages/202")).isEmpty();
        // The page Confluence still serves under the deleted page is read again, for a few seconds.
        assertThat(fake.requestsTo(V2 + "pages/206")).hasSize(4);
    }

    @Test
    void aDeleteOfADraftOrOfAPageInTheTrashReadsNothingUnderIt() throws Exception {
        fake.stub("DELETE", V2 + "pages/200", 204, "");

        List<InvokeActionResponse> purged = invoke("delete_page",
                DeletePageRequest.newBuilder().setId("200").setPurge(true).build());
        List<InvokeActionResponse> draft = invoke("delete_page",
                DeletePageRequest.newBuilder().setId("200").setDraft(true).build());

        assertThat(receipts(purged)).containsExactly("page 200");
        assertThat(receipts(draft)).containsExactly("page 200");
        assertThat(fake.requestsTo(V2 + "pages/200/descendants")).isEmpty();
    }

    @Test
    void aDeleteOfAFolderSendsTheReceiptOfWhatWasUnderIt() throws Exception {
        fake.stub(V2 + "folders/700/descendants", ConfluenceFixtures.listJson(null, "", descendant("201", "700", 1),
                "{\"id\":\"710\",\"type\":\"whiteboard\",\"status\":\"current\",\"parentId\":\"700\",\"depth\":1}"));
        fake.stub("DELETE", V2 + "folders/700", 204, "");
        fake.stub(V2 + "pages/201", ConfluenceFixtures.pageJson("201", "100", "Child", EngSite.T2.toString()));
        fake.stub(V2 + "whiteboards/710", new FakeConfluenceServer.Stub(404, "{\"message\":\"gone\"}", Map.of()));

        List<InvokeActionResponse> frames = invoke("delete_folder",
                DeleteFolderRequest.newBuilder().setId("700").build());

        assertThat(receipts(frames)).containsExactly("folder 700", "page 201", "whiteboard 710");
        assertThat(frames.get(2).getReceipt().getRevisionId()).isEqualTo(fetch("page", "201").getRevisionId());
        assertThat(frames.get(3).getReceipt().getRevisionId()).isEmpty();
    }

    @Test
    void anActionThatWritesNoEntitySendsItsResultAlone() throws Exception {
        fake.stub("DELETE", "/wiki/rest/api/template/9001", 204, "");

        List<InvokeActionResponse> frames = invoke("delete_content_template",
                DeleteContentTemplateRequest.newBuilder().setTemplateId("9001").build());

        assertThat(frames).hasSize(1);
        assertThat(frames.getFirst().getResult().is(DeleteContentTemplateResponse.class)).isTrue();
    }

    @Test
    void aTaskUpdateSendsTheReceiptOfThePageTheTaskIsOn() throws Exception {
        fake.stub("PUT", V2 + "tasks/t1", FakeConfluenceServer.Stub.json(
                "{\"id\":\"t1\",\"localId\":\"1\",\"spaceId\":\"100\",\"pageId\":\"200\",\"status\":\"complete\"}"));

        List<InvokeActionResponse> frames = invoke("update_task", UpdateTaskRequest.newBuilder().setId("t1")
                .setStatus(TaskStatus.TASK_STATUS_COMPLETE).build());

        assertThat(frames.getFirst().getResult().unpack(UpdateTaskResponse.class).getTask().getId()).isEqualTo("t1");
        assertThat(receipts(frames)).containsExactly("page 200");
        assertThat(frames.get(1).getReceipt().getRevisionId()).isEqualTo(fetch("page", "200").getRevisionId());
    }

    @Test
    void aSpaceRoleOrCustomContentWriteSendsItsResultAlone() throws Exception {
        fake.stub("DELETE", V2 + "custom-content/c1", 204, "");
        fake.stub("DELETE", V2 + "space-roles/r9", FakeConfluenceServer.Stub.json("{\"taskId\":\"task-1\"}"));

        List<InvokeActionResponse> content = invoke("delete_custom_content",
                DeleteCustomContentRequest.newBuilder().setId("c1").build());
        List<InvokeActionResponse> role = invoke("delete_space_role",
                DeleteSpaceRoleRequest.newBuilder().setId("r9").build());

        assertThat(content).hasSize(1);
        assertThat(content.getFirst().getResult().is(DeleteCustomContentResponse.class)).isTrue();
        assertThat(role).hasSize(1);
        assertThat(role.getFirst().getResult().unpack(DeleteSpaceRoleResponse.class).getTaskId()).isEqualTo("task-1");

        // The refresh of the site's permission combinations: its task's id, and no wait for the task.
        fake.stub("POST", V2 + "space-permissions/transition/combinations", 202,
                "{\"taskId\":\"tt3\",\"status\":\"IN_PROGRESS\"}");
        List<InvokeActionResponse> generated = invoke("generate_space_permission_transition_combinations",
                GenerateSpacePermissionTransitionCombinationsRequest.getDefaultInstance());
        assertThat(generated).hasSize(1);
        assertThat(generated.getFirst().getResult().unpack(GenerateSpacePermissionTransitionCombinationsResponse.class)
                .getTask().getTaskId()).isEqualTo("tt3");
        assertThat(fake.requestsTo(V2 + "space-permissions/transition/tasks/tt3")).isEmpty();
    }

    @Test
    void aPageTreeDeleteWaitsForItsTaskAndSendsTheReceiptOfEachItemOfTheTree() throws Exception {
        String tree = V2 + "pages/300/descendants";
        String task = "/wiki/rest/api/longtask/t1";
        fake.stub(V2 + "pages/300", ConfluenceFixtures.pageJson("300", "100", "Tree", EngSite.T2.toString()));
        fake.stub(tree, ConfluenceFixtures.listJson(null, "", descendant("301", "300", 1),
                descendant("303", "300", 1)));
        fake.stub("DELETE", "/wiki/rest/api/content/300/pageTree", 202, "{\"id\":\"t1\"}");
        // The task is still running at its first read and has ended at the second.
        fake.stub(task, "{\"id\":\"t1\",\"finished\":false,\"percentageComplete\":40}");
        AtomicInteger reads = new AtomicInteger();
        fake.when("GET", task, () -> {
            if (reads.incrementAndGet() == 2) {
                fake.stub(task, "{\"id\":\"t1\",\"finished\":true,\"successful\":true}");
            }
        });
        // The delete takes the root and one page; the other page is left under another parent.
        fake.when("DELETE", "/wiki/rest/api/content/300/pageTree", () -> {
            fake.stub(V2 + "pages/300", new FakeConfluenceServer.Stub(404, "{\"message\":\"gone\"}", Map.of()));
            fake.stub(V2 + "pages/301", ConfluenceFixtures.pageJson("301", "100", "Leaf", EngSite.T2.toString())
                    .replace("\"status\": \"current\"", "\"status\": \"trashed\""));
            fake.stub(V2 + "pages/303", ConfluenceFixtures.pageJson("303", "100", "Kept", EngSite.T2.toString()));
        });

        List<InvokeActionResponse> frames = invoke("delete_page_tree",
                DeletePageTreeRequest.newBuilder().setPageId("300").build());

        assertThat(frames.getFirst().getResult().unpack(DeletePageTreeResponse.class).getTaskId()).isEqualTo("t1");
        assertThat(receipts(frames)).containsExactly("page 300", "page 301", "page 303");
        assertThat(frames.get(1).getReceipt().getRevisionId()).isEmpty();
        assertThat(frames.get(2).getReceipt().getRevisionId()).isEmpty();
        assertThat(frames.get(3).getReceipt().getRevisionId()).isEqualTo(fetch("page", "303").getRevisionId());
        assertThat(fake.requestsTo(task)).hasSize(2);

        // A page Confluence does not know: refused before the delete is sent.
        int before = fake.requests().size();
        assertThat(code(() -> invoke("delete_page_tree", DeletePageTreeRequest.newBuilder().setPageId("300").build())))
                .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(fake.requests().subList(before, fake.requests().size()))
                .extracting(FakeConfluenceServer.RecordedRequest::method).doesNotContain("DELETE");
    }

    @Test
    void anArchiveSendsTheReceiptOfEachPageItNamesAndOfWhatChangedUnderThem() throws Exception {
        String archived = ConfluenceFixtures.pageJson("200", "100", "Design Doc", EngSite.T2.toString())
                .replace("\"status\": \"current\"", "\"status\": \"archived\"");
        String under = ConfluenceFixtures.pageJson("201", "100", "Child", EngSite.T2.toString())
                .replace("\"parentId\": null", "\"parentId\": \"200\"");
        fake.stub(V2 + "pages/200/descendants", ConfluenceFixtures.listJson(null, "", descendant("201", "200", 1),
                descendant("202", "200", 1)));
        fake.stub(V2 + "pages/201", under);
        fake.stub(V2 + "pages/202", under.replace("\"id\": \"201\"", "\"id\": \"202\""));
        fake.stub("POST", "/wiki/rest/api/content/archive", 202, "{\"id\":\"t2\"}");
        fake.stub("/wiki/rest/api/longtask/t2", "{\"id\":\"t2\",\"finished\":true,\"successful\":true}");
        // The archive takes the named page; one page under it moves up, the other stays where it was.
        fake.when("POST", "/wiki/rest/api/content/archive", () -> {
            fake.stub(V2 + "pages/200", archived);
            fake.stub(V2 + "pages/202", ConfluenceFixtures.pageJson("202", "100", "Child", EngSite.T2.toString()));
        });

        List<InvokeActionResponse> frames = invoke("archive_pages",
                ArchivePagesRequest.newBuilder().addPageIds("200").build());

        assertThat(receipts(frames)).containsExactly("page 200", "page 202");
        assertThat(frames.get(1).getReceipt().getRevisionId()).isEqualTo(fetch("page", "200").getRevisionId());
        assertThat(frames.get(2).getReceipt().getRevisionId()).isEqualTo(fetch("page", "202").getRevisionId());
    }

    @Test
    void aCopyOfAPageTreeSendsTheReceiptOfEachCopyUnderItsDestination() throws Exception {
        String tree = V2 + "pages/400/descendants";
        fake.stub(V2 + "pages/400", ConfluenceFixtures.pageJson("400", "100", "Target", EngSite.T2.toString()));
        fake.stub(tree, ConfluenceFixtures.listJson(null, "", descendant("401", "400", 1)));
        fake.stub("POST", "/wiki/rest/api/content/200/pagehierarchy/copy", 202, "{\"id\":\"t3\"}");
        fake.stub("/wiki/rest/api/longtask/t3", "{\"id\":\"t3\",\"finished\":true,\"successful\":true,"
                + "\"additionalDetails\":{\"destinationId\":\"400\",\"totalPageNeedToCopy\":2}}");
        fake.when("POST", "/wiki/rest/api/content/200/pagehierarchy/copy", () -> {
            fake.stub(tree, ConfluenceFixtures.listJson(null, "", descendant("401", "400", 1),
                    descendant("402", "400", 1), descendant("403", "402", 2)));
            fake.stub(V2 + "pages/402", ConfluenceFixtures.pageJson("402", "100", "Copy", EngSite.T2.toString()));
            fake.stub(V2 + "pages/403", ConfluenceFixtures.pageJson("403", "100", "Copy leaf", EngSite.T2.toString()));
        });

        List<InvokeActionResponse> frames = invoke("copy_page_hierarchy",
                CopyPageHierarchyRequest.newBuilder().setId("200").setDestinationPageId("400").build());

        assertThat(frames.getFirst().getResult().unpack(CopyPageHierarchyResponse.class).getTaskId())
                .isEqualTo("t3");
        assertThat(receipts(frames)).containsExactly("page 402", "page 403");
        assertThat(frames.get(1).getReceipt().getRevisionId()).isEqualTo(fetch("page", "402").getRevisionId());
        assertThat(frames.get(2).getReceipt().getRevisionId()).isEqualTo(fetch("page", "403").getRevisionId());
    }

    @Test
    void aSpaceDeleteWaitsForItsTaskAndSendsTheReceiptOfTheSpace() throws Exception {
        fake.stub("DELETE", "/wiki/rest/api/space/ENG", 202, "{\"id\":\"t4\"}");
        fake.stub("/wiki/rest/api/longtask/t4", "{\"id\":\"t4\",\"finished\":true,\"successful\":true}");

        List<InvokeActionResponse> frames = invoke("delete_space", DeleteSpaceRequest.newBuilder().setKey("ENG").build());

        assertThat(receipts(frames)).containsExactly("space 100");
        assertThat(frames.get(1).getReceipt().getRevisionId()).isEmpty();

        // A task that ended with errors: no frame, and the status names the task.
        fake.stub("/wiki/rest/api/longtask/t4", "{\"id\":\"t4\",\"finished\":true,\"successful\":false,"
                + "\"errors\":[{\"translation\":\"no permission\"}]}");
        try {
            invoke("delete_space", DeleteSpaceRequest.newBuilder().setKey("ENG").build());
            Assertions.fail("the action answered frames");
        } catch (StatusRuntimeException e) {
            assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.ABORTED);
            assertThat(e.getStatus().getDescription()).contains("task t4", "no permission");
        }
    }

    @Test
    void aTaskThatHasNotEndedInTimeEndsTheActionWithDeadlineExceeded() throws Exception {
        fake.stub("/wiki/rest/api/longtask/t5", "{\"id\":\"t5\",\"finished\":false,\"percentageComplete\":10}");
        try (ConfluenceClient client = new ConfluenceClient(fake.baseUrl(), "bot@pipestream.ai", "token-123",
                ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO))) {
            ConfluenceTreeAction action = new ConfluenceTreeAction(client, 250, TaskPoller.of(ConfluenceLimits.DEFAULTS.withActionTaskWait(Duration.ZERO)));
            ConfluenceTreeAction.Before before = new ConfluenceTreeAction.Before(List.of(), Map.of(), "100");

            assertThat(code(() -> {
                try {
                    action.after("DeleteSpace", DeleteSpaceRequest.newBuilder().setKey("ENG").build(),
                            Any.pack(DeleteSpaceResponse.newBuilder().setTaskId("t5").build()), before);
                } catch (IOException | InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            })).isEqualTo(Status.Code.DEADLINE_EXCEEDED);
            assertThat(fake.requestsTo("/wiki/rest/api/longtask/t5")).hasSize(1);
        }
    }

    @Test
    void aBulkRoleAssignmentWaitsForItsTaskAndSendsTheReceiptOfEachAssignmentItChangedInTheSelectedSpaces()
            throws Exception {
        String assignments = V2 + "spaces/100/role-assignments";
        String assigned = "{\"principal\":{\"principalType\":\"USER\",\"principalId\":\"acc-1\"},\"roleId\":\"r1\"}";
        String task = V2 + "space-permissions/transition/tasks/tt1";
        spaces.add(new String[] {"101", "OPS", "Operations"});
        fake.stub(V2 + "spaces/101", ConfluenceFixtures.spaceJson("101", "OPS", "Operations"));
        fake.stub(assignments, ConfluenceFixtures.emptyListJson());
        fake.stub("POST", V2 + "space-permissions/transition/role-assignments", 202,
                "{\"taskId\":\"tt1\",\"status\":\"IN_PROGRESS\"}");
        // The task is still running at its first read; at the second it has ended and the space has the role.
        fake.stub(task, "{\"taskId\":\"tt1\",\"status\":\"IN_PROGRESS\"}");
        AtomicInteger reads = new AtomicInteger();
        fake.when("GET", task, () -> {
            if (reads.incrementAndGet() == 2) {
                fake.stub(task, "{\"taskId\":\"tt1\",\"status\":\"COMPLETED\"}");
                fake.stub(assignments, ConfluenceFixtures.listJson(null, "", assigned));
            }
        });
        BulkAssignSpaceRolesRequest.Builder request = BulkAssignSpaceRolesRequest.newBuilder()
                .addAssignments(BulkTransitionRoleAssignment.newBuilder().setPermissionCombinationId("pc1")
                        .addPrincipalTypeAssignments(BulkTransitionPrincipalTypeAssignment.newBuilder()
                                .setPrincipalType(BulkTransitionPrincipalType.BULK_TRANSITION_PRINCIPAL_TYPE_USER)
                                .setRoleId("r1")));

        List<InvokeActionResponse> frames = invoke("bulk_assign_space_roles", request.setSpaceSelection(
                BulkTransitionSpaceSelection.newBuilder()
                        .setSpaceType(BulkTransitionSpaceType.BULK_TRANSITION_SPACE_TYPE_SPECIFIC)
                        .addSelectedSpaces(BulkTransitionSpaceTarget.newBuilder().setKey("ENG"))).build());

        assertThat(frames.getFirst().getResult().unpack(BulkAssignSpaceRolesResponse.class).getTask().getTaskId())
                .isEqualTo("tt1");
        assertThat(receipts(frames)).containsExactlyInAnyOrder(
                "space_role_assignment space:100/role-assignment/r1/user/acc-1", "space_access space:100/access");
        WriteReceipt access = frames.stream().filter(InvokeActionResponse::hasReceipt)
                .map(InvokeActionResponse::getReceipt)
                .filter(receipt -> receipt.getEntity().getKind().equals("space_access")).findFirst().orElseThrow();
        assertThat(access.getRevisionId()).isEqualTo(fetch("space_access", "space:100/access").getRevisionId());
        assertThat(fake.requestsTo(task)).hasSize(2);
        // The space the request did not select is not read.
        assertThat(fake.requestsTo(V2 + "spaces/101/role-assignments")).isEmpty();

        // Every space but the one that changed: the task is waited for and the result is sent alone.
        List<InvokeActionResponse> others = invoke("bulk_assign_space_roles", request.setSpaceSelection(
                BulkTransitionSpaceSelection.newBuilder()
                        .setSpaceType(BulkTransitionSpaceType.BULK_TRANSITION_SPACE_TYPE_ALL_EXCEPT_SPECIFIC)
                        .addSelectedSpaces(BulkTransitionSpaceTarget.newBuilder().setId("100"))).build());
        assertThat(others).hasSize(1);
        assertThat(fake.requestsTo(task)).hasSize(3);
        assertThat(fake.requestsTo(V2 + "spaces/101/role-assignments")).isNotEmpty();
    }

    @Test
    void aBulkAccessRemovalThatFailsOrDoesNotEndInTimeSendsNoFrame() throws Exception {
        String task = V2 + "space-permissions/transition/tasks/tt2";
        fake.stub("POST", V2 + "space-permissions/transition/access-removals", 202,
                "{\"taskId\":\"tt2\",\"status\":\"IN_PROGRESS\"}");
        fake.stub(task, "{\"taskId\":\"tt2\",\"status\":\"FAILED\",\"errorMessage\":\"no\"}");
        BulkRemoveSpaceAccessRequest request = BulkRemoveSpaceAccessRequest.newBuilder()
                .addPermissionCombinationIds("pc1").setSpaceSelection(BulkTransitionSpaceSelection.newBuilder()
                        .setSpaceType(BulkTransitionSpaceType.BULK_TRANSITION_SPACE_TYPE_ALL)).build();

        assertThat(code(() -> invoke("bulk_remove_space_access", request))).isEqualTo(Status.Code.ABORTED);

        fake.stub(task, "{\"taskId\":\"tt2\",\"status\":\"IN_PROGRESS\"}");
        try (ConfluenceClient client = new ConfluenceClient(fake.baseUrl(), "bot@pipestream.ai", "token-123",
                ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO))) {
            ConfluenceTransition wait = new ConfluenceTransition(client, new ConfluenceMapper(fake.baseUrl()),
                    TaskPoller.of(ConfluenceLimits.DEFAULTS.withActionTaskWait(Duration.ZERO)));
            int before = fake.requestsTo(task).size();
            assertThat(code(() -> {
                try {
                    wait.await("BulkRemoveSpaceAccess", request, Any.pack(BulkRemoveSpaceAccessResponse.newBuilder()
                            .setTask(BulkTransitionTask.newBuilder().setTaskId("tt2")).build()));
                } catch (IOException | InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            })).isEqualTo(Status.Code.DEADLINE_EXCEEDED);
            assertThat(fake.requestsTo(task)).hasSize(before + 1);
        }
    }

    @Test
    void theTreeUnderAPageIsReadBelowTheDeepestLevelOneReadLists() throws Exception {
        fake.stub(V2 + "pages/300", ConfluenceFixtures.pageJson("300", "100", "Tree", EngSite.T2.toString()));
        fake.stub(V2 + "pages/300/descendants", ConfluenceFixtures.listJson(null, "", descendant("301", "300", 1),
                descendant("310", "309", 10),
                "{\"id\":\"320\",\"type\":\"embed\",\"status\":\"current\",\"parentId\":\"301\",\"depth\":2}",
                "{\"id\":\"330\",\"type\":\"slide\",\"status\":\"current\",\"parentId\":\"301\",\"depth\":2}"));
        fake.stub(V2 + "pages/310/descendants", ConfluenceFixtures.listJson(null, "", descendant("311", "310", 1)));
        try (ConfluenceClient client = new ConfluenceClient(fake.baseUrl(), "bot@pipestream.ai", "token-123",
                ConfluenceLimits.DEFAULTS.withRequestGap(Duration.ZERO))) {
            ConfluenceTreeAction.Before before = new ConfluenceTreeAction(client, 250, TaskPoller.of(ConfluenceLimits.DEFAULTS.withActionTaskWait(Duration.ZERO)))
                    .before(DeletePageTreeRequest.newBuilder().setPageId("300").build(), null);

            assertThat(before.roots()).extracting(ConfluenceTreeAction.Node::id).containsExactly("300");
            // A Smart Link is listed as an embed; a type the connector has no kind for is left out.
            assertThat(before.below().values()).extracting(node -> node.kind() + " " + node.id())
                    .containsExactly("page 301", "page 310", "smart_link 320", "page 311");
            assertThat(fake.lastTo(V2 + "pages/300/descendants").params()).containsEntry("depth", "10");
        }
    }

    @Test
    void anActionUnderAnIdempotencyKeyRunsOnceAndItsReceiptIsReplayed() throws Exception {
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(
                ConfluenceFixtures.pageJson("900", "100", "Runbook", EngSite.T2.toString())));
        fake.stub(V2 + "pages/900", ConfluenceFixtures.pageJson("900", "100", "Runbook", EngSite.T2.toString()));
        InvokeActionRequest create = InvokeActionRequest.newBuilder().setConnection(platform.context(connectionId))
                .setCustomActionId("create_page").setIdempotencyKey("key-1").setRequest(Any.pack(
                        CreatePageRequest.newBuilder().setSpaceId("100").setTitle("Runbook").build())).build();

        List<InvokeActionResponse> first = new ArrayList<>();
        platform.connector().invokeAction(create).forEachRemaining(first::add);
        List<InvokeActionResponse> second = new ArrayList<>();
        platform.connector().invokeAction(create).forEachRemaining(second::add);

        assertThat(fake.requestsTo(V2 + "pages")).filteredOn(request -> request.method().equals("POST")).hasSize(1);
        assertThat(first.get(1).getReceipt().getIdempotencyKey()).isEqualTo("key-1");
        assertThat(first.get(1).getReceipt().getReplayed()).isFalse();
        assertThat(second.get(0)).isEqualTo(first.get(0));
        assertThat(second.get(1).getReceipt())
                .isEqualTo(first.get(1).getReceipt().toBuilder().setReplayed(true).build());
        // The key is bound to the action and the request it first ran with.
        assertThat(code(() -> platform.connector().invokeAction(create.toBuilder().setRequest(Any.pack(
                CreatePageRequest.newBuilder().setSpaceId("100").setTitle("Another").build())).build())
                .forEachRemaining(frame -> { }))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(fake.requestsTo(V2 + "pages")).filteredOn(request -> request.method().equals("POST")).hasSize(1);
    }

    @Test
    void aChangingActionThatFailsSendsNoFrameAndKeepsNoKey() throws Exception {
        fake.stub("POST", V2 + "pages", new FakeConfluenceServer.Stub(409, "{\"message\":\"taken\"}", Map.of()));
        InvokeActionRequest create = InvokeActionRequest.newBuilder().setConnection(platform.context(connectionId))
                .setCustomActionId("create_page").setIdempotencyKey("key-2").setRequest(Any.pack(
                        CreatePageRequest.newBuilder().setSpaceId("100").setTitle("Runbook").build())).build();
        List<InvokeActionResponse> frames = new ArrayList<>();

        assertThat(code(() -> platform.connector().invokeAction(create).forEachRemaining(frames::add)))
                .isEqualTo(Status.Code.ABORTED);
        assertThat(frames).isEmpty();

        // The failed run left no record: the same key runs the action.
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(
                ConfluenceFixtures.pageJson("900", "100", "Runbook", EngSite.T2.toString())));
        fake.stub(V2 + "pages/900", ConfluenceFixtures.pageJson("900", "100", "Runbook", EngSite.T2.toString()));
        platform.connector().invokeAction(create).forEachRemaining(frames::add);
        assertThat(frames).hasSize(2);
        assertThat(frames.get(1).getReceipt().getReplayed()).isFalse();
    }

    @Test
    void anEntityThatCannotBeReadBackIsAReceiptWithAWarningAndNoRevision() throws Exception {
        // Confluence answers the create and never serves the page.
        fake.stub("POST", V2 + "pages", FakeConfluenceServer.Stub.json(
                ConfluenceFixtures.pageJson("901", "100", "Ghost", EngSite.T2.toString())));

        List<InvokeActionResponse> frames = invoke("create_page",
                CreatePageRequest.newBuilder().setSpaceId("100").setTitle("Ghost").build());

        assertThat(frames).hasSize(2);
        WriteReceipt receipt = frames.get(1).getReceipt();
        assertThat(receipt.getEntity()).isEqualTo(ref("page", "901"));
        assertThat(receipt.getRevisionId()).isEmpty();
        assertThat(receipt.getWarningsList()).hasSize(1);
        assertThat(receipt.getWarnings(0).getMessage()).contains("could not be read back");
    }

    // ======================================================================
    // APP PROPERTIES
    // ======================================================================

    @Test
    void anAppPropertyActionGoesThroughTheForgeAppTheConnectionNames() throws Exception {
        String trigger = fake.baseUrl().replace("/wiki", "") + "/trigger";
        fake.stub("POST", "/trigger", 200,
                "{\"status\":200,\"body\":{\"results\":[{\"key\":\"k\",\"value\":\"x\"}],\"_links\":{}}}");
        String withApp = platform.connect(settings().setForgeAppUrl(trigger).build(), ConnectorSecrets.newBuilder()
                .setApiToken("token-123").setForgeAppSecret("trigger-secret").build()).getConnectionId();

        List<InvokeActionResponse> frames = new ArrayList<>();
        platform.connector().invokeAction(InvokeActionRequest.newBuilder()
                .setConnection(platform.context(withApp)).setCustomActionId("list_app_properties")
                .setRequest(Any.pack(ListAppPropertiesRequest.getDefaultInstance())).build())
                .forEachRemaining(frames::add);

        assertThat(frames).hasSize(1);
        assertThat(frames.getFirst().getResult().unpack(ListAppPropertiesResponse.class).getProperty().getCustomKey())
                .isEqualTo("k");
        FakeConfluenceServer.RecordedRequest sent = fake.lastTo("POST", "/trigger");
        assertThat(sent.authorization()).isNull();
        assertThat(sent.headers().get("x-pipestream-queue-secret")).isEqualTo("trigger-secret");
        assertThat(fake.requestsTo("/wiki/api/v2/app/properties")).isEmpty();
    }

    @Test
    void anAppPropertyWriteGoesThroughTheForgeAppAndSendsItsResultOnly() throws Exception {
        String trigger = fake.baseUrl().replace("/wiki", "") + "/trigger";
        String withApp = platform.connect(settings().setForgeAppUrl(trigger).build(), ConnectorSecrets.newBuilder()
                .setApiToken("token-123").setForgeAppSecret("trigger-secret").build()).getConnectionId();
        PropertyValue value = PropertyValue.newBuilder().setObjectValue(PropertyObject.newBuilder()
                .addEntries(PropertyEntry.newBuilder().setKey("on")
                        .setValue(PropertyValue.newBuilder().setBoolValue(true)))).build();

        fake.stub("POST", "/trigger", 200, "{\"status\":201,\"body\":null}");
        List<InvokeActionResponse> set = new ArrayList<>();
        platform.connector().invokeAction(InvokeActionRequest.newBuilder()
                .setConnection(platform.context(withApp)).setCustomActionId("set_app_property")
                .setRequest(Any.pack(SetAppPropertyRequest.newBuilder().setKey("k").setValue(value).build()))
                .build()).forEachRemaining(set::add);
        fake.stub("POST", "/trigger", 200, "{\"status\":204,\"body\":null}");
        List<InvokeActionResponse> deleted = new ArrayList<>();
        platform.connector().invokeAction(InvokeActionRequest.newBuilder()
                .setConnection(platform.context(withApp)).setCustomActionId("delete_app_property")
                .setRequest(Any.pack(DeleteAppPropertyRequest.newBuilder().setKey("k").build())).build())
                .forEachRemaining(deleted::add);

        assertThat(set).hasSize(1);
        assertThat(set.getFirst().getResult().unpack(SetAppPropertyResponse.class).getCreated()).isTrue();
        assertThat(deleted).hasSize(1);
        assertThat(deleted.getFirst().getResult().is(DeleteAppPropertyResponse.class)).isTrue();
        assertThat(fake.requestsTo("/wiki/api/v2/app/properties/k")).isEmpty();
    }

    @Test
    void anAppPropertyActionOfAConnectionWithNoForgeAppIsRefusedBeforeConfluenceIsCalled() {
        assertThat(code(() -> invoke("list_app_properties", ListAppPropertiesRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(code(() -> invoke("get_app_property", GetAppPropertyRequest.newBuilder().setKey("k").build())))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(code(() -> invoke("set_app_property", SetAppPropertyRequest.newBuilder().setKey("k")
                .setValue(PropertyValue.newBuilder().setObjectValue(PropertyObject.getDefaultInstance())).build())))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(code(() -> invoke("delete_app_property",
                DeleteAppPropertyRequest.newBuilder().setKey("k").build())))
                .isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aForgeAppWithoutItsSecretOrOverPlainHttpIsRefused() {
        ConnectorSecrets token = ConnectorSecrets.newBuilder().setApiToken("token-123").build();
        List<ConnectionContext> refused = List.of(
                platform.context(platform.connect(settings().setForgeAppUrl("https://app.example/trigger").build(),
                        token).getConnectionId()),
                platform.context(platform.connect(settings().setForgeAppUrl("http://app.example/trigger").build(),
                        token.toBuilder().setForgeAppSecret("s").build()).getConnectionId()));

        assertThat(refused).allSatisfy(connection -> assertThat(code(() -> platform.connector()
                .invokeAction(InvokeActionRequest.newBuilder().setConnection(connection)
                        .setCustomActionId("get_page")
                        .setRequest(Any.pack(GetPageRequest.newBuilder().setId("200").build())).build())
                .forEachRemaining(frame -> { }))).isEqualTo(Status.Code.INVALID_ARGUMENT));
        assertThat(fake.requests()).isEmpty();
    }

    // ======================================================================
    // WHAT IS REFUSED
    // ======================================================================

    @Test
    void anActionTheConnectorDoesNotDeclareIsUnimplementedWithTheContractsReason() throws Exception {
        for (String id : List.of("", "no_such_action", "invite_by_email", "enable_admin_key", "sync", "mutate",
                "get_page:1")) {
            try {
                invoke(id, GetPageRequest.newBuilder().setId("200").build());
                throw new AssertionError(id + " was run");
            } catch (StatusRuntimeException e) {
                assertThat(e.getStatus().getCode()).as(id).isEqualTo(Status.Code.UNIMPLEMENTED);
                assertThat(ConnectorErrorsTest.reasons(e)).as(id).containsExactly("ACTION_UNSUPPORTED");
            }
        }
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aRequestTheActionCannotTakeIsRefusedBeforeConfluenceIsCalled() {
        InvokeActionRequest.Builder getPage = InvokeActionRequest.newBuilder()
                .setConnection(platform.context(connectionId)).setCustomActionId("get_page");
        List<InvokeActionRequest> refused = List.of(
                getPage.clone().build(),
                getPage.clone().setRequest(Any.pack(GetSpaceRequest.newBuilder().setId("100").build())).build(),
                getPage.clone().setRequest(Any.newBuilder().setTypeUrl(
                        "type.googleapis.com/ai.pipestream.confluence.v1.GetPageRequest")
                        .setValue(ByteString.copyFromUtf8("\u0000not a message"))).build(),
                getPage.clone().setRequest(Any.pack(GetPageRequest.newBuilder().setId("200").build()))
                        .setTarget(EntityRef.newBuilder().setKind("page").setNativeId("200")).build(),
                InvokeActionRequest.newBuilder().setCustomActionId("get_page")
                        .setRequest(Any.pack(GetPageRequest.newBuilder().setId("200").build())).build());

        assertThat(refused).allSatisfy(request -> assertThat(code(() -> platform.connector().invokeAction(request)
                .forEachRemaining(frame -> { }))).isEqualTo(Status.Code.INVALID_ARGUMENT));
        assertThat(fake.requests()).isEmpty();
    }

    @Test
    void aFailedActionEndsWithTheStatusAndTheReasonOfTheContract() throws Exception {
        assertThat(code(() -> invoke("get_page", GetPageRequest.newBuilder().setId("999").build())))
                .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(code(() -> invoke("get_page", GetPageRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);

        fake.stub(V2 + "pages/200", new FakeConfluenceServer.Stub(401, "{\"message\":\"no\"}", Map.of()));
        try {
            invoke("get_page", GetPageRequest.newBuilder().setId("200").build());
            throw new AssertionError("the action did not fail");
        } catch (StatusRuntimeException e) {
            assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.UNAUTHENTICATED);
            assertThat(e.getStatus().getDescription()).doesNotContain("token-123");
            assertThat(ConnectorErrorsTest.reasons(e)).containsExactly("UPSTREAM_UNAUTHENTICATED");
        }

        // A scope the token was not granted is a refusal of the route, not of the credentials.
        fake.stub(V2 + "pages/200", new FakeConfluenceServer.Stub(401,
                "{\"code\":401,\"message\":\"Unauthorized; scope does not match\"}", Map.of()));
        try {
            invoke("get_page", GetPageRequest.newBuilder().setId("200").build());
            throw new AssertionError("the action did not fail");
        } catch (StatusRuntimeException e) {
            assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.PERMISSION_DENIED);
            assertThat(e.getStatus().getDescription()).contains("scope does not match");
            assertThat(ConnectorErrorsTest.reasons(e)).isEmpty();
        }
    }

    // ======================================================================
    // HELPERS
    // ======================================================================

    private ConnectorSettings.Builder settings() {
        return ConnectorSettings.newBuilder().setBaseUrl(fake.baseUrl()).setEmail("bot@pipestream.ai");
    }

    private List<CustomAction> actions() {
        return platform.connector().describe(DescribeRequest.getDefaultInstance()).getConnector()
                .getCustomActionsList();
    }

    private List<InvokeActionResponse> invoke(String actionId, Message request) {
        List<InvokeActionResponse> frames = new ArrayList<>();
        platform.connector().withDeadlineAfter(30, TimeUnit.SECONDS).invokeAction(InvokeActionRequest.newBuilder()
                .setConnection(platform.context(connectionId)).setCustomActionId(actionId)
                .setRequest(Any.pack(request)).build()).forEachRemaining(frames::add);
        return frames;
    }

    private EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId(ConfluenceKinds.CONNECTOR_ID).setConnectionId(connectionId)
                .setKind(kind).setNativeId(nativeId).build();
    }

    /** The entities of the receipts of an action's frames, as {@code <kind> <native id>}. */
    private static List<String> receipts(List<InvokeActionResponse> frames) {
        return frames.stream().filter(InvokeActionResponse::hasReceipt).map(InvokeActionResponse::getReceipt)
                .map(receipt -> receipt.getEntity().getKind() + " " + receipt.getEntity().getNativeId()).toList();
    }

    /** The entity as Fetch reads it now. */
    private Entity fetch(String kind, String nativeId) {
        return platform.connector().fetch(FetchRequest.newBuilder().setConnection(platform.context(connectionId))
                .setRef(ref(kind, nativeId)).build()).next().getFrame().getEntity();
    }

    /** One entry of a descendants list: a page under a parent, at a depth below the item asked for. */
    private static String descendant(String id, String parentId, int depth) {
        return "{\"id\":\"" + id + "\",\"type\":\"page\",\"status\":\"current\",\"parentId\":\"" + parentId
                + "\",\"depth\":" + depth + "}";
    }

    private static Status.Code code(Runnable call) {
        try {
            call.run();
            return Status.Code.OK;
        } catch (StatusRuntimeException e) {
            return e.getStatus().getCode();
        }
    }

    /** Whether {@code id} is a lower-case ASCII letter then lower-case letters, digits and underscores. */
    private static boolean isSnakeCaseIdentifier(String id) {
        if (id.isEmpty() || !StringUtil.isAsciiLowerCase(id.charAt(0))) {
            return false;
        }
        for (int i = 1; i < id.length(); i++) {
            char c = id.charAt(i);
            if (!StringUtil.isAsciiLowerCase(c) && !StringUtil.isAsciiDigit(c) && c != '_') {
                return false;
            }
        }
        return true;
    }
}
