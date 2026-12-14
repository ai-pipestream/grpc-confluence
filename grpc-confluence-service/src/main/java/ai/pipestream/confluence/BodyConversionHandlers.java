package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;

/** Body and macro body conversions. */
final class BodyConversionHandlers extends ConfluenceHandlers {

    BodyConversionHandlers(Shared shared) {
        super(shared);
    }

    /** {@code POST /contentbody/convert/async/bulk/tasks} accepts at most this many bodies per call. */
    static final int BULK_CONVERSION_MAX_INPUTS = 10;
    /** {@code GET /contentbody/convert/async/bulk/tasks} answers at most this many tasks per call. */
    static final int BULK_CONVERSION_MAX_RESULTS = 50;

    void startBodyConversion(StartBodyConversionRequest request,
            StreamObserver<StartBodyConversionResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            BodyConversionInput input = request.getInput();
            String path = "/rest/api/contentbody/convert/async/"
                    + ConfluenceRoutes.representation(input.getTo());
            Query query = new Query().put("expand", conversionExpand(input.getExpandList()))
                    .put("spaceKeyContext", input.getSpaceKeyContext())
                    .put("contentIdContext", input.getContentIdContext())
                    .flag("allowCache", input.getAllowCache())
                    .put("embeddedContentRender", embeddedRender(input.getEmbeddedContentRender()));
            JsonNode node = session.client().post(path, query.map(),
                    ConfluenceWriter.conversionSource(input, "input"));
            reply(observer, StartBodyConversionResponse.newBuilder()
                    .setAsyncId(asyncId(path, node)).build());
        });
    }

    void getBodyConversion(GetBodyConversionRequest request,
            StreamObserver<GetBodyConversionResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get("/rest/api/contentbody/convert/async/"
                    + ConfluenceWriter.pathId(request.getAsyncId(), "async_id"));
            reply(observer, GetBodyConversionResponse.newBuilder()
                    .setConversion(ConfluenceSiteMapper.toBodyConversion(node)).build());
        });
    }

    void startBodyConversions(StartBodyConversionsRequest request,
            StreamObserver<StartBodyConversionsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            if (request.getInputsCount() == 0 || request.getInputsCount() > BULK_CONVERSION_MAX_INPUTS) {
                throw invalid("inputs must hold 1 to " + BULK_CONVERSION_MAX_INPUTS + " bodies, got "
                        + request.getInputsCount());
            }
            ObjectNode body = JSON.createObjectNode();
            ArrayNode inputs = body.putArray("conversionInputs");
            for (BodyConversionInput input : request.getInputsList()) {
                ObjectNode json = inputs.addObject();
                json.put("to", ConfluenceRoutes.representation(input.getTo()));
                if (input.getAllowCache()) {
                    json.put("allowCache", true);
                }
                if (!input.getSpaceKeyContext().isEmpty()) {
                    json.put("spaceKeyContext", input.getSpaceKeyContext());
                }
                if (!input.getContentIdContext().isEmpty()) {
                    json.put("contentIdContext", input.getContentIdContext());
                }
                String render = embeddedRender(input.getEmbeddedContentRender());
                if (render != null) {
                    json.put("embeddedContentRender", render);
                }
                String expand = conversionExpand(input.getExpandList());
                if (expand != null) {
                    json.put("expand", expand);
                }
                json.set("body", ConfluenceWriter.conversionSource(input, "inputs"));
            }
            String path = "/rest/api/contentbody/convert/async/bulk/tasks";
            StartBodyConversionsResponse.Builder response = StartBodyConversionsResponse.newBuilder();
            for (JsonNode task : requireArray(session.client().post(path, Map.of(), body), path)) {
                response.addAsyncIds(asyncId(path, task));
            }
            reply(observer, response.build());
        });
    }

    void batchGetBodyConversions(BatchGetBodyConversionsRequest request,
            StreamObserver<BatchGetBodyConversionsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            List<String> ids = distinctNonBlank(request.getAsyncIdsList());
            if (ids.isEmpty() || ids.size() > BULK_CONVERSION_MAX_RESULTS) {
                throw invalid("async_ids must hold 1 to " + BULK_CONVERSION_MAX_RESULTS
                        + " IDs, got " + ids.size());
            }
            String path = "/rest/api/contentbody/convert/async/bulk/tasks";
            BatchGetBodyConversionsResponse.Builder response =
                    BatchGetBodyConversionsResponse.newBuilder();
            for (JsonNode task : requireArray(session.client().getRepeated(path, "ids", ids),
                    path)) {
                response.addConversions(ConfluenceSiteMapper.toBodyConversion(task));
            }
            reply(observer, response.build());
        });
    }

    void getMacroBody(GetMacroBodyRequest request,
            StreamObserver<GetMacroBodyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            JsonNode node = session.client().get(macroPath(request.getContentId(),
                    request.getVersion(), request.getMacroId()));
            reply(observer, GetMacroBodyResponse.newBuilder()
                    .setMacro(ConfluenceSiteMapper.toMacroInstance(node)).build());
        });
    }

    void convertMacroBody(ConvertMacroBodyRequest request,
            StreamObserver<ConvertMacroBodyResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String path = macroPath(request.getContentId(), request.getVersion(),
                    request.getMacroId()) + "/convert/" + ConfluenceRoutes.representation(request.getTo());
            Query query = new Query().put("expand", conversionExpand(request.getExpandList()))
                    .put("spaceKeyContext", request.getSpaceKeyContext())
                    .put("embeddedContentRender", embeddedRender(request.getEmbeddedContentRender()));
            reply(observer, ConvertMacroBodyResponse.newBuilder()
                    .setBody(ConfluenceSiteMapper.toConvertedBody(session.client().get(path, query.map())))
                    .build());
        });
    }

    void startMacroBodyConversion(StartMacroBodyConversionRequest request,
            StreamObserver<StartMacroBodyConversionResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String to = switch (request.getTo()) {
                case BODY_FORMAT_EXPORT_XHTML, BODY_FORMAT_RENDERED_XHTML, BODY_FORMAT_STYLED_XHTML ->
                        ConfluenceRoutes.representation(request.getTo());
                default -> throw invalid("to must be EXPORT_XHTML, RENDERED_XHTML or STYLED_XHTML");
            };
            String path = macroPath(request.getContentId(), request.getVersion(),
                    request.getMacroId()) + "/convert/async/" + to;
            Query query = new Query().put("expand", conversionExpand(request.getExpandList()))
                    .flag("allowCache", request.getAllowCache())
                    .put("spaceKeyContext", request.getSpaceKeyContext())
                    .put("embeddedContentRender", embeddedRender(request.getEmbeddedContentRender()));
            reply(observer, StartMacroBodyConversionResponse.newBuilder()
                    .setAsyncId(asyncId(path, session.client().get(path, query.map()))).build());
        });
    }

    /** The v1 route of one macro of a version of a piece of content. */
    private static String macroPath(String contentId, int version, String macroId) {
        if (version < 0) {
            throw invalid("version must not be negative, got " + version);
        }
        return "/rest/api/content/" + ConfluenceWriter.pathId(contentId, "content_id") + "/history/"
                + version + "/macro/id/" + ConfluenceWriter.pathId(macroId, "macro_id");
    }

    /** The task ID a conversion start answers. */
    private static String asyncId(String route, JsonNode node) throws IOException {
        String id = node.path("asyncId").asString("");
        if (id.isEmpty()) {
            throw ConfluenceClient.MalformedResponseException.missing(route, "asyncId", node);
        }
        return id;
    }

    /** The {@code expand} value of a conversion; {@code null} for none. */
    private static String conversionExpand(List<ConvertedBodyExpansion> expand) {
        List<String> names = new ArrayList<>();
        expand.forEach(expansion -> names.add(expansionName(expansion)));
        return names.isEmpty() ? null : String.join(",", names);
    }

    private static String expansionName(ConvertedBodyExpansion expansion) {
        return switch (expansion) {
            case CONVERTED_BODY_EXPANSION_EMBEDDED_CONTENT -> "embeddedContent";
            case CONVERTED_BODY_EXPANSION_MEDIA_TOKEN -> "mediaToken";
            case CONVERTED_BODY_EXPANSION_UNSPECIFIED, UNRECOGNIZED ->
                    throw invalid("expand holds a value that is not a known expansion");
            default -> "webresource." + expansion.name()
                    .substring("CONVERTED_BODY_EXPANSION_".length()).toLowerCase(Locale.ROOT)
                    .replace('_', '.');
        };
    }

    private static String embeddedRender(EmbeddedContentRender render) {
        return switch (render) {
            case EMBEDDED_CONTENT_RENDER_UNSPECIFIED -> null;
            case EMBEDDED_CONTENT_RENDER_CURRENT -> "current";
            case EMBEDDED_CONTENT_RENDER_VERSION_AT_SAVE -> "version-at-save";
            case UNRECOGNIZED -> throw invalid("embedded_content_render is not a known value");
        };
    }
}
