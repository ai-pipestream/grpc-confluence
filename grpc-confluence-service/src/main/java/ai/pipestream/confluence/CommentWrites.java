package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceHandlers.Session;
import ai.pipestream.confluence.v1.*;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;
import java.io.IOException;

import static ai.pipestream.confluence.WriteRequests.NODES;
import static ai.pipestream.confluence.WriteRequests.NO_QUERY;
import static ai.pipestream.confluence.WriteRequests.TEXT_BODY;
import static ai.pipestream.confluence.WriteRequests.id;
import static ai.pipestream.confluence.WriteRequests.put;
import static ai.pipestream.confluence.WriteRequests.putBody;
import static ai.pipestream.confluence.WriteRequests.valid;
import static ai.pipestream.confluence.WriteRequests.version;

/** Writes to footer and inline comments. */
final class CommentWrites {

    private CommentWrites() {
    }

    static CreateFooterCommentResponse createFooterComment(Session session,
            CreateFooterCommentRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        put(body, "blogPostId", request.getBlogPostId());
        put(body, "pageId", request.getPageId());
        put(body, "parentCommentId", request.getParentCommentId());
        put(body, "attachmentId", request.getAttachmentId());
        put(body, "customContentId", request.getCustomContentId());
        putBody(body, request.getBody(), TEXT_BODY, "CreateFooterComment");
        JsonNode node = session.client().post("/api/v2/footer-comments", NO_QUERY, body);
        return CreateFooterCommentResponse.newBuilder().setComment(valid(
                session.mapper().toComment(node, CommentKind.COMMENT_KIND_FOOTER))).build();
    }

    static UpdateFooterCommentResponse updateFooterComment(Session session,
            UpdateFooterCommentRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.set("version", version(request.getExpectedVersion(), request.getVersionMessage()));
        putBody(body, request.getBody(), TEXT_BODY, "UpdateFooterComment");
        JsonNode node = session.client().put(
                "/api/v2/footer-comments/" + id(request.getId(), "id"), NO_QUERY, body);
        return UpdateFooterCommentResponse.newBuilder().setComment(valid(
                session.mapper().toComment(node, CommentKind.COMMENT_KIND_FOOTER))).build();
    }

    static DeleteFooterCommentResponse deleteFooterComment(Session session,
            DeleteFooterCommentRequest request) throws IOException, InterruptedException {
        session.client().delete("/api/v2/footer-comments/" + id(request.getId(), "id"), NO_QUERY);
        return DeleteFooterCommentResponse.getDefaultInstance();
    }

    static CreateInlineCommentResponse createInlineComment(Session session,
            CreateInlineCommentRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        put(body, "blogPostId", request.getBlogPostId());
        put(body, "pageId", request.getPageId());
        put(body, "parentCommentId", request.getParentCommentId());
        putBody(body, request.getBody(), TEXT_BODY, "CreateInlineComment");
        if (request.hasSelection()) {
            InlineCommentSelection selection = request.getSelection();
            body.putObject("inlineCommentProperties")
                    .put("textSelection", selection.getTextSelection())
                    .put("textSelectionMatchCount", selection.getTextSelectionMatchCount())
                    .put("textSelectionMatchIndex", selection.getTextSelectionMatchIndex());
        }
        JsonNode node = session.client().post("/api/v2/inline-comments", NO_QUERY, body);
        return CreateInlineCommentResponse.newBuilder().setComment(valid(
                session.mapper().toComment(node, CommentKind.COMMENT_KIND_INLINE))).build();
    }

    static UpdateInlineCommentResponse updateInlineComment(Session session,
            UpdateInlineCommentRequest request) throws IOException, InterruptedException {
        ObjectNode body = NODES.objectNode();
        body.set("version", version(request.getExpectedVersion(), request.getVersionMessage()));
        putBody(body, request.getBody(), TEXT_BODY, "UpdateInlineComment");
        if (request.hasResolved()) {
            body.put("resolved", request.getResolved());
        }
        JsonNode node = session.client().put(
                "/api/v2/inline-comments/" + id(request.getId(), "id"), NO_QUERY, body);
        return UpdateInlineCommentResponse.newBuilder().setComment(valid(
                session.mapper().toComment(node, CommentKind.COMMENT_KIND_INLINE))).build();
    }

    static DeleteInlineCommentResponse deleteInlineComment(Session session,
            DeleteInlineCommentRequest request) throws IOException, InterruptedException {
        session.client().delete("/api/v2/inline-comments/" + id(request.getId(), "id"), NO_QUERY);
        return DeleteInlineCommentResponse.getDefaultInstance();
    }
}
