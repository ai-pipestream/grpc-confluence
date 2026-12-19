package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import java.util.concurrent.atomic.AtomicReference;

/** The write steps of footer and inline comments. */
final class CommentWriteSteps extends WriteSteps {

    CommentWriteSteps(WriteSteps shared) {
        super(shared);
    }

    void comments(Page page) {
        AtomicReference<Comment> footer = new AtomicReference<>();
        step("CreateFooterComment", "CreateFooterComment", () -> {
            Comment comment = stub().createFooterComment(CreateFooterCommentRequest.newBuilder()
                    .setPageId(page.getId()).setBody(storage("<p>footer " + run + "</p>")).build())
                    .getComment();
            footer.set(comment);
            Comment read = stub().getComment(GetCommentRequest.newBuilder().setId(comment.getId())
                    .setKind(CommentKind.COMMENT_KIND_FOOTER).build()).getComment();
            check(read.getBody().getStorage().getValue().contains("footer " + run),
                    "the comment body was not read back");
            check(read.getPageId().equals(page.getId()), "the comment is not on the page");
            return "comment " + comment.getId();
        });
        step("UpdateFooterComment", "UpdateFooterComment", () -> {
            Comment comment = require(footer.get(), "no footer comment was created");
            stub().updateFooterComment(UpdateFooterCommentRequest.newBuilder().setId(comment.getId())
                    .setBody(storage("<p>footer edited " + run + "</p>"))
                    .setExpectedVersion(comment.getVersion().getNumber()).build());
            Comment read = stub().getComment(GetCommentRequest.newBuilder().setId(comment.getId())
                    .setKind(CommentKind.COMMENT_KIND_FOOTER).build()).getComment();
            check(read.getBody().getStorage().getValue().contains("footer edited"),
                    "the edited body was not read back");
            return "version " + read.getVersion().getNumber();
        });
        step("DeleteFooterComment", "DeleteFooterComment", () -> {
            Comment comment = require(footer.get(), "no footer comment was created");
            stub().deleteFooterComment(DeleteFooterCommentRequest.newBuilder()
                    .setId(comment.getId()).build());
            expectNotFound(() -> stub().getComment(GetCommentRequest.newBuilder()
                    .setId(comment.getId()).setKind(CommentKind.COMMENT_KIND_FOOTER).build()));
            return "comment gone";
        });

        AtomicReference<Comment> inline = new AtomicReference<>();
        step("CreateInlineComment", "CreateInlineComment", () -> {
            Comment comment = stub().createInlineComment(CreateInlineCommentRequest.newBuilder()
                    .setPageId(page.getId()).setBody(storage("<p>inline " + run + "</p>"))
                    .setSelection(InlineCommentSelection.newBuilder().setTextSelection("inlinetarget")
                            .setTextSelectionMatchCount(1).setTextSelectionMatchIndex(0)).build())
                    .getComment();
            inline.set(comment);
            Comment read = stub().getComment(GetCommentRequest.newBuilder().setId(comment.getId())
                    .setKind(CommentKind.COMMENT_KIND_INLINE).build()).getComment();
            check(read.getBody().getStorage().getValue().contains("inline " + run),
                    "the comment body was not read back");
            check(read.getInlineProperties().getInlineOriginalSelection().equals("inlinetarget"),
                    "the selection read back is "
                            + read.getInlineProperties().getInlineOriginalSelection());
            return "comment " + comment.getId();
        });
        step("UpdateInlineComment", "UpdateInlineComment (resolve)", () -> {
            Comment comment = require(inline.get(), "no inline comment was created");
            stub().updateInlineComment(UpdateInlineCommentRequest.newBuilder().setId(comment.getId())
                    .setBody(storage("<p>inline edited " + run + "</p>"))
                    .setExpectedVersion(comment.getVersion().getNumber()).setResolved(true).build());
            Comment read = stub().getComment(GetCommentRequest.newBuilder().setId(comment.getId())
                    .setKind(CommentKind.COMMENT_KIND_INLINE).build()).getComment();
            check(read.getBody().getStorage().getValue().contains("inline edited"),
                    "the edited body was not read back");
            return "resolution " + read.getResolutionStatus();
        });
        step("DeleteInlineComment", "DeleteInlineComment", () -> {
            Comment comment = require(inline.get(), "no inline comment was created");
            stub().deleteInlineComment(DeleteInlineCommentRequest.newBuilder()
                    .setId(comment.getId()).build());
            expectNotFound(() -> stub().getComment(GetCommentRequest.newBuilder()
                    .setId(comment.getId()).setKind(CommentKind.COMMENT_KIND_INLINE).build()));
            return "comment gone";
        });
    }
}
