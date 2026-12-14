package ai.pipestream.confluence;

import ai.pipestream.confluence.ConfluenceRoutes.Query;
import ai.pipestream.confluence.v1.*;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.io.InputStream;
import java.util.Set;
import tools.jackson.databind.JsonNode;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;
import static ai.pipestream.confluence.ConfluenceRoutes.values;

/** Attachment reads and downloads, with the inline byte cap. */
final class AttachmentHandlers extends ConfluenceHandlers {

    AttachmentHandlers(Shared shared) {
        super(shared);
    }

    /** The largest serialised message protobuf can hold, which bounds one unary reply. */
    private static final long MAX_MESSAGE_BYTES = Integer.MAX_VALUE;

    /** Statuses the attachment list routes accept. */
    private static final Set<String> ATTACHMENT_STATUSES = values("current", "archived", "trashed");

    void getAttachment(GetAttachmentRequest request,
            StreamObserver<GetAttachmentResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            if (request.getMaxContentBytes() < 0) {
                throw invalid("max_content_bytes must not be negative");
            }
            Query query = new Query();
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            includes(query, request.getInclude(), ATTACHMENT_INCLUDES);
            JsonNode node = session.client().get(
                    "/api/v2/attachments/" + requireId(request.getId(), "id"), query.map());
            Attachment attachment = requireValid(session.mapper().toAttachment(node));
            if (request.getIncludeContent()) {
                // The tighter of the caller's ceiling and the operator's cap; 0 = no cap.
                long cap = tighterCap(request.getMaxContentBytes(), attachmentMaxBytes);
                attachment = requireValid(withContent(session, attachment, cap));
            }
            reply(observer, GetAttachmentResponse.newBuilder().setAttachment(attachment).build());
        });
    }

    void listAttachments(ListAttachmentsRequest request,
            StreamObserver<ListAttachmentsResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            Query query = limit(session);
            String path;
            String route;
            if (!request.getPageId().isBlank()) {
                path = "/api/v2/pages/" + request.getPageId() + "/attachments";
                route = "GET /pages/{id}/attachments";
            } else if (!request.getBlogPostId().isBlank()) {
                path = "/api/v2/blogposts/" + request.getBlogPostId() + "/attachments";
                route = "GET /blogposts/{id}/attachments";
            } else if (!request.getCustomContentId().isBlank()) {
                path = "/api/v2/custom-content/" + request.getCustomContentId() + "/attachments";
                route = "GET /custom-content/{id}/attachments";
            } else if (!request.getLabelId().isBlank()) {
                path = "/api/v2/labels/" + request.getLabelId() + "/attachments";
                route = "GET /labels/{id}/attachments";
            } else {
                path = "/api/v2/attachments";
                route = "GET /attachments";
            }
            if (!route.equals("GET /labels/{id}/attachments")) {
                query.put("status", ConfluenceRoutes.contentStatuses(request.getStatusesList(),
                                ATTACHMENT_STATUSES, route))
                        .put("mediaType", request.getMediaType())
                        .put("filename", request.getFilename());
            } else {
                reject(!request.getStatusesList().isEmpty(), "statuses", route);
                reject(!request.getMediaType().isEmpty(), "media_type", route);
                reject(!request.getFilename().isEmpty(), "filename", route);
            }
            query.put("sort", ConfluenceRoutes.sort(request.getSort(), ConfluenceRoutes.DATED_SORT, route));
            stream(session, path, query, observer, node -> ListAttachmentsResponse.newBuilder()
                    .setAttachment(requireValid(session.mapper().toAttachment(node))).build());
        });
    }

    void downloadAttachment(DownloadAttachmentRequest request,
            StreamObserver<DownloadAttachmentResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            if (request.getMaxBytes() < 0) {
                throw invalid("max_bytes must not be negative");
            }
            if (request.getChunkBytes() < 0) {
                throw invalid("chunk_bytes must not be negative");
            }
            Query query = new Query();
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            JsonNode node = session.client().get(
                    "/api/v2/attachments/" + requireId(request.getId(), "id"), query.map());
            Attachment attachment = requireValid(session.mapper().toAttachment(node));
            long max = request.getMaxBytes();
            if (max > 0 && attachment.getFileSize() > max) {
                throw Status.FAILED_PRECONDITION
                        .withDescription("attachment " + attachment.getId() + " is "
                                + attachment.getFileSize() + " bytes, above the requested max_bytes "
                                + max)
                        .asRuntimeException();
            }
            if (attachment.getDownloadUrl().isBlank()) {
                throw Status.FAILED_PRECONDITION
                        .withDescription("attachment " + attachment.getId() + " has no download link")
                        .asRuntimeException();
            }
            int chunk = chunkBytes(request.getChunkBytes());
            FlowControl<DownloadAttachmentResponse> flow = FlowControl.of(observer);
            if (!flow.send(DownloadAttachmentResponse.newBuilder().setAttachment(attachment).build())) {
                return; // the client cancelled; nothing left to answer
            }
            ConfluenceClient.StreamedBinary binary = session.client().openAttachmentStream(
                    attachment.getDownloadUrl());
            try (InputStream in = binary.body()) {
                if (max > 0 && binary.contentLength() > max) {
                    throw Status.FAILED_PRECONDITION
                            .withDescription("the download of attachment " + attachment.getId()
                                    + " is " + binary.contentLength()
                                    + " bytes, above the requested max_bytes " + max)
                            .asRuntimeException();
                }
                // The running total is checked too: both declared sizes may be absent or wrong.
                if (!streamChunks(in, chunk, max, "attachment " + attachment.getId(), flow,
                        bytes -> DownloadAttachmentResponse.newBuilder().setData(bytes).build())) {
                    return; // the client cancelled; nothing left to answer
                }
            }
            observer.onCompleted();
        });
    }

    void downloadAttachmentThumbnail(DownloadAttachmentThumbnailRequest request,
            StreamObserver<DownloadAttachmentThumbnailResponse> observer) {
        handle(observer, () -> {
            Session session = session(request.getConnectionId());
            String id = requireId(request.getId(), "id");
            long max = request.getMaxBytes();
            if (max < 0) {
                throw invalid("max_bytes must not be negative");
            }
            if (request.getChunkBytes() < 0) {
                throw invalid("chunk_bytes must not be negative");
            }
            if (request.getWidth() < 0 || request.getHeight() < 0) {
                throw invalid("width and height must not be negative");
            }
            Query query = new Query();
            if (request.hasVersion()) {
                query.put("version", String.valueOf(request.getVersion()));
            }
            if (request.getWidth() > 0) {
                query.put("width", String.valueOf(request.getWidth()));
            }
            if (request.getHeight() > 0) {
                query.put("height", String.valueOf(request.getHeight()));
            }
            int chunk = chunkBytes(request.getChunkBytes());
            ConfluenceClient.StreamedBinary binary = session.client().openBinaryStream(
                    "/api/v2/attachments/" + id + "/thumbnail/download", query.map());
            try (InputStream in = binary.body()) {
                if (max > 0 && binary.contentLength() > max) {
                    throw Status.FAILED_PRECONDITION
                            .withDescription("thumbnail of attachment " + id + " is "
                                    + binary.contentLength() + " bytes, above the requested max_bytes "
                                    + max)
                            .asRuntimeException();
                }
                FlowControl<DownloadAttachmentThumbnailResponse> flow = FlowControl.of(observer);
                if (!flow.send(DownloadAttachmentThumbnailResponse.newBuilder()
                        .setThumbnail(AttachmentThumbnail.newBuilder()
                                .setAttachmentId(id)
                                .setMediaType(binary.contentType())
                                .setSizeBytes(Math.max(0L, binary.contentLength())))
                        .build())) {
                    return;
                }
                if (!streamChunks(in, chunk, max, "thumbnail of attachment " + id, flow,
                        bytes -> DownloadAttachmentThumbnailResponse.newBuilder().setData(bytes).build())) {
                    return; // the client cancelled; nothing left to answer
                }
            }
            observer.onCompleted();
        });
    }

    /** The smaller of two caps where 0 (or less) means "no cap". */
    private static long tighterCap(long a, long b) {
        if (a <= 0) {
            return Math.max(b, 0);
        }
        return b <= 0 ? a : Math.min(a, b);
    }

    /**
     * Inlines the binary. Fails with FAILED_PRECONDITION when it is above
     * {@code cap} (0 means no cap) or cannot fit in one reply: on the
     * declared {@code file_size}, then on the download's declared length
     * before any byte is read, then on the bytes read.
     */
    private static Attachment withContent(Session session, Attachment attachment, long cap)
            throws IOException, InterruptedException {
        long room = inlineRoom(attachment);
        long limit = cap > 0 ? Math.min(cap, room) : room;
        String bound = limit < room ? "the " + limit + " byte inline cap"
                : "the " + limit + " bytes one reply can hold";
        if (attachment.getFileSize() > limit) {
            throw tooLargeToInline(attachment,
                    "is " + attachment.getFileSize() + " bytes, above " + bound);
        }
        if (attachment.getDownloadUrl().isBlank()) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("attachment " + attachment.getId() + " has no download link")
                    .asRuntimeException();
        }
        byte[] bytes;
        ConfluenceClient.StreamedBinary binary = session.client().openAttachmentStream(
                attachment.getDownloadUrl());
        try (InputStream in = binary.body()) {
            if (binary.contentLength() > limit) {
                throw tooLargeToInline(attachment,
                        "downloads as " + binary.contentLength() + " bytes, above " + bound);
            }
            bytes = in.readNBytes((int) (limit + 1));
        }
        if (bytes.length > limit) {
            throw tooLargeToInline(attachment, "downloaded past " + bound);
        }
        return attachment.toBuilder().setContent(ByteString.copyFrom(bytes)).build();
    }

    /** The most content bytes a {@code GetAttachmentResponse} carrying {@code attachment} can hold. */
    private static long inlineRoom(Attachment attachment) {
        int length = CodedOutputStream.computeUInt32SizeNoTag(Integer.MAX_VALUE);
        return MAX_MESSAGE_BYTES - attachment.getSerializedSize()
                - CodedOutputStream.computeTagSize(Attachment.CONTENT_FIELD_NUMBER) - length
                - CodedOutputStream.computeTagSize(GetAttachmentResponse.ATTACHMENT_FIELD_NUMBER)
                - length;
    }

    private static StatusRuntimeException tooLargeToInline(Attachment attachment,
            String why) {
        return Status.FAILED_PRECONDITION
                .withDescription("attachment " + attachment.getId() + " " + why
                        + "; use DownloadAttachment instead")
                .asRuntimeException();
    }
}
