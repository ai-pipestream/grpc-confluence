package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import ai.pipestream.server.ChunkPipe;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Message;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;

import static ai.pipestream.confluence.ConfluenceRoutes.invalid;
import static ai.pipestream.confluence.ConfluenceRoutes.requireId;

/**
 * Runs the rpcs that change Confluence through {@link ConfluenceWriter}, and the
 * {@code Mutate} and {@code UploadAttachment} streams.
 */
final class WriteHandlers extends ConfluenceHandlers {

    WriteHandlers(Shared shared) {
        super(shared);
    }

    /** The most operations one {@code Mutate} call runs at a time. */
    static final int MUTATE_CONCURRENCY = 8;

    /** Runs one unary write on the connection {@code connectionId} names. */
    <Q extends Message, R> void write(String connectionId, Q request, StreamObserver<R> observer,
            ConfluenceWriter.Op<Q, R> op) {
        handle(observer, () -> reply(observer, op.apply(session(connectionId), request)));
    }

    /** The session of the connection a {@code Mutate} operation names in its {@code connection_id}. */
    private Session sessionOf(Message operation) {
        return session((String) operation.getField(
                operation.getDescriptorForType().findFieldByName("connection_id")));
    }

    StreamObserver<MutateRequest> mutate(StreamObserver<MutateResponse> observer) {
        return new MutateStream(observer);
    }

    StreamObserver<UploadAttachmentRequest> uploadAttachment(
            StreamObserver<UploadAttachmentResponse> observer) {
        return new UploadStream(observer);
    }

    /** One {@code Mutate} call: runs its operations concurrently and answers each once. */
    private final class MutateStream implements StreamObserver<MutateRequest> {
        private static final Descriptors.OneofDescriptor OPERATION =
                MutateRequest.getDescriptor().getOneofs().get(0);

        private final StreamObserver<MutateResponse> observer;
        private final Semaphore slots =
                new Semaphore(MUTATE_CONCURRENCY);
        private boolean closed;

        private MutateStream(StreamObserver<MutateResponse> observer) {
            this.observer = observer;
        }

        @Override
        public void onNext(MutateRequest request) {
            try {
                slots.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                send(answer(request, null, e));
                return;
            }
            Thread.startVirtualThread(() -> {
                try {
                    send(run(request));
                } finally {
                    slots.release();
                }
            });
        }

        private MutateResponse run(MutateRequest request) {
            try {
                Descriptors.FieldDescriptor arm =
                        request.getOneofFieldDescriptor(OPERATION);
                if (arm == null) {
                    throw invalid("operation is required");
                }
                Message operation = (Message) request.getField(arm);
                ConfluenceWriter.Op<Message, Message> op = ConfluenceWriter.OPS.get(operation.getClass());
                if (op == null) {
                    throw Status.UNIMPLEMENTED.withDescription(arm.getName() + " is not served")
                            .asRuntimeException();
                }
                return answer(request, op.apply(sessionOf(operation), operation), null);
            } catch (Throwable t) {
                return answer(request, null, t);
            }
        }

        private MutateResponse answer(MutateRequest request, Message result, Throwable failure) {
            MutateResponse.Builder response = MutateResponse.newBuilder().setOpId(request.getOpId());
            if (failure != null) {
                return response.setError(Failure.of(failure).toMutateError()).build();
            }
            int arm = request.getOneofFieldDescriptor(OPERATION).getNumber();
            return response.setField(MutateResponse.getDescriptor().findFieldByNumber(arm), result)
                    .build();
        }

        private synchronized void send(MutateResponse response) {
            if (closed) {
                return;
            }
            try {
                observer.onNext(response);
            } catch (RuntimeException e) {
                closed = true;
            }
        }

        @Override
        public synchronized void onError(Throwable t) {
            closed = true;
        }

        @Override
        public void onCompleted() {
            slots.acquireUninterruptibly(MUTATE_CONCURRENCY);
            synchronized (this) {
                if (!closed) {
                    closed = true;
                    observer.onCompleted();
                }
            }
        }
    }

    /** One {@code UploadAttachment} call: pipes the chunks into one multipart request. */
    private final class UploadStream implements StreamObserver<UploadAttachmentRequest> {
        private final StreamObserver<UploadAttachmentResponse> observer;
        private Session session;
        private ChunkPipe pipe;
        private CompletableFuture<JsonNode> upload;
        private long received;
        private boolean done;

        private UploadStream(StreamObserver<UploadAttachmentResponse> observer) {
            this.observer = observer;
        }

        @Override
        public void onNext(UploadAttachmentRequest frame) {
            if (done) {
                return;
            }
            try {
                switch (frame.getFrameCase()) {
                    case HEADER -> start(frame.getHeader());
                    case CHUNK -> {
                        requireStarted();
                        long limit = session.config().maxAttachmentBytes();
                        if (limit > 0 && received + frame.getChunk().size() > limit) {
                            throw invalid("the attachment is larger than the site's limit of "
                                    + limit + " bytes");
                        }
                        pipe.write(frame.getChunk(), upload);
                        received += frame.getChunk().size();
                        observer.onNext(UploadAttachmentResponse.newBuilder()
                                .setProgress(UploadAttachmentProgress.newBuilder()
                                        .setBytesReceived(received)).build());
                    }
                    case END -> finish();
                    case FRAME_NOT_SET -> throw invalid("frame is required");
                }
            } catch (Throwable t) {
                abort(t);
            }
        }

        private void requireStarted() {
            if (upload == null) {
                throw invalid("the first frame must be the header");
            }
        }

        private void start(UploadAttachmentHeader header) {
            if (upload != null) {
                throw invalid("the header was already sent");
            }
            Session target = session(header.getConnectionId());
            boolean byId = !header.getAttachmentId().isBlank();
            String path = WriteRequests.attachmentUploadPath(header.getContentId())
                    + (byId ? "/" + WriteRequests.pathId(header.getAttachmentId(), "attachment_id")
                            + "/data" : "");
            String fileName = requireId(header.getFileName(), "file_name");
            String mediaType = header.getMediaType().isBlank() ? "application/octet-stream"
                    : header.getMediaType();
            if ((fileName + mediaType).indexOf('\r') >= 0 || (fileName + mediaType).indexOf('\n') >= 0) {
                throw invalid("file_name and media_type must not contain line breaks");
            }
            Map<String, String> fields = new LinkedHashMap<>();
            if (!header.getComment().isEmpty()) {
                fields.put("comment", header.getComment());
            }
            fields.put("minorEdit", String.valueOf(header.getMinorEdit()));
            String method = !byId && header.getReplaceExisting() ? "PUT" : "POST";
            ChunkPipe body = new ChunkPipe();
            CompletableFuture<JsonNode> response =
                    new CompletableFuture<>();
            Thread.startVirtualThread(() -> {
                try {
                    response.complete(target.client().uploadMultipart(method, path, fields, fileName,
                            mediaType, body));
                } catch (Throwable t) {
                    response.completeExceptionally(t);
                }
            });
            session = target;
            pipe = body;
            upload = response;
        }

        private void finish() throws Exception {
            requireStarted();
            pipe.finish(upload);
            JsonNode stored;
            try {
                JsonNode answer = upload.get();
                stored = answer.path("results").isArray() ? answer.path("results").path(0) : answer;
            } catch (ExecutionException e) {
                if (e.getCause() instanceof ConfluenceApiException api
                        && api.status() == 500) {
                    throw Status.INTERNAL.withDescription("Confluence answered 500 to an upload of "
                            + received + " bytes; it answers this way to a file over the site's"
                            + " attachment size limit (" + ConfluenceConnectorConfig
                                    .ENV_MAX_ATTACHMENT_BYTES + " names that limit): "
                            + api.getMessage()).asRuntimeException();
                }
                throw e.getCause() instanceof Exception cause ? cause : e;
            }
            done = true;
            observer.onNext(UploadAttachmentResponse.newBuilder()
                    .setAttachment(requireValid(storedAttachment(session, stored))).build());
            observer.onCompleted();
        }

        private void abort(Throwable t) {
            done = true;
            if (pipe != null) {
                pipe.fail(new IOException("the upload was abandoned"));
            }
            fail(observer, t);
        }

        @Override
        public void onError(Throwable t) {
            done = true;
            if (pipe != null) {
                pipe.fail(new IOException("the client cancelled the upload"));
            }
        }

        @Override
        public void onCompleted() {
            if (!done) {
                abort(invalid("the stream ended before the end frame"));
            }
        }
    }

    /**
     * The attachment an upload stored: read back by id, or mapped from the
     * upload answer when it cannot be read back.
     */
    static Attachment storedAttachment(Session session, JsonNode stored)
            throws IOException, InterruptedException {
        String id = stored.path("id").asString("");
        for (String candidate : id.startsWith("att") ? List.of(id, id.substring(3)) : List.of(id)) {
            if (candidate.isEmpty()) {
                continue;
            }
            try {
                return session.mapper().toAttachment(
                        session.client().get("/api/v2/attachments/" + candidate));
            } catch (ConfluenceApiException e) {
                if (e.status() != 404) {
                    throw e;
                }
            }
        }
        JsonNode extensions = stored.path("extensions");
        return Attachment.newBuilder()
                .setId(id)
                .setTitle(stored.path("title").asString(""))
                .setMediaType(extensions.path("mediaType").asString(""))
                .setFileSize(extensions.path("fileSize").asLong(0))
                .setComment(extensions.path("comment").asString(""))
                .build();
    }
}
