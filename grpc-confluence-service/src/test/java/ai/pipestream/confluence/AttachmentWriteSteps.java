package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.Arrays;

/** The write steps of attachments, uploads and attachment properties. */
final class AttachmentWriteSteps extends WriteSteps {

    AttachmentWriteSteps(WriteSteps shared) {
        super(shared);
    }

    private static final int LARGE_UPLOAD_BYTES = 5 * 1024 * 1024;
    private static final int UPLOAD_CHUNK_BYTES = 256 * 1024;

    void attachments(Page page) {
        AtomicReference<Attachment> small = new AtomicReference<>();
        byte[] smallBytes = ("hello live write " + run + "\n").getBytes(StandardCharsets.UTF_8);
        step("UploadAttachment", "UploadAttachment (small)", () -> {
            Attachment attachment = upload(page.getId(), run + ".txt", "text/plain", smallBytes, false);
            small.set(attachment);
            check(Arrays.equals(download(attachment.getId()), smallBytes),
                    "the bytes read back differ");
            return "attachment " + attachment.getId() + "; " + smallBytes.length + " bytes identical";
        });
        step("UploadAttachment", "UploadAttachment (multi-MB, streamed)", () -> {
            byte[] large = new byte[LARGE_UPLOAD_BYTES];
            new Random(42).nextBytes(large);
            Attachment attachment = upload(page.getId(), run + ".bin", "application/octet-stream",
                    large, false);
            check(sha256(download(attachment.getId())).equals(sha256(large)),
                    "the SHA-256 of the bytes read back differs");
            return "attachment " + attachment.getId() + "; " + large.length + " bytes, SHA-256 identical";
        });
        if (backend.oversizeBytes() > 0) {
            step("UploadAttachment", OVERSIZE_STEP, () -> {
                // Not recorded: a replay would have to produce the same bytes again.
                backend.tape().mute(true);
                try {
                    return refusedAsTooLarge(page.getId(), run + "-oversize.bin", backend.oversizeBytes());
                } finally {
                    backend.tape().mute(false);
                }
            });
        }
        step("UploadAttachment", "UploadAttachment (replace_existing adds a version)", () -> {
            require(small.get(), "no attachment was uploaded");
            byte[] next = ("second version " + run + "\n").getBytes(StandardCharsets.UTF_8);
            Attachment attachment = upload(page.getId(), run + ".txt", "text/plain", next, true);
            check(Arrays.equals(download(attachment.getId()), next),
                    "the bytes read back differ");
            return "attachment " + attachment.getId() + " version " + attachment.getVersion().getNumber();
        });
        step("DeleteAttachment", "DeleteAttachment (trash, then purge)", () -> {
            Attachment attachment = require(small.get(), "no attachment was uploaded");
            stub().deleteAttachment(DeleteAttachmentRequest.newBuilder().setId(attachment.getId()).build());
            if (backend.nonAdmin()) {
                return purgeTrashed("attachment " + attachment.getId(), () -> stub().deleteAttachment(
                        DeleteAttachmentRequest.newBuilder().setId(attachment.getId()).setPurge(true).build()));
            }
            String purge;
            try {
                stub().deleteAttachment(DeleteAttachmentRequest.newBuilder().setId(attachment.getId())
                        .setPurge(true).build());
                purge = "purged";
            } catch (StatusRuntimeException e) {
                leftInTrash("attachment " + attachment.getId(), e);
                purge = "purge answered " + describe(e);
            }
            return "trashed; " + purge;
        });
    }

    void attachmentProperties(Page page) {
        AtomicReference<Attachment> current = new AtomicReference<>();
        byte[] first = ("attachment properties " + run + "\n").getBytes(StandardCharsets.UTF_8);
        String renamed = run + "-renamed.txt";
        step("UpdateAttachmentProperties", "UpdateAttachmentProperties (file name and comment)", () -> {
            Attachment uploaded = upload(page.getId(), run + "-properties.txt", "text/plain", first, false);
            Attachment updated = stub().updateAttachmentProperties(UpdateAttachmentPropertiesRequest
                    .newBuilder().setContentId(page.getId()).setAttachmentId(uploaded.getId())
                    .setExpectedVersion(uploaded.getVersion().getNumber()).setTitle(renamed)
                    .setComment("renamed by the live write run").build()).getAttachment();
            check(updated.getId().equals(uploaded.getId()), "another attachment was answered: "
                    + updated.getId());
            current.set(updated);
            Attachment read = stub().getAttachment(GetAttachmentRequest.newBuilder()
                    .setId(uploaded.getId()).build()).getAttachment();
            check(read.getTitle().equals(renamed), "the file name read back is " + read.getTitle());
            check(read.getComment().equals("renamed by the live write run"),
                    "the comment read back is " + read.getComment());
            check(Arrays.equals(download(uploaded.getId()), first), "the bytes changed");
            current.set(read);
            return "file name and comment read back; version " + uploaded.getVersion().getNumber()
                    + " -> " + read.getVersion().getNumber();
        });
        step("UploadAttachment", "UploadAttachment (attachment_id adds a version)", () -> {
            Attachment attachment = require(current.get(), "no attachment was renamed");
            byte[] next = ("second version by id " + run + "\n").getBytes(StandardCharsets.UTF_8);
            Attachment replaced = upload(page.getId(), renamed, "text/plain", next, false,
                    attachment.getId());
            check(replaced.getId().equals(attachment.getId()), "another attachment was answered: "
                    + replaced.getId());
            check(replaced.getVersion().getNumber() > attachment.getVersion().getNumber(),
                    "the version is still " + replaced.getVersion().getNumber());
            check(Arrays.equals(download(attachment.getId()), next),
                    "the bytes read back differ");
            return "version " + attachment.getVersion().getNumber() + " -> "
                    + replaced.getVersion().getNumber() + "; bytes identical";
        });
    }

    private byte[] download(String attachmentId) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        stub().downloadAttachment(DownloadAttachmentRequest.newBuilder().setId(attachmentId).build())
                .forEachRemaining(part -> bytes.writeBytes(part.getData().toByteArray()));
        return bytes.toByteArray();
    }

    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private Attachment upload(String contentId, String fileName, String mediaType, byte[] bytes,
            boolean replace) throws Exception {
        return upload(contentId, fileName, mediaType, bytes, replace, "");
    }

    /** Uploads {@code bytes}; a non-empty {@code attachmentId} names the attachment to add a version to. */
    private Attachment upload(String contentId, String fileName, String mediaType, byte[] bytes,
            boolean replace, String attachmentId) throws Exception {
        List<UploadAttachmentResponse> events = new ArrayList<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        StreamObserver<UploadAttachmentRequest> frames = ConfluenceServiceGrpc.newStub(channel)
                .uploadAttachment(collector(events, failure, done));
        frames.onNext(UploadAttachmentRequest.newBuilder().setHeader(UploadAttachmentHeader.newBuilder()
                .setContentId(contentId).setFileName(fileName).setMediaType(mediaType)
                .setComment("live write run").setMinorEdit(true).setReplaceExisting(replace)
                .setAttachmentId(attachmentId)).build());
        for (int from = 0; from < bytes.length; from += UPLOAD_CHUNK_BYTES) {
            frames.onNext(UploadAttachmentRequest.newBuilder().setChunk(ByteString.copyFrom(bytes, from,
                    Math.min(UPLOAD_CHUNK_BYTES, bytes.length - from))).build());
        }
        frames.onNext(UploadAttachmentRequest.newBuilder()
                .setEnd(UploadAttachmentEnd.getDefaultInstance()).build());
        frames.onCompleted();
        check(done.await(10, TimeUnit.MINUTES), "the upload did not finish in time");
        if (failure.get() != null) {
            throw Status.fromThrowable(failure.get()).asRuntimeException();
        }
        synchronized (events) {
            UploadAttachmentResponse last = events.getLast();
            check(last.hasAttachment(), "the upload did not end with the attachment");
            long acknowledged = events.size() < 2 ? 0
                    : events.get(events.size() - 2).getProgress().getBytesReceived();
            check(acknowledged == bytes.length, "progress acknowledged " + acknowledged + " of "
                    + bytes.length + " bytes");
            return last.getAttachment();
        }
    }

    /** Streams {@code size} bytes as an attachment and expects the upload to fail as too large. */
    private String refusedAsTooLarge(String contentId, String fileName, long size) throws Exception {
        List<UploadAttachmentResponse> events = new ArrayList<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        StreamObserver<UploadAttachmentRequest> frames = ConfluenceServiceGrpc.newStub(channel)
                .uploadAttachment(collector(events, failure, done));
        frames.onNext(UploadAttachmentRequest.newBuilder().setHeader(UploadAttachmentHeader.newBuilder()
                .setContentId(contentId).setFileName(fileName).setMediaType("application/octet-stream")
                .setComment("live write run").setMinorEdit(true)).build());
        byte[] chunk = new byte[UPLOAD_CHUNK_BYTES];
        Random random = new Random(7);
        long sent = 0;
        int frame = 0;
        while (sent < size && done.getCount() > 0) {
            int length = (int) Math.min(chunk.length, size - sent);
            random.nextBytes(chunk);
            frames.onNext(UploadAttachmentRequest.newBuilder()
                    .setChunk(ByteString.copyFrom(chunk, 0, length)).build());
            sent += length;
            frame++;
            // Stay a few frames ahead of what the service has taken, no more.
            long waitUntil = System.nanoTime() + TimeUnit.MINUTES.toNanos(5);
            while (done.getCount() > 0 && System.nanoTime() < waitUntil) {
                synchronized (events) {
                    if (events.size() >= frame - 8) {
                        break;
                    }
                }
                Thread.sleep(5);
            }
        }
        if (done.getCount() > 0) {
            frames.onNext(UploadAttachmentRequest.newBuilder()
                    .setEnd(UploadAttachmentEnd.getDefaultInstance()).build());
            frames.onCompleted();
        }
        check(done.await(10, TimeUnit.MINUTES), "the upload did not finish in time");
        check(failure.get() != null, "the site stored an upload of " + size
                + " bytes; its limit is higher than that");
        Status status = Status.fromThrowable(failure.get());
        check(status.getCode() == Status.Code.INTERNAL && String.valueOf(status.getDescription())
                        .contains(ConfluenceConnectorConfig.ENV_MAX_ATTACHMENT_BYTES),
                "expected the size-limit error, got " + status.getCode() + " " + status.getDescription());
        return "refused after " + sent + " of " + size + " bytes: " + status.getCode();
    }
}
