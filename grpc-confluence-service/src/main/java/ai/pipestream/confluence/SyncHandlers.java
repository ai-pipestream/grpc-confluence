package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/** {@code Sync}. */
final class SyncHandlers extends ConfluenceHandlers {

    SyncHandlers(Shared shared) {
        super(shared);
    }

    /** A crawler over the process connection that emits to {@code sink}. */
    ConfluenceCrawler crawler(ChangeSink sink) {
        Session session = session();
        return new ConfluenceCrawler(session.config(), session.client(), sink, limits.crawlWorkers());
    }

    /** The space keys a Sync of {@code request} covers; empty = every space. */
    List<String> spaceScope(SyncRequest request) {
        if (!request.getSpaceKeysList().isEmpty()) {
            return request.getSpaceKeysList();
        }
        ConfluenceConnectorConfig config = session().config();
        return config.hasSpaceAllowlist() ? List.copyOf(config.spaces()) : List.of();
    }

    void sync(SyncRequest request, StreamObserver<SyncResponse> observer) {
        sync(request, observer, null);
    }

    /**
     * A Sync whose passes find deletes by absence against {@code inventory}
     * ({@link ConfluenceCrawler#reconcileWith}); {@code null} = none.
     */
    void sync(SyncRequest request, StreamObserver<SyncResponse> observer,
            ContentInventory inventory) {
        try {
            Session session = session();
            ConfluenceConnectorConfig effective = effectiveConfig(session.config(), request);
            Object lock = new Object();
            AtomicReference<String> runId = new AtomicReference<>("");
            List<ChangeSink> extras = new ArrayList<>();
            extras.add(observerSink(request, observer, lock, runId));
            if (ledgerSink != null) {
                // The ledger reconciles only on a full sweep, see below.
                extras.add(ledgerSink.boundTo(session.connectionId()));
            }
            if (downstream != null) {
                extras.add(downstream.forConnection(session.connectionId()));
            }
            ChangeSink sink = extras.size() == 1 ? extras.get(0) : new CompositeChangeSink(extras);
            ConfluenceCrawler crawler = new ConfluenceCrawler(effective, session.client(), sink,
                    limits.crawlWorkers());
            if (inventory != null) {
                crawler.reconcileWith(inventory);
            }
            String resumeCursor;
            if (request.getSinceCursor().isBlank()) {
                resumeCursor = crawler.crawl();
                // A crawl of a requested subset of spaces cannot prove
                // absence outside those spaces: only a crawl of all the
                // connection covers is a full sweep, which lets the
                // ledger soft-delete the rows it did not see and the
                // outputs drop the records it did not emit. A crawl
                // that emitted nothing at all proves nothing either.
                boolean fullSweep = request.getSpaceKeysList().isEmpty()
                        && !runId.get().isEmpty();
                sink.completeRun(runId.get(), fullSweep);
            } else {
                resumeCursor = crawler.crawlIncremental(request.getSinceCursor(),
                        request.getCqlChangeStep());
                // The outputs still write their end-of-run artifacts for
                // an incremental pass; nothing is reconciled.
                sink.completeRun(request.getSinceCursor(), false);
            }
            synchronized (lock) {
                observer.onNext(SyncResponse.newBuilder().setResumeCursor(resumeCursor).build());
                observer.onCompleted();
            }
        } catch (Throwable t) {
            fail(observer, t);
        }
    }

    /** The connection's config, narrowed to the spaces the request names. */
    private static ConfluenceConnectorConfig effectiveConfig(ConfluenceConnectorConfig config, SyncRequest request) {
        if (request.getSpaceKeysList().isEmpty()) {
            return config;
        }
        return new ConfluenceConnectorConfig(config.baseUrl(), config.email(), config.apiToken(),
                request.getSpaceKeysList(), config.pageSize(), config.bodyFormat(), config.maxAttachmentBytes());
    }

    /**
     * The sink that sends a Sync's changes and snapshots to its caller, under
     * {@code lock}; it keeps the cursor of the first change in {@code runId}.
     */
    private static ChangeSink observerSink(SyncRequest request, StreamObserver<SyncResponse> observer, Object lock,
            AtomicReference<String> runId) {
        return new ChangeSink() {
            @Override
            public void emit(ConfluenceChange change) {
                runId.compareAndSet("", change.getCursor());
                ConfluenceChange out = request.getIncludeBodies() ? change : stripBodies(change);
                VALIDATOR.requireValid(out);
                synchronized (lock) {
                    observer.onNext(SyncResponse.newBuilder().setChange(out).build());
                }
            }

            @Override
            public void snapshot(ConfluenceSnapshot snapshot) {
                VALIDATOR.requireValid(snapshot);
                synchronized (lock) {
                    observer.onNext(SyncResponse.newBuilder().setSnapshot(snapshot).build());
                }
            }
        };
    }

    static ConfluenceChange stripBodies(ConfluenceChange change) {
        ConfluenceEntity entity = change.getEntity();
        ConfluenceEntity stripped = switch (entity.getEntityCase()) {
            case PAGE -> entity.toBuilder()
                    .setPage(entity.getPage().toBuilder().clearBody()).build();
            case BLOG_POST -> entity.toBuilder()
                    .setBlogPost(entity.getBlogPost().toBuilder().clearBody()).build();
            case COMMENT -> entity.toBuilder()
                    .setComment(entity.getComment().toBuilder().clearBody()).build();
            default -> entity;
        };
        return stripped == entity ? change : change.toBuilder().setEntity(stripped).build();
    }
}
