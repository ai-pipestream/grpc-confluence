package ai.pipestream.confluence;

import ai.pipestream.integration.v1.WriteReceipt;
import io.grpc.Status;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * The receipts of the writes that ran under an idempotency key, kept in
 * memory: a second write of a connection with the same key is answered with
 * the first one's receipt and not run again. A failed write keeps no record.
 */
final class WriteDedupe {

    /** The keys kept before the oldest is dropped. */
    static final int DEFAULT_CAPACITY = 10_000;

    /** A write that runs once. */
    @FunctionalInterface
    interface Write {
        /**
         * Makes the write.
         *
         * @return its receipt
         * @throws Exception when the write fails
         */
        WriteReceipt run() throws Exception;
    }

    private record Key(String connectionId, String idempotencyKey) {
    }

    private record Entry(String digest, CompletableFuture<WriteReceipt> receipt) {
    }

    private final Map<Key, Entry> entries;

    /**
     * Creates the record.
     *
     * @param capacity the keys kept before the oldest is dropped
     */
    WriteDedupe(int capacity) {
        this.entries = new LinkedHashMap<>() {
            @java.io.Serial
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(Map.Entry<Key, Entry> eldest) {
                return size() > capacity;
            }
        };
    }

    /**
     * Runs a write unless one with its key already ran or is running.
     *
     * @param connectionId the connection the write names
     * @param idempotencyKey the caller's key
     * @param digest what the write asks for; a key is bound to the first digest it ran with
     * @param write the write
     * @return the receipt; {@code replayed} when it is the receipt of an earlier write
     * @throws Exception when the write fails, or {@link ConfluenceWrite.Refused}
     *         when the key was used for another write
     */
    WriteReceipt run(String connectionId, String idempotencyKey, String digest, Write write) throws Exception {
        Key key = new Key(connectionId, idempotencyKey);
        while (true) {
            Entry mine = new Entry(digest, new CompletableFuture<>());
            Entry first;
            synchronized (entries) {
                first = entries.putIfAbsent(key, mine);
            }
            if (first == null) {
                try {
                    WriteReceipt receipt = write.run();
                    mine.receipt().complete(receipt);
                    return receipt;
                } catch (Throwable t) {
                    synchronized (entries) {
                        entries.remove(key, mine);
                    }
                    mine.receipt().completeExceptionally(t);
                    throw t;
                }
            }
            if (!first.digest().equals(digest)) {
                throw new ConfluenceWrite.Refused(Status.Code.INVALID_ARGUMENT, "", "idempotency_key "
                        + idempotencyKey + " was used for another write of this connection");
            }
            try {
                return first.receipt().get().toBuilder().setReplayed(true).build();
            } catch (ExecutionException e) {
                // The write that held the key failed and left no record: this one runs.
            }
        }
    }
}
