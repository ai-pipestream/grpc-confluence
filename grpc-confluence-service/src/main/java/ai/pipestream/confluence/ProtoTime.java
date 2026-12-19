package ai.pipestream.confluence;

import com.google.protobuf.Timestamp;

import java.time.Instant;

/** Conversions between {@link Instant} and protobuf {@link Timestamp}. */
final class ProtoTime {

    private ProtoTime() {
    }

    /**
     * The timestamp of an instant.
     *
     * @param instant the instant
     * @return the same point in time as a protobuf timestamp
     */
    static Timestamp timestamp(Instant instant) {
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
    }
}
