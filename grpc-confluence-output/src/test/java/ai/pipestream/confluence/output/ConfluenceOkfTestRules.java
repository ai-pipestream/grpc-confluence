package ai.pipestream.confluence.output;

import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.MeasuredContent;
import ai.pipestream.okf.OkfEntries;
import ai.pipestream.okf.OkfPluginWriter;
import ai.pipestream.okf.OkfRules;
import ai.pipestream.okf.v1.OkfContent;
import ai.pipestream.okf.v1.OkfEntry;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** The Confluence OKF rule file, compiled once, and entries mapped through it. */
final class ConfluenceOkfTestRules {

    /** When the entries are kept. */
    static final Timestamp NOW = Timestamp.newBuilder().setSeconds(1_766_000_000).build();

    private static OkfRules rules;

    private ConfluenceOkfTestRules() {
    }

    /** The rules of {@code src/main/okf/confluence.okf.txtpb}. */
    static synchronized OkfRules rules() {
        if (rules == null) {
            try {
                Path plugins = Files.createTempDirectory("confluence-okf");
                rules = OkfPluginWriter.write(Path.of("src/main/okf/confluence.okf.txtpb"),
                        ConfluenceEntity.getDescriptor().getFile(), plugins);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
        return rules;
    }

    /** The entry the rules map {@code record} to, as a kind of its set variant, without content. */
    static CatalogEntry entry(ConfluenceEntity record) {
        return entry(record, ByteString.EMPTY);
    }

    /** The entry the rules map {@code record} with its content bytes to, as a kind of its set variant. */
    static CatalogEntry entry(ConfluenceEntity record, ByteString content) {
        FieldDescriptor variant = record.getOneofFieldDescriptor(
                ConfluenceEntity.getDescriptor().getOneofs().getFirst());
        Entity entity = Entity.newBuilder().setRef(EntityRef.newBuilder().setConnectorId("confluence")
                        .setConnectionId("conn-1").setKind(variant.getName()).setNativeId(record.getEntityId()))
                .setObservedAt(record.getIngestedAt())
                .setPayload(Any.pack((Message) record.getField(variant))).build();
        return entry(rules(), entity, content, NOW);
    }

    /** The entry {@code rules} map {@code entity} to, with the content bytes the sink read; none when empty. */
    static CatalogEntry entry(OkfRules rules, Entity entity, ByteString content, Timestamp now) {
        if (content.isEmpty()) {
            return OkfEntries.catalogEntry(rules.entry(entity, now).orElseThrow());
        }
        OkfContent read = OkfContent.newBuilder().setSizeBytes(content.size())
                .setSha256(sha256(content)).build();
        OkfEntry entry = rules.entry(entity, read, now).orElseThrow();
        return entry.hasResourceContent()
                ? OkfEntries.catalogEntry(entry, MeasuredContent.of(content.toByteArray()))
                : OkfEntries.catalogEntry(entry);
    }

    private static String sha256(ByteString bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
