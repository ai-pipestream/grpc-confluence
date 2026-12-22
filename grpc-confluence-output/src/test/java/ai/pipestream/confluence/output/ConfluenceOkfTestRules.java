package ai.pipestream.confluence.output;

import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.OkfEntries;
import ai.pipestream.okf.OkfPluginWriter;
import ai.pipestream.okf.OkfRules;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;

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
        return OkfEntries.catalogEntry(rules().entry(entity, content, NOW).orElseThrow());
    }
}
