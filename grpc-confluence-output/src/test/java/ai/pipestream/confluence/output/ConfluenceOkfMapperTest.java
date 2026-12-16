package ai.pipestream.confluence.output;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.OkfEntityMapper;
import com.google.protobuf.Any;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import java.util.ServiceLoader;
import org.junit.jupiter.api.Test;

/** Confluence entities of the new contract mapped for the OKF sink. */
class ConfluenceOkfMapperTest {

    private static final Timestamp READ_AT = Timestamp.newBuilder().setSeconds(1_765_000_000).build();

    private final ConfluenceOkfMapper mapper = new ConfluenceOkfMapper();

    private static Entity entity(String kind, String nativeId, Message payload) {
        return Entity.newBuilder().setRef(EntityRef.newBuilder().setConnectorId("confluence")
                .setConnectionId("conn-1").setKind(kind).setNativeId(nativeId)).setObservedAt(READ_AT)
                .setPayload(Any.pack(payload)).build();
    }

    @Test
    void anEntityMapsAsTheSameRecordDidOnTheSyncPath() {
        Page page = Page.newBuilder().setId("200").setTitle("Doc").setSpaceId("S1")
                .setWebUrl("https://example.invalid/wiki/pages/200").build();

        CatalogEntry entry = mapper.entry(entity("page", "200", page)).orElseThrow();

        CatalogEntry sync = ConfluenceCatalog.from(ConfluenceEntity.newBuilder().setEntityId("200").setPage(page)
                .setIngestedAt(READ_AT).build());
        assertThat(entry.path()).isEqualTo("pages/200.md").isEqualTo(sync.path());
        assertThat(entry.concept()).usingRecursiveComparison().isEqualTo(sync.concept());
        assertThat(entry.resourceBody()).isEqualTo(sync.resourceBody());
        assertThat(entry.targetUri()).isEqualTo("https://example.invalid/wiki/pages/200");
        assertThat(entry.concept().title()).contains("Doc");
    }

    @Test
    void everyKindTheConnectorDeclaresMaps() {
        assertThat(mapper.entry(entity("space", "S1", Space.newBuilder().setId("S1").setKey("ENG")
                .setName("Engineering").build()))).isPresent();
        assertThat(ConfluenceEntity.getDescriptor().getOneofs().getFirst().getFields())
                .allSatisfy(variant -> assertThat(mapper.entry(entity(variant.getName(), "X",
                        ConfluenceEntity.newBuilder().newBuilderForField(variant).build()))).isPresent());
    }

    @Test
    void aKindTheConnectorDoesNotDeclareMapsToNothingAndAWrongPayloadIsRefused() {
        assertThat(mapper.entry(entity("summary", "200/summary", Timestamp.getDefaultInstance()))).isEmpty();
        assertThatThrownBy(() -> mapper.entry(entity("page", "200", Timestamp.getDefaultInstance())))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Timestamp");
    }

    @Test
    void theMapperRegistersForTheOkfSink() {
        assertThat(ServiceLoader.load(OkfEntityMapper.class)).extracting(OkfEntityMapper::connectorId)
                .containsExactly("confluence");
    }
}
