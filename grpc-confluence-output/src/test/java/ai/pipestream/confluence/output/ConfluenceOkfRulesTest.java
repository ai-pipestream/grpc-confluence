package ai.pipestream.confluence.output;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.Body;
import ai.pipestream.confluence.v1.BodyType;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ContentProperty;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.PropertyKey;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceProperty;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.OkfEntries;
import ai.pipestream.okf.OkfPluginWriter;
import ai.pipestream.okf.OkfRules;
import ai.pipestream.okf.OkfYaml;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The OKF rule file maps every Confluence entity as {@link ConfluenceCatalog} maps its sync.v1 record. */
class ConfluenceOkfRulesTest {

    private static final Timestamp READ_AT = Timestamp.newBuilder().setSeconds(1_765_000_000).setNanos(5_000_000)
            .build();
    private static final Timestamp NOW = Timestamp.newBuilder().setSeconds(1_766_000_000).build();

    private static OkfRules rules;

    @BeforeAll
    static void load(@TempDir Path plugins) throws Exception {
        rules = OkfPluginWriter.write(Path.of("src/main/okf/confluence.okf.txtpb"),
                ConfluenceEntity.getDescriptor().getFile(), plugins);
    }

    private static Body body(String view, String storage, String adf) {
        return Body.newBuilder().setView(BodyType.newBuilder().setValue(view))
                .setStorage(BodyType.newBuilder().setValue(storage))
                .setAtlasDocFormat(BodyType.newBuilder().setValue(adf)).build();
    }

    private static List<Label> labels() {
        return List.of(Label.newBuilder().setId("L1").setName("release").build(),
                Label.newBuilder().setId("L2").setName(" ").build(),
                Label.newBuilder().setId("L3").setName(" notes ").build());
    }

    @Test
    void pagesMatch() {
        Page page = Page.newBuilder().setId("200").setTitle("Doc").setSpaceId("S1").setParentId("100")
                .setAuthorId("u1").setWebUrl("https://example.invalid/wiki/pages/200").addAllLabels(labels())
                .setBody(body("<p>view</p>", "<p>storage</p>", "")).build();
        same("200", ConfluenceEntity.newBuilder().setPage(page));
        same("200", ConfluenceEntity.newBuilder().setPage(page.toBuilder().setBody(body("", "<p>storage</p>", ""))));
        same("200", ConfluenceEntity.newBuilder().setPage(page.toBuilder().setBody(body(" ", "", "{\"type\":\"doc\"}"))));
        same("200", ConfluenceEntity.newBuilder().setPage(page.toBuilder().clearBody().clearWebUrl()));
        same("", ConfluenceEntity.newBuilder().setPage(Page.getDefaultInstance()));
    }

    @Test
    void blogPostsAndCommentsMatch() {
        same("300", ConfluenceEntity.newBuilder().setBlogPost(BlogPost.newBuilder().setId("300").setTitle("News")
                .setSpaceId("S1").setAuthorId("u2").setWebUrl("https://example.invalid/wiki/blog/300")
                .addAllLabels(labels()).setBody(body("<p>news</p>", "", ""))));
        same("300", ConfluenceEntity.newBuilder().setBlogPost(BlogPost.newBuilder().setId("300")));
        same("400", ConfluenceEntity.newBuilder().setComment(Comment.newBuilder().setId("400").setTitle("Re: Doc")
                .setPageId("200").setWebUrl("https://example.invalid/wiki/comments/400")
                .setBody(body("", "<p>reply</p>", ""))));
        same("401", ConfluenceEntity.newBuilder().setComment(Comment.newBuilder().setId("401").setBlogPostId("300")));
    }

    @Test
    void attachmentsMatchFetchedOrNot() {
        Attachment attachment = Attachment.newBuilder().setId("att1").setTitle("diagram.png").setPageId("200")
                .setBlogPostId("").setFileId("f1").setMediaType("image/png").setMediaTypeDescription("PNG Image")
                .setFileSize(1234).setDownloadUrl("https://example.invalid/download/att1")
                .setWebUrl("https://example.invalid/wiki/att1").setComment("Architecture").addAllLabels(labels())
                .build();
        same("att1", ConfluenceEntity.newBuilder().setAttachment(attachment));
        same("att1", ConfluenceEntity.newBuilder().setAttachment(attachment.toBuilder()
                .setContent(ByteString.copyFromUtf8("png bytes"))));
        same("att1", ConfluenceEntity.newBuilder().setAttachment(attachment.toBuilder().clearMediaType()
                .clearDownloadUrl().clearComment().setContent(ByteString.copyFromUtf8("bytes"))));
        same("att2", ConfluenceEntity.newBuilder().setAttachment(Attachment.newBuilder().setId("att2")
                .setContent(ByteString.EMPTY)));
    }

    @Test
    void spacesLabelsAndPropertiesMatch() {
        same("S1", ConfluenceEntity.newBuilder().setSpace(Space.newBuilder().setId("S1").setKey("ENG")
                .setName("Engineering").setHomepageId("100").setWebUrl("https://example.invalid/wiki/spaces/ENG")
                .addAllLabels(labels())));
        same("S2", ConfluenceEntity.newBuilder().setSpace(Space.newBuilder().setId("S2").setKey("OPS")));
        same("S3", ConfluenceEntity.newBuilder().setSpace(Space.newBuilder().setId("S3")));
        same("L1", ConfluenceEntity.newBuilder().setLabel(Label.newBuilder().setId("L1").setName("release")
                .setPrefix("global")));
        same("P1", ConfluenceEntity.newBuilder().setContentProperty(ContentProperty.newBuilder().setId("P1")
                .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey("my-key")));
        same("P2", ConfluenceEntity.newBuilder().setContentProperty(ContentProperty.newBuilder().setId("P2")
                .setKey(PropertyKey.PROPERTY_KEY_EDITOR)));
        same("SP1", ConfluenceEntity.newBuilder().setSpaceProperty(SpaceProperty.newBuilder().setId("SP1")));
    }

    @Test
    void everyOtherKindMatchesAsAGenericEntry() {
        for (FieldDescriptor variant : ConfluenceEntity.getDescriptor().getOneofs().getFirst().getFields()) {
            ConfluenceEntity.Builder record = ConfluenceEntity.newBuilder();
            record.setField(variant, record.newBuilderForField(variant).build());
            same("x/" + variant.getName(), record);
        }
    }

    @Test
    void kindsOutsideTheEntityAreNotWritten() {
        assertThat(rules.entry(entity("summary", "200/summary", Timestamp.getDefaultInstance()), NOW)).isEmpty();
        assertThat(rules.kinds()).hasSize(ConfluenceEntity.getDescriptor().getOneofs().getFirst().getFieldCount());
    }

    /** Maps the record's variant through the rules and through ConfluenceCatalog and compares the results. */
    private static void same(String nativeId, ConfluenceEntity.Builder record) {
        record.setEntityId(nativeId).setIngestedAt(READ_AT);
        FieldDescriptor variant = record.getOneofFieldDescriptor(
                ConfluenceEntity.getDescriptor().getOneofs().getFirst());
        Entity entity = entity(variant.getName(), nativeId, (Message) record.getField(variant));

        CatalogEntry mapped = OkfEntries.catalogEntry(rules.entry(entity, NOW).orElseThrow());
        CatalogEntry expected = ConfluenceCatalog.from(record.build());

        assertThat(mapped.path()).as("path of %s", variant.getName()).isEqualTo(expected.path());
        assertThat(mapped.targetUri()).as("target of %s", variant.getName()).isEqualTo(expected.targetUri());
        assertThat(mapped.mediaType()).as("media type of %s", variant.getName()).isEqualTo(expected.mediaType());
        assertThat(mapped.kind()).as("kind of %s", variant.getName()).isEqualTo(expected.kind());
        assertThat(mapped.capture()).as("capture of %s", variant.getName()).isEqualTo(expected.capture());
        assertThat(mapped.resourceBody()).as("resource of %s", variant.getName()).isEqualTo(expected.resourceBody());
        assertThat(OkfYaml.render(mapped.concept())).as("concept of %s", variant.getName())
                .isEqualTo(OkfYaml.render(expected.concept()));
    }

    private static Entity entity(String kind, String nativeId, Message payload) {
        return Entity.newBuilder().setRef(EntityRef.newBuilder().setConnectorId("confluence")
                .setConnectionId("conn-1").setKind(kind).setNativeId(nativeId)).setObservedAt(READ_AT)
                .setPayload(Any.pack(payload)).build();
    }
}
