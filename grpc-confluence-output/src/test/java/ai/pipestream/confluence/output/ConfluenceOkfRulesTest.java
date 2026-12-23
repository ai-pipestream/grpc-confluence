package ai.pipestream.confluence.output;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import ai.pipestream.confluence.v1.AdfBlockCardAttrs;
import ai.pipestream.confluence.v1.AdfDateAttrs;
import ai.pipestream.confluence.v1.AdfDocument;
import ai.pipestream.confluence.v1.AdfEmojiAttrs;
import ai.pipestream.confluence.v1.AdfExpandAttrs;
import ai.pipestream.confluence.v1.AdfInlineCardAttrs;
import ai.pipestream.confluence.v1.AdfMentionAttrs;
import ai.pipestream.confluence.v1.AdfNode;
import ai.pipestream.confluence.v1.AdfNodeType;
import ai.pipestream.confluence.v1.AdfStatusAttrs;
import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.Body;
import ai.pipestream.confluence.v1.BodyType;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ContentProperty;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.PropertyEntry;
import ai.pipestream.confluence.v1.PropertyKey;
import ai.pipestream.confluence.v1.PropertyObject;
import ai.pipestream.confluence.v1.PropertyValue;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceProperty;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.MeasuredContent;
import ai.pipestream.okf.OkfEntries;
import ai.pipestream.okf.OkfPluginWriter;
import ai.pipestream.okf.OkfRules;
import ai.pipestream.okf.OkfYaml;
import ai.pipestream.okf.v1.OkfEntry;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The OKF rule file maps every Confluence entity kind to the entry in its golden file. */
class ConfluenceOkfRulesTest {

    private static final Timestamp READ_AT = Timestamp.newBuilder().setSeconds(1_765_000_000).setNanos(5_000_000)
            .build();
    private static final Timestamp NOW = Timestamp.newBuilder().setSeconds(1_766_000_000).build();

    private static final Path GOLDEN = Path.of("src/test/resources/okf-golden");

    private static OkfRules rules;

    @BeforeAll
    static void load(@TempDir Path plugins) throws Exception {
        rules = OkfPluginWriter.write(Path.of("src/main/okf/confluence.okf.txtpb"),
                ConfluenceEntity.getDescriptor().getFile(), plugins);
    }

    private static Body body(String view, String storage) {
        return Body.newBuilder().setView(BodyType.newBuilder().setValue(view))
                .setStorage(BodyType.newBuilder().setValue(storage)).build();
    }

    /** An ADF document with a heading, a hard break, and the inline nodes whose label is their text. */
    private static AdfDocument adf() {
        AdfNode heading = block(AdfNodeType.ADF_NODE_TYPE_HEADING, text("Title"));
        AdfNode paragraph = block(AdfNodeType.ADF_NODE_TYPE_PARAGRAPH, text("first"),
                AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_HARD_BREAK).build(), text("line"));
        AdfNode labels = block(AdfNodeType.ADF_NODE_TYPE_PARAGRAPH,
                AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_MENTION)
                        .setMention(AdfMentionAttrs.newBuilder().setId("acc-1").setText("@Ada")).build(), text(" "),
                AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_STATUS)
                        .setStatus(AdfStatusAttrs.newBuilder().setText("DONE").setColor("green")).build(), text(" "),
                AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_DATE)
                        .setDate(AdfDateAttrs.newBuilder().setTimestamp("1700000000000")).build(), text(" "),
                AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_MENTION)
                        .setMention(AdfMentionAttrs.newBuilder().setId("acc-2")).build(), text(" "),
                AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_EMOJI)
                        .setEmoji(AdfEmojiAttrs.newBuilder().setShortName(":ok:")).build(), text(" "),
                AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_INLINE_CARD)
                        .setInlineCard(AdfInlineCardAttrs.newBuilder().setData(PropertyValue.newBuilder()
                                .setObjectValue(PropertyObject.newBuilder()
                                        .addEntries(entry("@type", "Document"))
                                        .addEntries(entry("url", "https://example.invalid/plan"))
                                        .addEntries(entry("name", "Plan"))))).build());
        AdfNode list = block(AdfNodeType.ADF_NODE_TYPE_BULLET_LIST,
                block(AdfNodeType.ADF_NODE_TYPE_LIST_ITEM, block(AdfNodeType.ADF_NODE_TYPE_PARAGRAPH, text("one"))),
                block(AdfNodeType.ADF_NODE_TYPE_LIST_ITEM, block(AdfNodeType.ADF_NODE_TYPE_PARAGRAPH, text("two"))));
        AdfNode expand = AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_EXPAND)
                .setExpand(AdfExpandAttrs.newBuilder().setTitle("More"))
                .addContent(block(AdfNodeType.ADF_NODE_TYPE_PARAGRAPH, text("hidden"))).build();
        AdfNode card = AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_BLOCK_CARD)
                .setBlockCard(AdfBlockCardAttrs.newBuilder().setUrl("https://example.invalid/card")).build();
        return AdfDocument.newBuilder().setVersion(1).addContent(heading).addContent(paragraph).addContent(labels)
                .addContent(list).addContent(expand).addContent(card).build();
    }

    private static AdfNode block(AdfNodeType type, AdfNode... content) {
        return AdfNode.newBuilder().setType(type).addAllContent(List.of(content)).build();
    }

    private static AdfNode text(String text) {
        return AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_TEXT).setText(text).build();
    }

    private static PropertyEntry entry(String key, String value) {
        return PropertyEntry.newBuilder().setKey(key).setValue(PropertyValue.newBuilder().setStringValue(value)).build();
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
                .setBody(body("<p>view</p>", "<p>storage</p>")).build();
        same("page", "200", ConfluenceEntity.newBuilder().setPage(page));
        same("page-storage-body", "200", ConfluenceEntity.newBuilder().setPage(page.toBuilder().setBody(body("", "<p>storage</p>"))));
        same("page-adf-body", "200", ConfluenceEntity.newBuilder().setPage(page.toBuilder().setBody(body(" ", "").toBuilder().setAtlasDocFormat(adf()).build())));
        same("page-no-body-no-url", "200", ConfluenceEntity.newBuilder().setPage(page.toBuilder().clearBody().clearWebUrl()));
        same("page-empty", "", ConfluenceEntity.newBuilder().setPage(Page.getDefaultInstance()));
    }

    @Test
    void blogPostsAndCommentsMatch() {
        same("blog-post", "300", ConfluenceEntity.newBuilder().setBlogPost(BlogPost.newBuilder().setId("300").setTitle("News")
                .setSpaceId("S1").setAuthorId("u2").setWebUrl("https://example.invalid/wiki/blog/300")
                .addAllLabels(labels()).setBody(body("<p>news</p>", ""))));
        same("blog-post-empty", "300", ConfluenceEntity.newBuilder().setBlogPost(BlogPost.newBuilder().setId("300")));
        same("comment-on-page", "400", ConfluenceEntity.newBuilder().setComment(Comment.newBuilder().setId("400").setTitle("Re: Doc")
                .setPageId("200").setWebUrl("https://example.invalid/wiki/comments/400")
                .setBody(body("", "<p>reply</p>"))));
        same("comment-on-blog-post", "401", ConfluenceEntity.newBuilder().setComment(Comment.newBuilder().setId("401").setBlogPostId("300")));
    }

    @Test
    void attachmentsMatchFetchedOrNot() {
        Attachment attachment = Attachment.newBuilder().setId("att1").setTitle("diagram.png").setPageId("200")
                .setBlogPostId("").setFileId("f1").setMediaType("image/png").setMediaTypeDescription("PNG Image")
                .setFileSize(1234).setDownloadUrl("https://example.invalid/download/att1")
                .setWebUrl("https://example.invalid/wiki/att1").setComment("Architecture").addAllLabels(labels())
                .build();
        same("attachment-not-fetched", "att1", ConfluenceEntity.newBuilder().setAttachment(attachment));
        same("attachment-fetched", "att1", ConfluenceEntity.newBuilder().setAttachment(attachment),
                ByteString.copyFromUtf8("png bytes"));
        same("attachment-fetched-plain", "att1", ConfluenceEntity.newBuilder().setAttachment(attachment.toBuilder().clearMediaType()
                .clearDownloadUrl().clearComment()), ByteString.copyFromUtf8("bytes"));
        same("attachment-empty-content", "att2", ConfluenceEntity.newBuilder().setAttachment(Attachment.newBuilder().setId("att2")));
        assertThat(rules.readsContent("attachment")).as("the sink reads the bytes a crawl only refers to").isTrue();
        assertThat(rules.readsContent("page")).isFalse();
    }

    @Test
    void spacesLabelsAndPropertiesMatch() {
        same("space", "S1", ConfluenceEntity.newBuilder().setSpace(Space.newBuilder().setId("S1").setKey("ENG")
                .setName("Engineering").setHomepageId("100").setWebUrl("https://example.invalid/wiki/spaces/ENG")
                .addAllLabels(labels())));
        same("space-key-only", "S2", ConfluenceEntity.newBuilder().setSpace(Space.newBuilder().setId("S2").setKey("OPS")));
        same("space-id-only", "S3", ConfluenceEntity.newBuilder().setSpace(Space.newBuilder().setId("S3")));
        same("label", "L1", ConfluenceEntity.newBuilder().setLabel(Label.newBuilder().setId("L1").setName("release")
                .setPrefix("global")));
        same("content-property-custom", "P1", ConfluenceEntity.newBuilder().setContentProperty(ContentProperty.newBuilder().setId("P1")
                .setKey(PropertyKey.PROPERTY_KEY_CUSTOM).setCustomKey("my-key")));
        same("content-property-editor", "P2", ConfluenceEntity.newBuilder().setContentProperty(ContentProperty.newBuilder().setId("P2")
                .setKey(PropertyKey.PROPERTY_KEY_EDITOR)));
        same("space-property", "SP1", ConfluenceEntity.newBuilder().setSpaceProperty(SpaceProperty.newBuilder().setId("SP1")));
    }

    @Test
    void aLabelOnTwoPagesIsTwoEntriesAndASpaceMayHaveAReservedKey() {
        Label label = Label.newBuilder().setId("L1").setName("release").build();
        assertThat(List.of("page:200/label/L1", "page:201/label/L1"))
                .extracting(id -> rules.entry(entity("label", id, label), NOW).orElseThrow().getPath())
                .containsExactly("labels/page_200_label_L1.md", "labels/page_201_label_L1.md");

        Space space = Space.newBuilder().setId("77").setKey("index").setName("Index").build();
        OkfEntry entry = rules.entry(entity("space", "77", space), NOW).orElseThrow();
        assertThatCode(() -> OkfEntries.require(entry)).doesNotThrowAnyException();
    }

    @Test
    void everyOtherKindMatchesAsAGenericEntry() {
        for (FieldDescriptor variant : ConfluenceEntity.getDescriptor().getOneofs().getFirst().getFields()) {
            ConfluenceEntity.Builder record = ConfluenceEntity.newBuilder();
            record.setField(variant, record.newBuilderForField(variant).build());
            same("generic-" + variant.getName(), "x/" + variant.getName(), record);
        }
    }

    @Test
    void kindsOutsideTheEntityAreNotWritten() {
        assertThat(rules.entry(entity("summary", "200/summary", Timestamp.getDefaultInstance()), NOW)).isEmpty();
        assertThat(rules.kinds()).hasSize(ConfluenceEntity.getDescriptor().getOneofs().getFirst().getFieldCount());
    }

    /**
     * Maps the record's variant through the rules and compares the entry with the golden file
     * {@code okf-golden/<name>.okf.txt}.
     */
    private static void same(String name, String nativeId, ConfluenceEntity.Builder record) {
        same(name, nativeId, record, ByteString.EMPTY);
    }

    /** {@link #same(String, String, ConfluenceEntity.Builder)} with the content bytes the sink read. */
    private static void same(String name, String nativeId, ConfluenceEntity.Builder record, ByteString content) {
        record.setEntityId(nativeId).setIngestedAt(READ_AT);
        FieldDescriptor variant = record.getOneofFieldDescriptor(
                ConfluenceEntity.getDescriptor().getOneofs().getFirst());
        Entity entity = entity(variant.getName(), nativeId, (Message) record.getField(variant));

        CatalogEntry mapped = ConfluenceOkfTestRules.entry(rules, entity, content, NOW);
        Path golden = GOLDEN.resolve(name + ".okf.txt");
        assertThat(render(mapped)).as("entry of %s", name).isEqualTo(read(golden));
    }

    /** The entry as the golden files hold it: its fields, then its concept as OKF markdown. */
    private static String render(CatalogEntry entry) {
        return "path: " + entry.path() + "\n"
                + "target_uri: " + entry.targetUri() + "\n"
                + "media_type: " + entry.mediaType() + "\n"
                + "kind: " + entry.kind() + "\n"
                + "capture: " + entry.capture() + "\n"
                + "resource_body: " + text(entry.resourceBody()) + "\n"
                + "---\n"
                + OkfYaml.render(entry.concept());
    }

    private static String text(MeasuredContent content) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            content.writeTo(out);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    private static String read(Path file) {
        try {
            return Files.readString(file);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Entity entity(String kind, String nativeId, Message payload) {
        return Entity.newBuilder().setRef(EntityRef.newBuilder().setConnectorId("confluence")
                .setConnectionId("conn-1").setKind(kind).setNativeId(nativeId)).setObservedAt(READ_AT)
                .setPayload(Any.pack(payload)).build();
    }
}
