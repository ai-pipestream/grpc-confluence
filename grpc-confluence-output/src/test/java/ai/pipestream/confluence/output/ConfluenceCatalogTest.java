package ai.pipestream.confluence.output;

import ai.pipestream.confluence.v1.AdfDateAttrs;
import ai.pipestream.confluence.v1.AdfDocument;
import ai.pipestream.confluence.v1.AdfInlineCardAttrs;
import ai.pipestream.confluence.v1.AdfMentionAttrs;
import ai.pipestream.confluence.v1.AdfNode;
import ai.pipestream.confluence.v1.AdfNodeType;
import ai.pipestream.confluence.v1.AdfStatusAttrs;
import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.Body;
import ai.pipestream.confluence.v1.BodyType;
import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.Comment;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.Label;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.PropertyEntry;
import ai.pipestream.confluence.v1.PropertyObject;
import ai.pipestream.confluence.v1.PropertyValue;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.User;
import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.OkfConcept;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import org.junit.jupiter.api.Test;
import ai.pipestream.confluence.v1.ContentProperty;
import ai.pipestream.confluence.v1.SpaceProperty;

import static org.assertj.core.api.Assertions.assertThat;

class ConfluenceCatalogTest {

    private static Timestamp ts() {
        return Timestamp.newBuilder().setSeconds(1).build();
    }

    @Test
    void pageUsesLiveWebUrlAsResource() {
        ConfluenceChange change = ConfluenceChange.newBuilder()
                .setChangeId("c1")
                .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setEntity(ConfluenceEntity.newBuilder()
                        .setEntityId("200")
                        .setIngestedAt(ts())
                        .setPage(Page.newBuilder()
                                .setId("200")
                                .setTitle("Doc")
                                .setWebUrl("https://example.atlassian.net/wiki/pages/200")
                                .addLabels(Label.newBuilder().setName("eng"))
                                .setBody(Body.newBuilder().setStorage(
                                        BodyType.newBuilder().setValue("<p>hi</p>")))))
                .build();
        CatalogEntry entry = ConfluenceCatalog.from(change).orElseThrow();
        assertThat(entry.path()).isEqualTo("pages/200.md");
        assertThat(entry.targetUri()).isEqualTo("https://example.atlassian.net/wiki/pages/200");
        assertThat(entry.kind()).isEqualTo("page");
        assertThat(entry.concept().type()).isEqualTo("Page");
        assertThat(entry.concept().resource()).contains(entry.targetUri());
        assertThat(entry.concept().tags()).contains("eng");
        assertThat(new String(entry.resourceBody())).contains("<p>hi</p>");
    }

    @Test
    void deleteMarksDeprecated() {
        CatalogEntry entry = ConfluenceCatalog.from(ConfluenceChange.newBuilder()
                .setChangeId("c2")
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setEntity(ConfluenceEntity.newBuilder()
                        .setEntityId("200")
                        .setIngestedAt(ts())
                        .setPage(Page.newBuilder()
                                .setId("200")
                                .setTitle("Doc")
                                .setWebUrl("https://example/wiki/pages/200")))
                .build()).orElseThrow();
        assertThat(entry.concept().status()).contains(OkfConcept.Status.DEPRECATED);
    }

    @Test
    void missingWebUrlBecomesUrn() {
        CatalogEntry entry = ConfluenceCatalog.from(ConfluenceEntity.newBuilder()
                .setEntityId("200")
                .setIngestedAt(ts())
                .setPage(Page.newBuilder().setId("200").setTitle("Doc"))
                .build());
        assertThat(entry.targetUri()).isEqualTo("urn:okf:0.2:confluence:page:200");
        assertThat(entry.concept().resource()).contains(entry.targetUri());
    }

    @Test
    void spaceCommentAttachmentAndFallback() {
        CatalogEntry space = ConfluenceCatalog.from(ConfluenceEntity.newBuilder()
                .setEntityId("1")
                .setIngestedAt(ts())
                .setSpace(Space.newBuilder().setId("1").setKey("ENG").setName("Engineering")
                        .setWebUrl("https://example/wiki/spaces/ENG"))
                .build());
        assertThat(space.path()).isEqualTo("spaces/ENG.md");
        assertThat(space.kind()).isEqualTo("space");

        CatalogEntry comment = ConfluenceCatalog.from(ConfluenceEntity.newBuilder()
                .setEntityId("9")
                .setIngestedAt(ts())
                .setComment(Comment.newBuilder().setId("9").setPageId("200")
                        .setBody(Body.newBuilder().setStorage(BodyType.newBuilder().setValue("hi"))))
                .build());
        assertThat(comment.path()).isEqualTo("comments/9.md");
        assertThat(comment.targetUri()).startsWith("urn:okf:0.2:confluence:comment:");

        byte[] bytes = "file".getBytes();
        CatalogEntry attachment = ConfluenceCatalog.from(ConfluenceEntity.newBuilder()
                .setEntityId("a1")
                .setIngestedAt(ts())
                .setAttachment(Attachment.newBuilder().setId("a1").setTitle("notes.txt")
                        .setMediaType("text/plain")
                        .setDownloadUrl("https://example/wiki/download/a1")
                        .setContent(ByteString.copyFrom(bytes)))
                .build());
        assertThat(attachment.targetUri()).isEqualTo("https://example/wiki/download/a1");
        assertThat(attachment.resourceBody()).isEqualTo(bytes);
        assertThat(attachment.concept().extra()).containsKey("sha256");

        CatalogEntry user = ConfluenceCatalog.from(ConfluenceEntity.newBuilder()
                .setEntityId("u1")
                .setIngestedAt(ts())
                .setUser(User.newBuilder().setAccountId("u1").setDisplayName("Ada"))
                .build());
        assertThat(user.path()).startsWith("entities/");
        assertThat(user.kind()).isEqualTo("user");
        assertThat(user.concept().type()).isEqualTo("User");
    }

    @Test
    void labelAndPropertiesUseUrns() {
        CatalogEntry label = ConfluenceCatalog.from(ConfluenceEntity.newBuilder()
                .setEntityId("l1")
                .setIngestedAt(ts())
                .setLabel(Label.newBuilder().setId("l1").setName("ops").setPrefix("global"))
                .build());
        assertThat(label.path()).isEqualTo("labels/l1.md");
        assertThat(label.targetUri()).isEqualTo("urn:okf:0.2:confluence:label:l1");
        assertThat(label.concept().tags()).contains("ops");

        CatalogEntry contentProperty = ConfluenceCatalog.from(ConfluenceEntity.newBuilder()
                .setEntityId("p1")
                .setIngestedAt(ts())
                .setContentProperty(ContentProperty.newBuilder()
                        .setId("p1")
                        .setCustomKey("score"))
                .build());
        assertThat(contentProperty.path()).isEqualTo("properties/content/p1.md");
        assertThat(contentProperty.kind()).isEqualTo("content-property");

        CatalogEntry spaceProperty = ConfluenceCatalog.from(ConfluenceEntity.newBuilder()
                .setEntityId("sp1")
                .setIngestedAt(ts())
                .setSpaceProperty(SpaceProperty.newBuilder()
                        .setId("sp1"))
                .build());
        assertThat(spaceProperty.path()).isEqualTo("properties/space/sp1.md");
        assertThat(spaceProperty.kind()).isEqualTo("space-property");
    }

    @Test
    void atlasDocBodyIsItsText() {
        AdfNode paragraph = AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_PARAGRAPH)
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_TEXT).setText("first"))
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_HARD_BREAK))
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_TEXT).setText("line"))
                .build();
        AdfNode heading = AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_HEADING)
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_TEXT).setText("Title"))
                .build();
        AdfNode labels = AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_PARAGRAPH)
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_MENTION)
                        .setMention(AdfMentionAttrs.newBuilder().setId("acc-1").setText("@Ada")))
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_TEXT).setText(" "))
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_STATUS)
                        .setStatus(AdfStatusAttrs.newBuilder().setText("DONE").setColor("green")))
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_TEXT).setText(" "))
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_DATE)
                        .setDate(AdfDateAttrs.newBuilder().setTimestamp("1700000000000")))
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_TEXT).setText(" "))
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_MENTION)
                        .setMention(AdfMentionAttrs.newBuilder().setId("acc-2")))
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_TEXT).setText(" "))
                .addContent(AdfNode.newBuilder().setType(AdfNodeType.ADF_NODE_TYPE_INLINE_CARD)
                        .setInlineCard(AdfInlineCardAttrs.newBuilder().setData(PropertyValue.newBuilder()
                                .setObjectValue(PropertyObject.newBuilder()
                                        .addEntries(PropertyEntry.newBuilder().setKey("@type")
                                                .setValue(PropertyValue.newBuilder().setStringValue("Document")))
                                        .addEntries(PropertyEntry.newBuilder().setKey("url")
                                                .setValue(PropertyValue.newBuilder()
                                                        .setStringValue("https://example/plan")))
                                        .addEntries(PropertyEntry.newBuilder().setKey("name")
                                                .setValue(PropertyValue.newBuilder().setStringValue("Plan")))))))
                .build();
        CatalogEntry entry = ConfluenceCatalog.from(ConfluenceEntity.newBuilder()
                .setEntityId("200")
                .setIngestedAt(ts())
                .setPage(Page.newBuilder().setId("200").setTitle("Doc")
                        .setWebUrl("https://example/wiki/pages/200")
                        .setBody(Body.newBuilder().setAtlasDocFormat(AdfDocument.newBuilder()
                                .setVersion(1).addContent(heading).addContent(paragraph).addContent(labels))))
                .build());
        assertThat(new String(entry.resourceBody())).contains("Title\nfirst\nline\n@Ada DONE 2023-11-14 @acc-2 Plan https://example/plan")
                .doesNotContain("```");
    }

    @Test
    void anAttachmentWithoutItsBinaryIsNotFetchedAndKeepsItsMediaType() {
        CatalogEntry entry = ConfluenceCatalog.from(ConfluenceEntity.newBuilder()
                .setEntityId("a1")
                .setIngestedAt(ts())
                .setAttachment(Attachment.newBuilder().setId("a1").setTitle("report.pdf")
                        .setMediaType("application/pdf")
                        .setFileSize(1_048_576)
                        .setDownloadUrl("https://example/wiki/download/a1"))
                .build());

        assertThat(entry.capture()).isEqualTo(CatalogEntry.Capture.NOT_FETCHED);
        assertThat(entry.resourceBody()).isEmpty();
        assertThat(entry.mediaType()).isEqualTo("application/pdf");
        assertThat(entry.targetUri()).isEqualTo("https://example/wiki/download/a1");
        assertThat(entry.concept().extra())
                .containsEntry(CatalogEntry.CAPTURE_KEY, "not_fetched")
                .containsEntry("file_size", "1048576")
                .doesNotContainKey("sha256");
    }

    @Test
    void aFetchedAttachmentAndABodiedPageAreCaptured() {
        CatalogEntry attachment = ConfluenceCatalog.from(ConfluenceEntity.newBuilder()
                .setEntityId("a1")
                .setIngestedAt(ts())
                .setAttachment(Attachment.newBuilder().setId("a1").setTitle("blob")
                        .setDownloadUrl("https://example/wiki/download/a1")
                        .setContent(ByteString.copyFrom(new byte[] {1, 2})))
                .build());
        assertThat(attachment.capture()).isEqualTo(CatalogEntry.Capture.CAPTURED);
        // Bytes without a reported media type are opaque, not text.
        assertThat(attachment.mediaType()).isEqualTo("application/octet-stream");

        CatalogEntry page = ConfluenceCatalog.from(ConfluenceEntity.newBuilder()
                .setEntityId("200")
                .setIngestedAt(ts())
                .setPage(Page.newBuilder().setId("200").setTitle("Doc")
                        .setBody(Body.newBuilder().setStorage(
                                BodyType.newBuilder().setValue("<p>hi</p>"))))
                .build());
        assertThat(page.capture()).isEqualTo(CatalogEntry.Capture.CAPTURED);
        assertThat(page.mediaType()).isEqualTo("text/html");
    }

    @Test
    void aDeleteOfAnEntityWithoutItsBodyStaysNotFetched() {
        CatalogEntry entry = ConfluenceCatalog.from(ConfluenceChange.newBuilder()
                .setChangeId("c2")
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setEntity(ConfluenceEntity.newBuilder()
                        .setEntityId("200")
                        .setIngestedAt(ts())
                        .setPage(Page.newBuilder().setId("200").setTitle("Doc")
                                .setWebUrl("https://example/wiki/pages/200")))
                .build()).orElseThrow();

        assertThat(entry.capture()).isEqualTo(CatalogEntry.Capture.NOT_FETCHED);
        assertThat(entry.resourceBody()).isEmpty();
        assertThat(entry.concept().status()).contains(OkfConcept.Status.DEPRECATED);
        assertThat(entry.concept().body()).isEmpty();
    }

    @Test
    void emptyChangeIsSkipped() {
        assertThat(ConfluenceCatalog.from(ConfluenceChange.newBuilder().setChangeId("x").build()))
                .isEmpty();
    }
}
