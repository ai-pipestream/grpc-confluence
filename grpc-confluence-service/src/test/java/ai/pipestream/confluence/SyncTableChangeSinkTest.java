package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.Attachment;
import ai.pipestream.confluence.v1.ChangeOperation;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.BlogPost;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.sync.v1.Asset;
import com.google.protobuf.Timestamp;
import org.junit.jupiter.api.Test;
import ai.pipestream.confluence.v1.ContentPermission;
import ai.pipestream.confluence.v1.ContentPermissionOperation;
import ai.pipestream.sync.v1.AssetPhase;

import static org.assertj.core.api.Assertions.assertThat;

class SyncTableChangeSinkTest {

    @Test
    void mapsPageAndAttachment() {
        ConfluenceChange page = ConfluenceChange.newBuilder()
                .setChangeId("c1")
                .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setSource(ChangeSource.CHANGE_SOURCE_CRAWL)
                .setCursor("run-1")
                .setEntity(ConfluenceEntity.newBuilder()
                        .setEntityId("200")
                        .setIngestedAt(Timestamp.newBuilder().setSeconds(1))
                        .setPage(Page.newBuilder().setId("200").setSpaceId("100").setTitle("Doc")))
                .build();
        Asset pageAsset = SyncTableChangeSink.toAsset(page);
        assertThat(pageAsset.getAssetId()).isEqualTo("confluence:default:page:200");
        assertThat(pageAsset.getConnectionId()).isEqualTo("default");
        assertThat(pageAsset.getPhase()).isEqualTo(AssetPhase.ASSET_PHASE_INITIAL_CRAWL);
        assertThat(pageAsset.getAttachment()).isFalse();

        ConfluenceChange attachment = ConfluenceChange.newBuilder()
                .setChangeId("c2")
                .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setSource(ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL)
                .setCursor("run-1")
                .setEntity(ConfluenceEntity.newBuilder()
                        .setEntityId("a1")
                        .setIngestedAt(Timestamp.newBuilder().setSeconds(1))
                        .setAttachment(Attachment.newBuilder()
                                .setId("a1")
                                .setTitle("notes.txt")
                                .setPageId("200")
                                .setFileSize(12)
                                .setMediaType("text/plain")))
                .build();
        Asset file = SyncTableChangeSink.toAsset(attachment);
        assertThat(file.getAttachment()).isTrue();
        assertThat(file.getParentAssetId()).isEqualTo("confluence:default:page:200");
        assertThat(file.getPhase()).isEqualTo(AssetPhase.ASSET_PHASE_UPDATE);
        assertThat(file.getContentBytes()).isEqualTo(12);
    }

    @Test
    void mapsTheSecurityTrimmingArmsUnderTheirComposedIds() {
        ConfluenceChange restriction = ConfluenceChange.newBuilder()
                .setChangeId("c3")
                .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setSource(ChangeSource.CHANGE_SOURCE_CRAWL)
                .setCursor("run-1")
                .setEntity(ConfluenceEntity.newBuilder()
                        .setEntityId("page:200/permission/read/user/abc")
                        .setIngestedAt(Timestamp.newBuilder().setSeconds(1))
                        .setContentPermission(ContentPermission.newBuilder()
                                .setOperation(ContentPermissionOperation
                                        .CONTENT_PERMISSION_OPERATION_READ)))
                .build();
        Asset asset = SyncTableChangeSink.toAsset(restriction);
        assertThat(asset.getAssetId())
                .isEqualTo("confluence:default:content_permission:page:200/permission/read/user/abc");
        assertThat(asset.getKind()).isEqualTo("content_permission");
        assertThat(asset.getTitle()).isEqualTo("page:200/permission/read/user/abc");
        assertThat(asset.getAttachment()).isFalse();
    }

    @Test
    void mapsSpaceBlogAndDeletePhase() {
        Asset space = SyncTableChangeSink.toAsset(ConfluenceChange.newBuilder()
                .setChangeId("c3")
                .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setSource(ChangeSource.CHANGE_SOURCE_CRAWL)
                .setCursor("run-1")
                .setEntity(ConfluenceEntity.newBuilder()
                        .setEntityId("100")
                        .setSpace(Space.newBuilder().setId("100").setKey("ENG").setName("Engineering")
                                .setWebUrl("https://example/wiki/spaces/ENG")))
                .build());
        assertThat(space.getAssetId()).isEqualTo("confluence:default:space:100");
        assertThat(space.getTitle()).isEqualTo("Engineering");

        Asset blog = SyncTableChangeSink.toAsset(ConfluenceChange.newBuilder()
                .setChangeId("c4")
                .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT)
                .setSource(ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL)
                .setCursor("run-1")
                .setEntity(ConfluenceEntity.newBuilder()
                        .setEntityId("300")
                        .setBlogPost(BlogPost.newBuilder()
                                .setId("300")
                                .setSpaceId("100")
                                .setTitle("Release notes")))
                .build());
        assertThat(blog.getKind()).isEqualTo("blog_post");
        assertThat(blog.getPhase()).isEqualTo(AssetPhase.ASSET_PHASE_UPDATE);

        Asset deleted = SyncTableChangeSink.toAsset(ConfluenceChange.newBuilder()
                .setChangeId("c5")
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE)
                .setSource(ChangeSource.CHANGE_SOURCE_CQL_INCREMENTAL)
                .setCursor("run-1")
                .setEntity(ConfluenceEntity.newBuilder()
                        .setEntityId("200")
                        .setPage(Page.newBuilder().setId("200").setSpaceId("100")))
                .build());
        assertThat(deleted.getPhase()).isEqualTo(AssetPhase.ASSET_PHASE_DELETE);
    }
}
