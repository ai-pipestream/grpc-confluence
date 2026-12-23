package ai.pipestream.confluence;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.confluence.v1.AdfDocument;
import ai.pipestream.confluence.v1.AdfNode;
import ai.pipestream.confluence.v1.AdfNodeType;
import ai.pipestream.confluence.v1.Body;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.OkfPluginWriter;
import ai.pipestream.okf.OkfRules;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * The OKF body of a page Confluence answers with only its ADF body, for the editor pages read live: the text
 * of every text run in document order, the labels of the inline nodes, and one line break per block.
 */
class ConfluenceAdfOkfTextTest {

    private static final Path RECORDINGS = Path.of(ConfluenceWriteReplayTest.EDITOR_PAGE_RECORDINGS, "editor-pages");
    private static final Path RULES = Path.of("../grpc-confluence-output/src/main/okf/confluence.okf.txtpb");
    private static final Path GOLDEN = Path.of("src/test/resources/okf-adf-text");
    private static final Timestamp NOW = Timestamp.newBuilder().setSeconds(1_766_000_000).build();
    private static final ObjectMapper JSON = new ObjectMapper();

    private static OkfRules rules;

    @BeforeAll
    static void load(@TempDir Path plugins) throws IOException {
        rules = OkfPluginWriter.write(RULES, ConfluenceEntity.getDescriptor().getFile(), plugins);
    }

    @ParameterizedTest
    @ValueSource(strings = {"001-GET-api-v2-pages-id", "005-GET-api-v2-pages-id"})
    void theBodyOfARecordedEditorPageIsTheTextOfItsAdf(String recording) throws IOException {
        AdfDocument document = recordedAdf(recording);
        Page page = Page.newBuilder().setId("p1").setTitle("editor page")
                .setBody(Body.newBuilder().setAtlasDocFormat(document)).build();

        String text = rules.entry(entity(page), NOW).orElseThrow().getConcept().getBody().getText();

        List<String> runs = new ArrayList<>();
        textRuns(document.getContentList(), runs);
        assertThat(runs).isNotEmpty();
        int from = 0;
        for (String run : runs) {
            int at = text.indexOf(run, from);
            assertThat(at).as("text run %s after offset %d", run, from).isNotNegative();
            from = at + run.length();
        }
        assertThat(text).as("one line break per block").doesNotContain("\n\n\n").isEqualTo(text.strip());
        assertThat(text).isEqualTo(Files.readString(GOLDEN.resolve(recording + ".txt"), StandardCharsets.UTF_8));
    }

    private static AdfDocument recordedAdf(String recording) throws IOException {
        JsonNode response = JSON.readTree(Files.readString(RECORDINGS.resolve(recording + ".json"), StandardCharsets.UTF_8));
        String adf = response.path("response").path("body").path("json").path("body").path("atlas_doc_format")
                .path("value").asString();
        return AdfCodec.fromJson(JSON.readTree(adf));
    }

    private static void textRuns(List<AdfNode> nodes, List<String> runs) {
        for (AdfNode node : nodes) {
            if (node.getType() == AdfNodeType.ADF_NODE_TYPE_TEXT && !node.getText().isBlank()) {
                runs.add(node.getText().strip());
            }
            textRuns(node.getContentList(), runs);
        }
    }

    private static Entity entity(Page page) {
        return Entity.newBuilder().setRef(EntityRef.newBuilder().setConnectorId("confluence")
                .setConnectionId("conn-1").setKind("page").setNativeId(page.getId())).setObservedAt(NOW)
                .setPayload(Any.pack(page)).build();
    }
}
