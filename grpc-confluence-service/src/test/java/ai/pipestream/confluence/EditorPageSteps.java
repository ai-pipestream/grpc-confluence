package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.AdfDocument;
import ai.pipestream.confluence.v1.AdfMark;
import ai.pipestream.confluence.v1.AdfNode;
import ai.pipestream.confluence.v1.AdfNodeType;
import ai.pipestream.confluence.v1.BodyFormat;
import ai.pipestream.confluence.v1.ContentBody;
import ai.pipestream.confluence.v1.CreatePageRequest;
import ai.pipestream.confluence.v1.GetPageRequest;
import ai.pipestream.confluence.v1.Page;
import ai.pipestream.confluence.v1.PropertyEntry;
import ai.pipestream.confluence.v1.Space;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The steps that read pages as the Confluence editor saves them: the space's home page, which Confluence
 * makes from an editor template, and a page that holds each element the editor's insert menu offers.
 */
final class EditorPageSteps extends WriteSteps {

    /** The node types Confluence answers for {@link #elements}. */
    private static final Set<AdfNodeType> ELEMENTS = EnumSet.of(AdfNodeType.ADF_NODE_TYPE_LAYOUT_SECTION,
            AdfNodeType.ADF_NODE_TYPE_LAYOUT_COLUMN, AdfNodeType.ADF_NODE_TYPE_PANEL,
            AdfNodeType.ADF_NODE_TYPE_EXPAND, AdfNodeType.ADF_NODE_TYPE_STATUS, AdfNodeType.ADF_NODE_TYPE_DATE,
            AdfNodeType.ADF_NODE_TYPE_EMOJI, AdfNodeType.ADF_NODE_TYPE_MENTION,
            AdfNodeType.ADF_NODE_TYPE_CODE_BLOCK, AdfNodeType.ADF_NODE_TYPE_TASK_LIST,
            AdfNodeType.ADF_NODE_TYPE_TASK_ITEM, AdfNodeType.ADF_NODE_TYPE_DECISION_LIST,
            AdfNodeType.ADF_NODE_TYPE_DECISION_ITEM, AdfNodeType.ADF_NODE_TYPE_TABLE,
            AdfNodeType.ADF_NODE_TYPE_TABLE_ROW, AdfNodeType.ADF_NODE_TYPE_TABLE_HEADER,
            AdfNodeType.ADF_NODE_TYPE_TABLE_CELL, AdfNodeType.ADF_NODE_TYPE_INLINE_CARD,
            AdfNodeType.ADF_NODE_TYPE_BLOCK_CARD, AdfNodeType.ADF_NODE_TYPE_EXTENSION,
            AdfNodeType.ADF_NODE_TYPE_BODIED_EXTENSION, AdfNodeType.ADF_NODE_TYPE_MEDIA_SINGLE,
            AdfNodeType.ADF_NODE_TYPE_MEDIA, AdfNodeType.ADF_NODE_TYPE_BULLET_LIST,
            AdfNodeType.ADF_NODE_TYPE_ORDERED_LIST, AdfNodeType.ADF_NODE_TYPE_LIST_ITEM,
            AdfNodeType.ADF_NODE_TYPE_BLOCKQUOTE, AdfNodeType.ADF_NODE_TYPE_RULE,
            AdfNodeType.ADF_NODE_TYPE_HARD_BREAK, AdfNodeType.ADF_NODE_TYPE_HEADING,
            AdfNodeType.ADF_NODE_TYPE_PARAGRAPH, AdfNodeType.ADF_NODE_TYPE_TEXT);

    EditorPageSteps(WriteSteps shared) {
        super(shared);
    }

    void editorPages(Space space, Page parent) {
        AtomicReference<AdfDocument> home = new AtomicReference<>();
        step("GetPage", "GetPage (ADF of the space's home page)", () -> {
            AdfDocument document = readAdf(space.getHomepageId());
            Seen seen = new Seen();
            seen.nodes(document.getContentList());
            check(seen.types.size() > 1, "the home page holds only " + seen.types);
            home.set(document);
            return seen.toString();
        });
        step("CreatePage", "CreatePage (the ADF of the home page, written back)", () -> {
            if (home.get() == null) {
                throw new Skip("the home page was not read");
            }
            return writeAndRead(space, parent, "home copy", space.getHomepageId(), home.get()).toString();
        });
        AtomicReference<AdfDocument> elements = new AtomicReference<>();
        AtomicReference<String> elementsId = new AtomicReference<>();
        step("CreatePage", "CreatePage (each element of the editor's insert menu, storage body)", () -> {
            Page page = create(space, parent, "elements", storage(elements(parent.getAuthorId())));
            AdfDocument document = readAdf(page.getId());
            elements.set(document);
            elementsId.set(page.getId());
            Seen seen = new Seen();
            seen.nodes(document.getContentList());
            Set<AdfNodeType> missing = EnumSet.copyOf(ELEMENTS);
            missing.removeAll(seen.types);
            check(missing.isEmpty(), "the ADF read back lacks " + missing + "; " + seen);
            return seen.toString();
        });
        step("CreatePage", "CreatePage (the ADF of those elements, written back)", () -> {
            if (elements.get() == null) {
                throw new Skip("the elements were not read");
            }
            return writeAndRead(space, parent, "elements copy", elementsId.get(), elements.get()).toString();
        });
    }

    /**
     * Creates a page with the document read from the page {@code sourceId}, reads it back in ADF and checks
     * that nothing was lost or added.
     */
    private Seen writeAndRead(Space space, Page parent, String title, String sourceId, AdfDocument source) {
        String id = create(space, parent, title, ContentBody.newBuilder().setAdf(source).build()).getId();
        AdfDocument back = readAdf(id);
        List<String> differences = new ArrayList<>();
        new Comparison(sourceId, id, differences).messages("doc", source, back);
        check(differences.isEmpty(), "the ADF read back differs: "
                + String.join("; ", differences.subList(0, Math.min(10, differences.size()))));
        Seen seen = new Seen();
        seen.nodes(back.getContentList());
        return seen;
    }

    private Page create(Space space, Page parent, String title, ContentBody body) {
        Page page = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                .setParentId(parent.getId()).setTitle(run + " " + title).setBody(body).build()).getPage();
        trackPage(page.getId());
        return page;
    }

    private AdfDocument readAdf(String pageId) {
        return stub().getPage(GetPageRequest.newBuilder().setId(pageId)
                .setBodyFormat(BodyFormat.BODY_FORMAT_ATLAS_DOC_FORMAT).build()).getPage()
                .getBody().getAtlasDocFormat();
    }

    /**
     * The paths at which a document differs from the one it was written from. What Confluence makes anew is
     * left out: the local ids, the order of the marks of a node, and the id of the page in a macro's metadata.
     *
     * @param sourceId the page the document was read from
     * @param backId the page it was written to
     * @param found the paths found so far
     */
    private record Comparison(String sourceId, String backId, List<String> found) {

        private void messages(String path, Message source, Message back) {
            for (FieldDescriptor field : source.getDescriptorForType().getFields()) {
                String here = path + "." + field.getName();
                if (field.getName().equals("local_id")) {
                    continue;
                }
                if (field.isRepeated()) {
                    lists(here, field, source, back);
                } else if (field.hasPresence() && source.hasField(field) != back.hasField(field)) {
                    found.add(here + (back.hasField(field) ? " was not written" : " is gone"));
                } else {
                    values(here, field, source.getField(field), back.getField(field));
                }
            }
        }

        private void lists(String path, FieldDescriptor field, Message source, Message back) {
            int count = source.getRepeatedFieldCount(field);
            if (count != back.getRepeatedFieldCount(field)) {
                found.add(path + " holds " + back.getRepeatedFieldCount(field) + ", not " + count);
            } else if (source instanceof AdfNode node && field.getNumber() == AdfNode.MARKS_FIELD_NUMBER) {
                List<AdfMark> marks = byType(node.getMarksList());
                List<AdfMark> marksBack = byType(((AdfNode) back).getMarksList());
                for (int i = 0; i < count; i++) {
                    messages(path + "[" + i + "]", marks.get(i), marksBack.get(i));
                }
            } else {
                for (int i = 0; i < count; i++) {
                    values(path + "[" + i + "]", field, source.getRepeatedField(field, i),
                            back.getRepeatedField(field, i));
                }
            }
        }

        private static List<AdfMark> byType(List<AdfMark> marks) {
            return marks.stream().sorted(Comparator.comparing(AdfMark::getType)
                    .thenComparing(AdfMark::getOtherType)).toList();
        }

        private void values(String path, FieldDescriptor field, Object source, Object back) {
            if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
                messages(path, (Message) source, (Message) back);
            } else if (!source.equals(back) && !(source.equals(sourceId) && back.equals(backId))) {
                found.add(path + " is \"" + back + "\", not \"" + source + "\"");
            }
        }
    }

    /** What a document holds: its node types, and the names the ADF model does not know. */
    private static final class Seen {

        private final Set<AdfNodeType> types = EnumSet.noneOf(AdfNodeType.class);
        private final Set<String> unknown = new TreeSet<>();

        private void nodes(List<AdfNode> nodes) {
            for (AdfNode node : nodes) {
                types.add(node.getType());
                String name = node.getOtherType().isEmpty() ? node.getType().name() : "node " + node.getOtherType();
                if (!node.getOtherType().isEmpty()) {
                    unknown.add(name);
                }
                others(name, node.getOtherAttrsList(), node.getOtherMembersList());
                for (AdfMark mark : node.getMarksList()) {
                    String markName = mark.getOtherType().isEmpty() ? mark.getType().name()
                            : "mark " + mark.getOtherType();
                    if (!mark.getOtherType().isEmpty()) {
                        unknown.add(markName);
                    }
                    others(markName, mark.getOtherAttrsList(), mark.getOtherMembersList());
                }
                nodes(node.getContentList());
            }
        }

        private void others(String of, List<PropertyEntry> attrs, List<PropertyEntry> members) {
            attrs.forEach(entry -> unknown.add(of + " attribute " + entry.getKey()));
            members.forEach(entry -> unknown.add(of + " member " + entry.getKey()));
        }

        @Override
        public String toString() {
            return types.size() + " node types; not in the model: "
                    + (unknown.isEmpty() ? "nothing" : String.join(", ", unknown));
        }
    }

    /** A storage body as the editor saves it, with each element of its insert menu that needs no other content. */
    private String elements(String accountId) {
        return """
                <ac:layout><ac:layout-section ac:type="two_equal"><ac:layout-cell><h1>Heading one</h1>\
                <p>left <strong>bold</strong> <em>italic</em> <u>underline</u> <del>strike</del> <code>code</code> \
                H<sub>2</sub>O x<sup>2</sup> <span style="color: rgb(191,38,0);">red</span> \
                <span style="background-color: rgb(253,208,236);">highlighted</span> \
                <a href="https://www.atlassian.com/">link</a></p></ac:layout-cell>\
                <ac:layout-cell><p style="text-align: center;">centered</p>\
                <p style="margin-left: 30.0px;">indented</p><p>first<br />second</p></ac:layout-cell>\
                </ac:layout-section></ac:layout>\
                <ac:structured-macro ac:name="info" ac:schema-version="1"><ac:rich-text-body><p>info panel</p>\
                </ac:rich-text-body></ac:structured-macro>\
                <ac:structured-macro ac:name="panel" ac:schema-version="1">\
                <ac:parameter ac:name="panelIcon">:rocket:</ac:parameter>\
                <ac:parameter ac:name="panelIconId">1f680</ac:parameter>\
                <ac:parameter ac:name="panelIconText">🚀</ac:parameter>\
                <ac:parameter ac:name="bgColor">#E6FCFF</ac:parameter><ac:rich-text-body><p>custom panel</p>\
                </ac:rich-text-body></ac:structured-macro>\
                <ac:structured-macro ac:name="expand" ac:schema-version="1">\
                <ac:parameter ac:name="title">More</ac:parameter><ac:rich-text-body><p>inside the expand</p>\
                </ac:rich-text-body></ac:structured-macro>\
                <p><ac:structured-macro ac:name="status" ac:schema-version="1">\
                <ac:parameter ac:name="title">In progress</ac:parameter>\
                <ac:parameter ac:name="colour">Blue</ac:parameter></ac:structured-macro> \
                <time datetime="2026-12-22" /> \
                <ac:emoticon ac:name="blue-star" ac:emoji-shortname=":rocket:" ac:emoji-id="1f680" \
                ac:emoji-fallback="🚀" /> \
                <ac:link><ri:user ri:account-id="%1$s" /></ac:link> \
                <a href="https://www.atlassian.com/software/confluence" data-card-appearance="inline">\
                https://www.atlassian.com/software/confluence</a></p>\
                <a href="https://www.atlassian.com/software/jira" data-card-appearance="block">\
                https://www.atlassian.com/software/jira</a>\
                <ac:structured-macro ac:name="code" ac:schema-version="1">\
                <ac:parameter ac:name="language">java</ac:parameter>\
                <ac:plain-text-body><![CDATA[int answer = 42;]]></ac:plain-text-body></ac:structured-macro>\
                <ac:task-list><ac:task><ac:task-id>1</ac:task-id><ac:task-status>incomplete</ac:task-status>\
                <ac:task-body>open task</ac:task-body></ac:task><ac:task><ac:task-id>2</ac:task-id>\
                <ac:task-status>complete</ac:task-status><ac:task-body>done task</ac:task-body></ac:task>\
                </ac:task-list>\
                <ac:adf-extension><ac:adf-node type="decision-list">\
                <ac:adf-attribute key="local-id">%2$s</ac:adf-attribute><ac:adf-node type="decision-item">\
                <ac:adf-attribute key="local-id">%3$s</ac:adf-attribute>\
                <ac:adf-attribute key="state">DECIDED</ac:adf-attribute>\
                <ac:adf-content>decided</ac:adf-content></ac:adf-node></ac:adf-node></ac:adf-extension>\
                <table data-layout="default"><colgroup><col style="width: 226.0px;" />\
                <col style="width: 226.0px;" /></colgroup><tbody><tr><th><p>Name</p></th><th><p>Value</p></th></tr>\
                <tr><td data-highlight-colour="#e3fcef"><p>merged</p></td><td><p>cell</p></td></tr>\
                <tr><td colspan="2"><p>wide</p></td></tr></tbody></table>\
                <ul><li><p>bullet</p><ul><li><p>nested bullet</p></li></ul></li></ul>\
                <ol start="1"><li><p>number</p></li></ol>\
                <blockquote><p>quoted</p></blockquote><hr />\
                <ac:structured-macro ac:name="toc" ac:schema-version="1" />\
                <ac:structured-macro ac:name="excerpt" ac:schema-version="1"><ac:rich-text-body><p>excerpt</p>\
                </ac:rich-text-body></ac:structured-macro>\
                <ac:image ac:align="center" ac:layout="center" ac:width="200" ac:alt="logo">\
                <ri:url ri:value="https://www.atlassian.com/favicon.ico" /></ac:image>\
                <p>%4$s</p>""".formatted(accountId, localId(), localId(), run);
    }
}
