package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/** The write steps of body conversions. */
final class ConversionWriteSteps extends WriteSteps {

    ConversionWriteSteps(WriteSteps shared) {
        super(shared);
    }

    /** Body conversions, and the macro of a page of the run read and converted. */
    void conversions(Space space, Page parent) {
        AtomicReference<Page> macroPage = new AtomicReference<>();
        AtomicReference<String> macroId = new AtomicReference<>();
        step("GetMacroBody", "GetMacroBody", () -> {
            Page created = stub().createPage(CreatePageRequest.newBuilder().setSpaceId(space.getId())
                    .setParentId(parent.getId()).setTitle(run + " macro")
                    .setBody(storage("<p>before the macro</p><ac:structured-macro ac:name=\"info\""
                            + " ac:schema-version=\"1\"><ac:parameter ac:name=\"title\">live"
                            + "</ac:parameter><ac:rich-text-body><p>macro body of " + run
                            + "</p></ac:rich-text-body></ac:structured-macro>")).build()).getPage();
            trackPage(created.getId());
            Page read = stub().getPage(GetPageRequest.newBuilder().setId(created.getId())
                    .setBodyFormat(BodyFormat.BODY_FORMAT_STORAGE_XHTML).build()).getPage();
            String stored = read.getBody().getStorage().getValue();
            String marker = "ac:macro-id=\"";
            int at = stored.indexOf(marker);
            check(at >= 0, "the stored body names no macro id: " + stored);
            String id = stored.substring(at + marker.length(),
                    stored.indexOf('"', at + marker.length()));
            macroPage.set(read);
            macroId.set(id);
            MacroInstance macro = stub().getMacroBody(GetMacroBodyRequest.newBuilder()
                    .setContentId(read.getId()).setVersion(read.getVersion().getNumber())
                    .setMacroId(id).build()).getMacro();
            check(macro.getName().equals("info"), "the macro read is " + macro.getName());
            check(macro.getBody().contains("macro body of " + run),
                    "the macro body read is " + macro.getBody());
            return "macro \"" + macro.getName() + "\" of page " + read.getId() + ", parameters "
                    + macro.getParameters().getEntriesList().stream().map(PropertyEntry::getKey)
                            .toList();
        });
        step("ConvertMacroBody", "ConvertMacroBody (to view)", () -> {
            Page page = require(macroPage.get(), "no macro page was created");
            ConvertedBody body = stub().convertMacroBody(ConvertMacroBodyRequest.newBuilder()
                    .setContentId(page.getId()).setVersion(page.getVersion().getNumber())
                    .setMacroId(require(macroId.get(), "no macro id was read"))
                    .setTo(BodyFormat.BODY_FORMAT_RENDERED_XHTML).build()).getBody();
            check(body.getBody().getFormat() == BodyFormat.BODY_FORMAT_RENDERED_XHTML,
                    "the format answered is " + body.getBody().getFormat());
            check(body.getBody().getValue().contains("macro body of " + run),
                    "the converted body is " + body.getBody().getValue());
            return body.getBody().getValue().length() + " characters of view";
        });
        step("StartMacroBodyConversion", "StartMacroBodyConversion (to export_view)", () -> {
            Page page = require(macroPage.get(), "no macro page was created");
            String asyncId = stub().startMacroBodyConversion(StartMacroBodyConversionRequest
                    .newBuilder().setContentId(page.getId())
                    .setVersion(page.getVersion().getNumber())
                    .setMacroId(require(macroId.get(), "no macro id was read"))
                    .setTo(BodyFormat.BODY_FORMAT_EXPORT_XHTML).build()).getAsyncId();
            BodyConversion done = awaitConversion(asyncId);
            check(done.getBody().getBody().getValue().contains("macro body of " + run),
                    "the converted body is " + done.getBody().getBody().getValue());
            return "task " + done.getStatus() + ", "
                    + done.getBody().getBody().getValue().length() + " characters of export_view";
        });
        BodyConversionInput input = BodyConversionInput.newBuilder()
                .setBody(storage("<p>conversion of <strong>" + run + "</strong></p>"))
                .setTo(BodyFormat.BODY_FORMAT_EXPORT_XHTML).setContentIdContext(parent.getId())
                .build();
        step("StartBodyConversion", "StartBodyConversion and GetBodyConversion", () -> {
            String asyncId = stub().startBodyConversion(StartBodyConversionRequest.newBuilder()
                    .setInput(input).build()).getAsyncId();
            BodyConversion done = awaitConversion(asyncId);
            check(done.getBody().getBody().getFormat() == BodyFormat.BODY_FORMAT_EXPORT_XHTML,
                    "the format answered is " + done.getBody().getBody().getFormat());
            check(done.getBody().getBody().getValue().contains(run),
                    "the converted body is " + done.getBody().getBody().getValue());
            return "task " + done.getStatus() + ", "
                    + done.getBody().getBody().getValue().length() + " characters of export_view";
        });
        step("StartBodyConversions", "StartBodyConversions and BatchGetBodyConversions", () -> {
            List<String> asyncIds = stub().startBodyConversions(StartBodyConversionsRequest
                    .newBuilder().addInputs(input)
                    .addInputs(input.toBuilder().setSpaceKeyContext(space.getKey())
                            .clearContentIdContext().setTo(BodyFormat.BODY_FORMAT_RENDERED_XHTML))
                    .build()).getAsyncIdsList();
            check(asyncIds.size() == 2, "the start answered " + asyncIds.size() + " task(s)");
            for (String asyncId : asyncIds) {
                awaitConversion(asyncId);
            }
            List<BodyConversion> done = stub().batchGetBodyConversions(
                    BatchGetBodyConversionsRequest.newBuilder().addAllAsyncIds(asyncIds).build())
                    .getConversionsList();
            check(done.size() == 2, "the read answered " + done.size() + " conversion(s)");
            for (BodyConversion conversion : done) {
                check(conversion.getStatus() == BodyConversionStatus.BODY_CONVERSION_STATUS_COMPLETED,
                        "a conversion read back is " + conversion.getStatus());
                check(conversion.getBody().getBody().getValue().contains(run),
                        "a converted body is " + conversion.getBody().getBody().getValue());
            }
            return "2 conversions read back: " + done.stream()
                    .map(conversion -> conversion.getBody().getBody().getFormat().name()).toList();
        });
    }

    /** Waits until a body conversion has completed and answers it. */
    private BodyConversion awaitConversion(String asyncId) throws InterruptedException {
        check(!asyncId.isEmpty(), "no task id was answered");
        for (int attempt = 0; attempt < 30; attempt++) {
            BodyConversion conversion = stub().getBodyConversion(GetBodyConversionRequest
                    .newBuilder().setAsyncId(asyncId).build()).getConversion();
            switch (conversion.getStatus()) {
                case BODY_CONVERSION_STATUS_COMPLETED -> {
                    return conversion;
                }
                case BODY_CONVERSION_STATUS_FAILED -> throw new AssertionError("conversion "
                        + asyncId + " failed: " + conversion.getError());
                default -> backend.tape().pause(Duration.ofSeconds(2));
            }
        }
        throw new AssertionError("conversion " + asyncId + " did not complete in a minute");
    }
}
