package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.*;
import java.util.function.Predicate;

/** The change steps of a label added to a page and removed. */
final class LabelChangeSteps extends ChangeSteps {

    LabelChangeSteps(ChangeSteps shared) {
        super(shared);
    }

    Label label;
    private boolean labelRemoved;

    // --- labels ----------------------------------------------------------------------------

    String addLabel() {
        AddLabelsResponse added = stub().addLabels(AddLabelsRequest.newBuilder()
                .setContentId(fixture.page.getId())
                .addLabels(LabelInput.newBuilder().setPrefix(LabelPrefix.LABEL_PREFIX_GLOBAL)
                        .setName(labelName))
                .build());
        for (Label next : added.getLabelsList()) {
            if (next.getName().equals(labelName)) {
                label = next;
            }
        }
        check(label != null && !label.getId().isEmpty(), "AddLabels did not answer the label "
                + labelName);
        return "label " + label.getId() + " " + labelName;
    }

    private Predicate<ConfluenceEvent> labelEvent(ConfluenceEventAction action) {
        return event -> event.getObject() == ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_LABEL
                && event.getAction() == action
                && (event.getLabelName().equals(labelName) || event.getLabelId().equals(label.getId()));
    }

    /** An added label re-reads the page it is on; the label comes back as its own record. */
    String labelAddedEvent() throws Exception {
        if (label == null) {
            throw new Skip("the label was not added");
        }
        String id = "page:" + fixture.page.getId() + "/label/" + label.getId();
        ConfluenceChange change = expectUnsure(
                labelEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_ADDED), "label added",
                c -> c.getEntity().hasLabel() && c.getEntity().getEntityId().equals(id));
        check(change.getOperation() == ChangeOperation.CHANGE_OPERATION_UPSERT,
                "operation " + change.getOperation());
        check(change.getEntity().getLabel().getName().equals(labelName),
                "re-read label " + change.getEntity().getLabel().getName());
        return event(change) + " -> label upsert from the page re-read";
    }

    String removeLabel() throws Skip {
        if (label == null) {
            throw new Skip("the label was not added");
        }
        stub().removeLabel(RemoveLabelRequest.newBuilder().setContentId(fixture.page.getId())
                .setName(labelName).build());
        labelRemoved = true;
        return "label " + labelName + " removed";
    }

    /** A removed label is streamed as a delete of the page's label record. */
    String labelRemovedEvent() throws Exception {
        if (!labelRemoved) {
            throw new Skip("the label was not removed");
        }
        String id = "page:" + fixture.page.getId() + "/label/" + label.getId();
        ConfluenceChange change = expectUnsure(
                labelEvent(ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_REMOVED), "label removed",
                c -> c.getEntity().getEntityId().equals(id)
                        && c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE);
        return event(change) + " -> label delete";
    }
}
