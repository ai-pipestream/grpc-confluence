package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceEvent;
import ai.pipestream.confluence.v1.ConfluenceEventAction;
import ai.pipestream.confluence.v1.ConfluenceEventObject;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * How {@link ForgeEventQueue#event} reads the action and the object out of a
 * Forge {@code eventType} ({@code avi:confluence:<action>:<object>}),
 * including the empty and missing parts.
 */
class ForgeEventTypeTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static ConfluenceEvent event(String type) {
        ObjectNode event = JSON.createObjectNode();
        event.put("eventType", type);
        event.putObject("content").put("id", "42").put("type", "page");
        return ForgeEventQueue.event("evt:1:k", event);
    }

    private static void assertParts(String type, ConfluenceEventAction action, ConfluenceEventObject object) {
        ConfluenceEvent event = event(type);
        assertThat(event.getEventType()).isEqualTo(type);
        assertThat(event.getAction()).as("action of '%s'", type).isEqualTo(action);
        assertThat(event.getObject()).as("object of '%s'", type).isEqualTo(object);
    }

    @Test
    void readsTheThirdAndFourthParts() {
        assertParts("avi:confluence:created:page", ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE);
        assertParts("avi:confluence:permissions_updated:custom_content",
                ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_PERMISSIONS_UPDATED,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_CUSTOM_CONTENT);
        assertParts("avi:confluence:moved:page:extra", ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_MOVED,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE);
    }

    @Test
    void emptyAndMissingPartsAreUnspecified() {
        assertParts("avi:confluence:created:", ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_UNSPECIFIED);
        assertParts("avi:confluence:created", ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_CREATED,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_UNSPECIFIED);
        assertParts("avi:confluence::page", ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UNSPECIFIED,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_PAGE);
        assertParts("::deleted:blogpost", ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_DELETED,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_BLOG_POST);
        assertParts(":::", ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UNSPECIFIED,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_UNSPECIFIED);
        assertParts("", ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UNSPECIFIED,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_UNSPECIFIED);
        assertParts("avi:confluence", ConfluenceEventAction.CONFLUENCE_EVENT_ACTION_UNSPECIFIED,
                ConfluenceEventObject.CONFLUENCE_EVENT_OBJECT_UNSPECIFIED);
    }
}
