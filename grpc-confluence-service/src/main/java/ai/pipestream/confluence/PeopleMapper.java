package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.UserKind;
import ai.pipestream.confluence.v1.AnonymousUser;
import ai.pipestream.confluence.v1.UserProperty;
import ai.pipestream.confluence.v1.Group;
import ai.pipestream.confluence.v1.GroupManagedBy;
import ai.pipestream.confluence.v1.GroupUsageType;
import ai.pipestream.confluence.v1.AccountStatus;
import ai.pipestream.confluence.v1.AccountType;
import ai.pipestream.confluence.v1.Icon;
import ai.pipestream.confluence.v1.User;
import tools.jackson.databind.JsonNode;

import static ai.pipestream.confluence.MapperSupport.hasText;
import static ai.pipestream.confluence.MapperSupport.scalar;
import static ai.pipestream.confluence.MapperSupport.text;
import static ai.pipestream.confluence.MapperSupport.timestamp;
import static ai.pipestream.confluence.MapperSupport.toOperation;
import static ai.pipestream.confluence.MapperSupport.toPropertyValue;
import static ai.pipestream.confluence.MapperSupport.wireEnum;

/** Maps users, groups and user properties. */
final class PeopleMapper {

    private PeopleMapper() {
    }

    /**
     * A v1 group JSON object as a {@link Group}.
     *
     * @param node the group JSON
     * @return the group
     */
    static Group toGroup(JsonNode node) {
        return Group.newBuilder().setId(node.path("id").asString(""))
                .setName(node.path("name").asString("")).setType(node.path("type").asString(""))
                .setUsageType(wireEnum(GroupUsageType.class, "GROUP_USAGE_TYPE_",
                        node.path("usageType").asString(""), GroupUsageType.GROUP_USAGE_TYPE_UNSPECIFIED))
                .setManagedBy(wireEnum(GroupManagedBy.class, "GROUP_MANAGED_BY_",
                        node.path("managedBy").asString(""), GroupManagedBy.GROUP_MANAGED_BY_UNSPECIFIED))
                .setResourceAri(node.path("resourceAri").asString("")).build();
    }

    /**
     * Maps a REST v2 {@code User} JSON object to the domain proto.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static User toUser(JsonNode node) {
        User.Builder b = User.newBuilder()
                .setAccountId(text(node, "accountId"))
                .setAccountType(wireEnum(AccountType.class, "ACCOUNT_TYPE_",
                        text(node, "accountType"), AccountType.ACCOUNT_TYPE_UNSPECIFIED))
                .setAccountStatus(wireEnum(AccountStatus.class, "ACCOUNT_STATUS_",
                        text(node, "accountStatus"), AccountStatus.ACCOUNT_STATUS_UNSPECIFIED))
                .setDisplayName(text(node, "displayName"))
                .setPublicName(text(node, "publicName"))
                .setEmail(text(node, "email"))
                .setTimeZone(text(node, "timeZone"))
                .setIsExternalCollaborator(node.path("isExternalCollaborator").asBoolean(false));
        node.path("operations").forEach(operation -> b.addOperations(toOperation(operation)));
        if (hasText(node, "personalSpaceId")) {
            b.setPersonalSpaceId(text(node, "personalSpaceId"));
        }
        JsonNode picture = node.path("profilePicture");
        if (picture.isObject()) {
            b.setProfilePicture(toIcon(picture));
        }
        return b.build();
    }

    /**
     * Maps a REST v1 user: what {@link #toUser} maps, with the kind, the guest flag and the
     * personal space of the v1 shape.
     *
     * @param node the API object
     * @return the proto; missing fields stay unset
     */
    static User toV1User(JsonNode node) {
        User.Builder user = toUser(node).toBuilder()
                .setKind(wireEnum(UserKind.class, "USER_KIND_", text(node, "type"),
                        UserKind.USER_KIND_UNSPECIFIED))
                .setIsGuest(node.path("isGuest").asBoolean(false));
        JsonNode personalSpace = node.path("personalSpace");
        if (personalSpace.isObject() && !scalar(personalSpace.path("id")).isEmpty()) {
            user.setPersonalSpaceId(scalar(personalSpace.path("id")));
        }
        return user.build();
    }

    /** Maps a v1 {@code Icon}. */
    static Icon toIcon(JsonNode node) {
        return Icon.newBuilder().setPath(text(node, "path"))
                .setIsDefault(node.path("isDefault").asBoolean(false))
                .setWidth(node.path("width").asInt(0))
                .setHeight(node.path("height").asInt(0)).build();
    }

    /**
     * Maps a v1 {@code UserAnonymous}.
     *
     * @param node the API object
     * @return how the site shows anonymous users
     */
    static AnonymousUser toAnonymousUser(JsonNode node) {
        JsonNode picture = node.path("profilePicture");
        AnonymousUser.Builder user = AnonymousUser.newBuilder().setType(text(node, "type"))
                .setDisplayName(text(node, "displayName"));
        if (picture.isObject()) {
            user.setProfilePicture(toIcon(picture));
        }
        node.path("operations").forEach(operation -> user.addOperations(toOperation(operation)));
        return user.build();
    }

    /**
     * Maps a v1 {@code UserProperty}.
     *
     * @param node the API object
     * @return the property
     */
    static UserProperty toUserProperty(JsonNode node) {
        UserProperty.Builder property = UserProperty.newBuilder().setKey(text(node, "key"))
                .setId(scalar(node.path("id")));
        if (!node.path("value").isMissingNode()) {
            property.setValue(toPropertyValue(node.path("value")));
        }
        if (hasText(node, "lastModifiedDate")) {
            property.setLastModifiedAt(timestamp(text(node, "lastModifiedDate")));
        }
        if (hasText(node, "createdDate")) {
            property.setCreatedAt(timestamp(text(node, "createdDate")));
        }
        return property.build();
    }
}
