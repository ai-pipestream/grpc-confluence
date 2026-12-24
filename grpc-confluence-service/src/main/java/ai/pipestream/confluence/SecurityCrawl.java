package ai.pipestream.confluence;

import ai.pipestream.confluence.CrawlerBase.OwnerRead;
import ai.pipestream.confluence.CrawlerBase.SecurityRead;
import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.ContentAccessChain;
import ai.pipestream.confluence.v1.ContentAccessOwner;
import ai.pipestream.confluence.v1.ContentPermission;
import ai.pipestream.confluence.v1.ContentPermissionPrincipalType;
import ai.pipestream.confluence.v1.ContentRef;
import ai.pipestream.confluence.v1.ContentType;
import ai.pipestream.confluence.v1.PrincipalType;
import ai.pipestream.confluence.v1.RestrictionState;
import ai.pipestream.confluence.v1.Space;
import ai.pipestream.confluence.v1.SpaceAccess;
import ai.pipestream.confluence.v1.SpacePermissionAssignment;
import ai.pipestream.confluence.v1.SpacePermissionPrincipalType;
import ai.pipestream.confluence.v1.SpaceRoleAssignment;
import ai.pipestream.integration.v1.AclCompleteness;
import tools.jackson.databind.JsonNode;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * Reads and emits security data: the grants of a space, and the restriction state, direct
 * permissions and owner chain of each restrictable item.
 */
final class SecurityCrawl extends CrawlerBase {

    SecurityCrawl(Shared shared) {
        super(shared);
    }

    /** The most ancestors one {@code ancestors} read returns. */
    private static final int ANCESTORS_LIMIT = 250;

    /**
     * Space permission assignments and role assignments of one space.
     *
     * @return whether both lists were read in full
     */
    AclCompleteness crawlSpaceSecurity(Space space, ChangeSource source,
            String changeCursor, Map<String, Long> counts) throws IOException, InterruptedException {
        if (!passState.security) {
            return AclCompleteness.ACL_COMPLETENESS_UNSPECIFIED;
        }
        return readWithin(ChangeSink.Origin.ofSpace(space.getId()),
                () -> readSpaceSecurity(space, source, changeCursor, counts));
    }

    /** The reads and records of {@link #crawlSpaceSecurity}. */
    AclCompleteness readSpaceSecurity(Space space, ChangeSource source,
            String changeCursor, Map<String, Long> counts) throws IOException, InterruptedException {
        String owner = "space:" + space.getId();
        SpaceAccess.Builder access = SpaceAccess.newBuilder().setSpaceId(space.getId());
        Map<String, String> limit = Map.of("limit", String.valueOf(config.pageSize()));
        SecurityRead<List<JsonNode>> permissions = listSecurity(
                "/api/v2/spaces/" + space.getId() + "/permissions", limit, "space permissions");
        for (JsonNode node : permissions.value()) {
            SpacePermissionAssignment assignment = PermissionMapper.toSpacePermissionAssignment(node);
            if (assignment.getPrincipal().getType() == SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_GROUP) {
                groupIds.add(assignment.getPrincipal().getId());
            } else if (assignment.getPrincipal().getType()
                    == SpacePermissionPrincipalType.SPACE_PERMISSION_PRINCIPAL_TYPE_USER) {
                accountIds.add(assignment.getPrincipal().getId());
            }
            String identity = !assignment.getId().isEmpty() ? assignment.getId()
                    : wire(assignment.getPrincipal().getType().name(), "SPACE_PERMISSION_PRINCIPAL_TYPE_")
                            + "/" + assignment.getPrincipal().getId() + "/"
                            + wire(assignment.getOperation().getKey().name(), "SPACE_PERMISSION_OPERATION_KEY_")
                            + "/" + wire(assignment.getOperation().getTargetType().name(),
                                    "SPACE_PERMISSION_OPERATION_TARGET_TYPE_");
            emit(entity(owner + "/permission/" + identity)
                    .setSpacePermissionAssignment(assignment).build(), source, changeCursor);
            access.addPermissions(assignment);
            count(counts, "space_permission_assignment");
        }
        // Role-based-access tenants only; classic tenants answer 404 (not served).
        SecurityRead<List<JsonNode>> roles = listSecurity(
                "/api/v2/spaces/" + space.getId() + "/role-assignments", limit,
                "space role assignments");
        for (JsonNode node : roles.value()) {
            SpaceRoleAssignment assignment = PermissionMapper.toSpaceRoleAssignment(node);
            if (assignment.getPrincipal().getPrincipalType() == PrincipalType.PRINCIPAL_TYPE_GROUP) {
                groupIds.add(assignment.getPrincipal().getPrincipalId());
            } else if (assignment.getPrincipal().getPrincipalType() == PrincipalType.PRINCIPAL_TYPE_USER) {
                accountIds.add(assignment.getPrincipal().getPrincipalId());
            }
            emit(entity(owner + "/role-assignment/" + assignment.getRoleId() + "/"
                    + wire(assignment.getPrincipal().getPrincipalType().name(), "PRINCIPAL_TYPE_")
                    + "/" + assignment.getPrincipal().getPrincipalId())
                    .setSpaceRoleAssignment(assignment).build(), source, changeCursor);
            access.addRoleAssignments(assignment);
            count(counts, "space_role_assignment");
        }
        AclCompleteness completeness = completeness(permissions.complete() && roles.complete());
        emit(entity(owner + "/access").setSpaceAccess(access).setSecurityCompleteness(completeness).build(),
                source, changeCursor);
        return completeness;
    }

    /**
     * Direct permissions and restriction state of one page, blog post,
     * whiteboard, database or folder. The restriction-state record is
     * emitted on every call, after the permission entries and even when
     * its route failed, as the owner's per-run {@link AclCompleteness}
     * marker; a failed read leaves its state UNSPECIFIED.
     *
     * @param segment the v2 route segment ({@code pages}, ...)
     * @param kind the entity-id owner prefix ({@code page}, ...)
     * @param spaceId the space the owner is in
     * @return whether every security read of the owner was complete
     */
    AclCompleteness crawlSecurity(String segment, String kind, String id,
            String spaceId, ChangeSource source, String changeCursor, Map<String, Long> counts)
            throws IOException, InterruptedException {
        if (!passState.security) {
            return AclCompleteness.ACL_COMPLETENESS_UNSPECIFIED;
        }
        return readWithin(ChangeSink.Origin.ofSpace(spaceId).on(kind, id),
                () -> readSecurity(segment, kind, id, spaceId, source, changeCursor, counts));
    }

    /** The reads and records of {@link #crawlSecurity}. */
    AclCompleteness readSecurity(String segment, String kind, String id,
            String spaceId, ChangeSource source, String changeCursor, Map<String, Long> counts)
            throws IOException, InterruptedException {
        String owner = kind + ":" + id;
        OwnerRead read = readOwner(segment, id);
        for (ContentPermission permission : read.permissions()) {
            String principalId = permission.getPrincipal().getPrincipalId();
            if (permission.getPrincipal().getPrincipalType()
                    == ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_GROUP) {
                groupIds.add(principalId);
            } else if (permission.getPrincipal().getPrincipalType()
                    == ContentPermissionPrincipalType.CONTENT_PERMISSION_PRINCIPAL_TYPE_USER) {
                accountIds.add(principalId);
            }
            emit(entity(owner + "/permission/"
                    + wire(permission.getOperation().name(), "CONTENT_PERMISSION_OPERATION_") + "/"
                    + wire(permission.getPrincipal().getPrincipalType().name(),
                            "CONTENT_PERMISSION_PRINCIPAL_TYPE_")
                    + "/" + principalId)
                    .setContentPermission(permission).build(), source, changeCursor);
            count(counts, "content_permission");
        }
        AclCompleteness completeness = completeness(read.complete());
        emit(entity(owner + "/restriction-state").setRestrictionState(read.state())
                .setSecurityCompleteness(completeness).build(), source, changeCursor);
        count(counts, "restriction_state");
        boolean chain = crawlAccessChain(segment, kind, id, spaceId, source, changeCursor, counts);
        AccessListing access = passState.access.get(spaceId);
        if (access != null && !(read.complete() && chain)) {
            access.incomplete(id);
        }
        return completeness;
    }

    /**
     * The restriction state and direct permissions of one owner, read once
     * per run: a later call for the same owner waits for and shares the
     * first read.
     */
    private OwnerRead readOwner(String segment, String id) throws IOException, InterruptedException {
        CompletableFuture<OwnerRead> mine = new CompletableFuture<>();
        CompletableFuture<OwnerRead> first = ownerReads.putIfAbsent(segment + "/" + id, mine);
        if (first != null) {
            try {
                return first.get();
            } catch (ExecutionException e) {
                rethrow(e.getCause());
                throw new IllegalStateException(e.getCause());
            }
        }
        try {
            String path = "/api/v2/" + segment + "/" + id;
            SecurityRead<List<JsonNode>> permissions = listSecurity(path + "/permissions",
                    Map.of("limit", String.valueOf(config.pageSize())), "content permissions");
            SecurityRead<JsonNode> state = getSecurity(path + "/restriction-state", "restriction state");
            OwnerRead read = new OwnerRead(state.value() == null ? RestrictionState.getDefaultInstance()
                    : PermissionMapper.toRestrictionState(state.value()),
                    permissions.value().stream().map(PermissionMapper::toContentPermission).toList(),
                    permissions.complete() && state.complete());
            mine.complete(read);
            return read;
        } catch (IOException | InterruptedException | RuntimeException e) {
            mine.completeExceptionally(e);
            ownerReads.remove(segment + "/" + id, mine);
            throw e;
        }
    }

    /**
     * The owner chain of one content item: the item, then each ancestor
     * that can carry restrictions, nearest first, emitted as
     * {@code <kind>:<id>/access}. Blog posts have no tree, so their chain
     * is the item alone. A 4xx other than 404 on the ancestors read marks
     * the record UNAVAILABLE.
     *
     * @return whether every read of the chain was complete
     */
    private boolean crawlAccessChain(String segment, String kind, String id, String spaceId,
            ChangeSource source, String changeCursor, Map<String, Long> counts)
            throws IOException, InterruptedException {
        ContentType type = contentType(kind);
        ContentAccessChain.Builder chain = ContentAccessChain.newBuilder().setSpaceId(spaceId);
        boolean complete = addOwner(chain, type, id);
        if (type != ContentType.CONTENT_TYPE_BLOG_POST) {
            List<JsonNode> ancestors = new ArrayList<>();
            Set<String> seen = new HashSet<>();
            String path = "/api/v2/" + segment + "/" + id;
            while (path != null) {
                SecurityRead<JsonNode> read = getSecurity(path + "/ancestors",
                        Map.of("limit", String.valueOf(ANCESTORS_LIMIT)), "ancestors");
                complete &= read.complete();
                List<JsonNode> batch = new ArrayList<>();
                if (read.value() != null) {
                    ConfluenceClient.requireResults(read.value(), path + "/ancestors")
                            .forEach(batch::add);
                }
                ancestors.addAll(0, batch);
                path = null;
                if (batch.size() >= ANCESTORS_LIMIT) {
                    JsonNode top = batch.getFirst();
                    ContentType topType = contentType(top.path("type").asString(""));
                    String topId = top.path("id").asString("");
                    if (topType != null && !topId.isEmpty() && seen.add(topType + "/" + topId)) {
                        path = "/api/v2/" + segmentOf(topType) + "/" + topId;
                    }
                }
            }
            for (JsonNode ancestor : ancestors.reversed()) {
                ContentType ancestorType = contentType(ancestor.path("type").asString(""));
                String ancestorId = ancestor.path("id").asString("");
                if (ancestorType != null && ancestorType != ContentType.CONTENT_TYPE_BLOG_POST
                        && !ancestorId.isEmpty()) {
                    complete &= addOwner(chain, ancestorType, ancestorId);
                }
            }
        }
        emit(entity(kind + ":" + id + "/access").setAccessChain(chain)
                .setSecurityCompleteness(completeness(complete)).build(), source, changeCursor);
        count(counts, "access_chain");
        return complete;
    }

    /** Adds one owner with its security reads to {@code chain}; whether they were complete. */
    private boolean addOwner(ContentAccessChain.Builder chain, ContentType type, String id)
            throws IOException, InterruptedException {
        OwnerRead read = readOwner(segmentOf(type), id);
        chain.addOwners(ContentAccessOwner.newBuilder()
                .setContent(ContentRef.newBuilder().setType(type).setId(id))
                .setRestrictionState(read.state()).addAllPermissions(read.permissions()));
        return read.complete();
    }
}
