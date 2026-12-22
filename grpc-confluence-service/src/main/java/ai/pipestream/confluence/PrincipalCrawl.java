package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ChangeSource;
import ai.pipestream.confluence.v1.Group;
import ai.pipestream.confluence.v1.GroupMember;
import ai.pipestream.confluence.v1.User;
import tools.jackson.databind.JsonNode;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.LinkedHashMap;
import ai.pipestream.confluence.CrawlerBase.SecurityRead;

/**
 * Reads and emits the principals of a pass: every group with its members, and every user a
 * permission names.
 */
final class PrincipalCrawl extends CrawlerBase {

    PrincipalCrawl(Shared shared) {
        super(shared);
    }

    /**
     * Re-reads one group and its members ({@code group:<id>/member/<account id>}).
     *
     * @param id the group id
     * @param source the change source to stamp
     * @param cursor the cursor to stamp
     * @throws IOException if a REST call fails (400 or 404 when the group is gone)
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public void rereadGroup(String id, ChangeSource source, String cursor)
            throws IOException, InterruptedException {
        Group group = PeopleMapper.toGroup(client.get("/rest/api/group/by-id", Map.of("id", id)));
        emitGroup(group, true, source, cursor);
    }

    /**
     * Emits the members of a group, then the group with the completeness of
     * that read. The members are not read when the group itself was not.
     *
     * @return the account ids of the members, and whether they are all of them
     */
    private SecurityRead<Set<String>> emitGroup(Group group, boolean groupRead, ChangeSource source,
            String changeCursor) throws IOException, InterruptedException {
        Set<String> memberIds = new HashSet<>();
        boolean complete = groupRead;
        if (complete) {
            SecurityRead<List<JsonNode>> members = walkOffsets(
                    "/rest/api/group/" + group.getId() + "/membersByGroupId", "group members");
            complete = members.complete();
            for (JsonNode node : members.value()) {
                User user = PeopleMapper.toUser(node);
                emit(entity("group:" + group.getId() + "/member/" + user.getAccountId())
                        .setGroupMember(GroupMember.newBuilder().setGroupId(group.getId())
                                .setUser(user))
                        .build(), source, changeCursor);
                memberIds.add(user.getAccountId());
            }
        }
        emit(entity(group.getId()).setGroup(group).setSecurityCompleteness(completeness(complete))
                .build(), source, changeCursor);
        return new SecurityRead<>(memberIds, complete);
    }

    /**
     * Every group of the site's group directory and every group a permission
     * named this run, each with its members
     * ({@code group:<id>/member/<account id>}), then each named user and each
     * member with the operations it may do in Confluence. A group the
     * directory lists is taken from the listing; a named group it does not
     * list is read by id, and emitted UNAVAILABLE when that read fails with a
     * 4xx. A directory the account may not list (a 4xx other
     * than 429) is logged at WARN and the named groups are still emitted.
     * The sink is told whether every group and every member was read.
     */
    void crawlPrincipals(ChangeSource source, String changeCursor)
            throws IOException, InterruptedException {
        Map<String, JsonNode> listed = new TreeMap<>();
        SecurityRead<List<JsonNode>> directory = walkOffsets("/rest/api/group", "group directory");
        for (JsonNode node : directory.value()) {
            String id = node.path("id").asString("");
            if (!id.isEmpty()) {
                listed.put(id, node);
            }
        }
        Set<String> ids = new TreeSet<>(groupIds);
        ids.addAll(listed.keySet());
        Set<String> memberIds = new HashSet<>();
        boolean everyMember = directory.complete();
        for (String groupId : ids) {
            if (groupId.isEmpty()) {
                continue;
            }
            JsonNode node = listed.get(groupId);
            boolean gone = false;
            if (node == null) {
                SecurityRead<JsonNode> byId = groupById(groupId);
                node = byId.value();
                gone = node == null && byId.complete();
            }
            Group group = node == null ? Group.newBuilder().setId(groupId).build()
                    : PeopleMapper.toGroup(node);
            SecurityRead<Set<String>> members = emitGroup(group, node != null, source, changeCursor);
            memberIds.addAll(members.value());
            everyMember &= members.complete() || gone;
        }
        sink.groupsRead(directory.complete(), everyMember);
        Set<String> users = new TreeSet<>(accountIds);
        users.addAll(memberIds);
        users.remove("");
        for (String accountId : users) {
            Map<String, String> query = new LinkedHashMap<>();
            query.put("accountId", accountId);
            query.put("expand", "operations");
            SecurityRead<JsonNode> read = getSecurity("/rest/api/user", query, "user");
            if (read.value() != null) {
                emit(entity(accountId).setUser(PeopleMapper.toUser(read.value())).build(), source, changeCursor);
            }
        }
    }

    /**
     * Reads a group a permission names. No value and complete: the group is gone (400 or 404);
     * no value and not complete: the read was refused.
     */
    private SecurityRead<JsonNode> groupById(String id) throws IOException, InterruptedException {
        try {
            return new SecurityRead<>(client.get("/rest/api/group/by-id", Map.of("id", id)), true);
        } catch (ConfluenceApiException e) {
            if (!unserved(e)) {
                throw e;
            }
            boolean gone = e.status() == 400 || e.status() == 404;
            LOG.log(gone ? System.Logger.Level.INFO : System.Logger.Level.WARNING,
                    "group {0}, which a permission names, could not be read: HTTP {1}", id, e.status());
            return new SecurityRead<>(null, gone);
        }
    }

    /**
     * Walks a v1 offset-paged list ({@code start}/{@code limit}) until a
     * page shorter than the limit Confluence applied; a 4xx other than 429
     * keeps what was read and marks it incomplete.
     */
    private SecurityRead<List<JsonNode>> walkOffsets(String path, String what)
            throws IOException, InterruptedException {
        List<JsonNode> results = new ArrayList<>();
        int pageSize = config.pageSize();
        for (int start = 0; ; ) {
            JsonNode page;
            try {
                page = client.getList(path, Map.of("start", String.valueOf(start),
                        "limit", String.valueOf(pageSize)));
            } catch (ConfluenceApiException e) {
                if (!unserved(e)) {
                    throw e;
                }
                LOG.log(System.Logger.Level.WARNING, "{0} at {1} unavailable after {2} entries: HTTP {3}",
                        what, path, results.size(), e.status());
                return new SecurityRead<>(results, false);
            }
            JsonNode batch = page.path("results");
            batch.forEach(results::add);
            if (ConfluenceHandlers.lastOffsetPage(page, pageSize)) {
                return new SecurityRead<>(results, true);
            }
            start += batch.size();
        }
    }
}
