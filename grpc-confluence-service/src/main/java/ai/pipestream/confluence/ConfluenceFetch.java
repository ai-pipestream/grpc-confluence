package ai.pipestream.confluence;

import ai.pipestream.confluence.v1.ConfluenceChange;
import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.confluence.v1.ConfluenceSnapshot;
import ai.pipestream.confluence.v1.FetchOptions;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.KindRole;
import io.grpc.Status;
import java.io.IOException;
import java.time.InstantSource;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * One Fetch of the connector platform: reads one entity through the
 * crawler, the way a pass reads it, so that its envelope is the one Extract
 * sends for the same state of the site.
 */
final class ConfluenceFetch {

    private final ConfluenceConnectorConfig config;
    private final ConfluenceClient client;
    private final InstantSource clock;

    /**
     * Creates the reader of one connection.
     *
     * @param config the connection's site, credentials and defaults
     * @param client the connection's REST client
     * @param clock the time source the crawler takes
     */
    ConfluenceFetch(ConfluenceConnectorConfig config, ConfluenceClient client, InstantSource clock) {
        this.config = config;
        this.client = client;
        this.clock = clock;
    }

    /**
     * Reads the entity a request names.
     *
     * @param request the fetch
     * @param options the request's options, or the default instance
     * @return the envelope; an attachment's carries its download URL as the content reference
     * @throws IOException when Confluence cannot be read (404 when the entity is gone)
     * @throws InterruptedException when the calling thread is interrupted
     * @throws io.grpc.StatusRuntimeException INVALID_ARGUMENT for a request
     *         the connector cannot run, FAILED_PRECONDITION for a revision
     *         that is not the current one or an entity whose space cannot be
     *         found
     */
    Entity read(FetchRequest request, FetchOptions options) throws IOException, InterruptedException {
        String connectionId = request.getConnection().getConnectionId();
        EntityRef ref = request.getRef();
        if (!ref.getConnectorId().equals(ConfluenceKinds.CONNECTOR_ID) || !ref.getConnectionId().equals(connectionId)
                || ref.getNativeId().isEmpty()) {
            throw invalid("ref must name an entity of this connection (connector " + ConfluenceKinds.CONNECTOR_ID
                    + ") by its native id");
        }
        if (!ConfluenceKinds.FETCHED.contains(ref.getKind())) {
            throw invalid("kind " + ref.getKind() + " is not a kind Fetch reads");
        }
        String bodyFormat = ConfluenceExtract.bodyFormat(options.getBodyFormat(), config.bodyFormat());
        ConfluenceConnectorConfig scope = new ConfluenceConnectorConfig(config.baseUrl(), config.email(),
                config.apiToken(), config.spaces(), config.pageSize(), bodyFormat, config.maxAttachmentBytes(),
                config.apiBaseUrl());
        Capture capture = new Capture(ref);
        ConfluenceCrawler crawler = new ConfluenceCrawler(scope, client, capture, clock);
        if (!request.getIncludeSecurity()) {
            crawler.withoutSecurity();
        }
        try {
            crawler.readOne(ref.getKind(), ref.getNativeId());
        } catch (IllegalArgumentException e) {
            // A native id that does not have the form of its kind.
            throw invalid(e.getMessage());
        }
        Captured read = capture.read.get();
        if (read == null) {
            throw Status.NOT_FOUND.withDescription(ref.getKind() + " " + ref.getNativeId()
                    + " was not read: Confluence answered with another item").asRuntimeException();
        }
        boolean partial = !bodyFormat.equals(config.bodyFormat()) && ConfluenceEntities.hasBody(read.record());
        Entity entity;
        try {
            entity = ConfluenceEntities.toEntity(connectionId, read.record(), read.origin(),
                    request.getIncludeSecurity(), partial);
        } catch (IllegalStateException e) {
            throw Status.FAILED_PRECONDITION.withDescription(ref.getKind() + " " + ref.getNativeId()
                    + " names no page, blog post or custom content, so its space is not known").asRuntimeException();
        }
        if (!request.getRevisionId().isEmpty() && !request.getRevisionId().equals(entity.getRevisionId())) {
            throw ConnectorErrors.contentUnavailable(ref.getKind() + " " + ref.getNativeId()
                    + " is no longer at revision " + request.getRevisionId()
                    + "; this connector reads the current revision only");
        }
        return entity;
    }

    /**
     * Reads the access control entities of one item or space, as a pass with
     * security sends them.
     *
     * @param connectionId the catalog connection
     * @param ownerKind {@code page}, {@code blogpost}, {@code whiteboard},
     *        {@code database}, {@code folder} or {@code space}
     * @param ownerId the id of that item or space
     * @return the entities by their ref
     * @throws IOException when Confluence cannot be read (404 when the owner is gone)
     * @throws InterruptedException when the calling thread is interrupted
     * @throws IllegalArgumentException for an owner whose access control no pass reads
     */
    Map<EntityRef, Entity> access(String connectionId, String ownerKind, String ownerId)
            throws IOException, InterruptedException {
        Kept kept = new Kept(connectionId, Set.of(KindRole.KIND_ROLE_ACCESS_CONTROL));
        new ConfluenceCrawler(config, client, kept, clock).readAccess(ownerKind, ownerId);
        return new LinkedHashMap<>(kept.read);
    }

    /**
     * Reads a group and its members, as a pass sends them.
     *
     * @param connectionId the catalog connection
     * @param groupId the id of the group
     * @return the group and one entity for each member, by their ref
     * @throws IOException when Confluence cannot be read (404 when the group is gone)
     * @throws InterruptedException when the calling thread is interrupted
     */
    Map<EntityRef, Entity> group(String connectionId, String groupId) throws IOException, InterruptedException {
        Kept kept = new Kept(connectionId, Set.of(KindRole.KIND_ROLE_PRINCIPAL, KindRole.KIND_ROLE_MEMBERSHIP));
        new ConfluenceCrawler(config, client, kept, clock).readOne("group", groupId);
        return new LinkedHashMap<>(kept.read);
    }

    private static io.grpc.StatusRuntimeException invalid(String message) {
        return Status.INVALID_ARGUMENT.withDescription(message).asRuntimeException();
    }

    /** Keeps every record of the given roles as the entity a pass sends for it. */
    private static final class Kept implements ChangeSink {

        private final String connectionId;
        private final Set<KindRole> roles;
        private final Map<EntityRef, Entity> read = Collections.synchronizedMap(new LinkedHashMap<>());

        Kept(String connectionId, Set<KindRole> roles) {
            this.connectionId = connectionId;
            this.roles = roles;
        }

        @Override
        public void emit(ConfluenceChange change) {
            emit(change, Origin.NONE);
        }

        @Override
        public void emit(ConfluenceChange change, Origin origin) {
            ConfluenceEntity record = change.getEntity();
            if (roles.contains(ConfluenceKinds.role(ConfluenceEntities.kind(record)))) {
                Entity entity = ConfluenceEntities.toEntity(connectionId, record, origin, false, false);
                read.put(entity.getRef(), entity);
            }
        }

        @Override
        public void snapshot(ConfluenceSnapshot snapshot) {
            throw new IllegalStateException("a read of one owner sweeps no space");
        }
    }

    /** A record the crawler emitted and where it read it. */
    private record Captured(ConfluenceEntity record, ChangeSink.Origin origin) {
    }

    /** Keeps the record of the entity a fetch names and drops the security records read with it. */
    private static final class Capture implements ChangeSink {

        private final EntityRef ref;
        private final AtomicReference<Captured> read = new AtomicReference<>();

        Capture(EntityRef ref) {
            this.ref = ref;
        }

        @Override
        public void emit(ConfluenceChange change) {
            emit(change, Origin.NONE);
        }

        @Override
        public void emit(ConfluenceChange change, Origin origin) {
            ConfluenceEntity record = change.getEntity();
            String kind = ConfluenceEntities.kind(record);
            if (kind.equals(ref.getKind())
                    && ConfluenceEntities.nativeId(kind, record.getEntityId(), origin).equals(ref.getNativeId())) {
                read.set(new Captured(record, origin));
            }
        }

        @Override
        public void snapshot(ConfluenceSnapshot snapshot) {
            throw new IllegalStateException("a fetch sweeps no space");
        }
    }
}
