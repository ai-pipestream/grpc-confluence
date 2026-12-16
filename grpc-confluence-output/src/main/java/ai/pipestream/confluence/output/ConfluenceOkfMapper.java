package ai.pipestream.confluence.output;

import ai.pipestream.confluence.v1.ConfluenceEntity;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.OkfEntityMapper;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import java.util.Optional;

/**
 * Maps Confluence connector entities onto OKF catalog entries for the OKF
 * sink: the payload of an entity is the {@link ConfluenceEntity} variant its
 * kind names, mapped by {@link ConfluenceCatalog}.
 */
public final class ConfluenceOkfMapper implements OkfEntityMapper {

    /** The Confluence connector's id. */
    public static final String CONNECTOR_ID = "confluence";

    /**
     * Creates the mapper (ServiceLoader).
     */
    public ConfluenceOkfMapper() {
    }

    @Override
    public String connectorId() {
        return CONNECTOR_ID;
    }

    @Override
    public Optional<CatalogEntry> entry(Entity entity) {
        FieldDescriptor variant = ConfluenceEntity.getDescriptor().findFieldByName(entity.getRef().getKind());
        if (variant == null || variant.getContainingOneof() == null || !entity.hasPayload()) {
            return Optional.empty();
        }
        String type = variant.getMessageType().getFullName();
        if (!entity.getPayload().getTypeUrl().endsWith("/" + type)) {
            throw new IllegalArgumentException(entity.getRef().getKind() + " " + entity.getRef().getNativeId()
                    + " carries a " + entity.getPayload().getTypeUrl() + ", not a " + type);
        }
        ConfluenceEntity.Builder record = ConfluenceEntity.newBuilder().setEntityId(entity.getRef().getNativeId());
        try {
            Message payload = record.newBuilderForField(variant).mergeFrom(entity.getPayload().getValue()).build();
            record.setField(variant, payload);
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("the payload of " + entity.getRef().getNativeId()
                    + " is not a readable " + type, e);
        }
        if (entity.hasObservedAt()) {
            record.setIngestedAt(entity.getObservedAt());
        }
        return Optional.of(ConfluenceCatalog.from(record.build()));
    }

    @Override
    public String title() {
        return "Confluence";
    }

    @Override
    public String description() {
        return "OKF v0.2 capture of the Confluence entities delivered to the OKF sink.";
    }

    @Override
    public String actor() {
        return ConfluenceCatalog.ACTOR;
    }

    @Override
    public String software() {
        return "grpc-confluence/okf-producer";
    }
}
