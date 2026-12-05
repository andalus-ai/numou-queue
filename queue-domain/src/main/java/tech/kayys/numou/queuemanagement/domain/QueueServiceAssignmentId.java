package tech.kayys.numou.queuemanagement.domain;

import java.io.Serializable;
import java.util.Objects;
import java.util.UUID;

public record QueueServiceAssignmentId(UUID value) implements Serializable {
    public QueueServiceAssignmentId {
        Objects.requireNonNull(value, "value must not be null");
    }

    public static QueueServiceAssignmentId generate() {
        return new QueueServiceAssignmentId(UUID.randomUUID());
    }

    public static QueueServiceAssignmentId of(UUID value) {
        return new QueueServiceAssignmentId(value);
    }
}
