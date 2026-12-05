package tech.kayys.numou.queuemanagement.domain;

import java.io.Serializable;
import java.util.Objects;
import java.util.UUID;

public record ServiceAgentId(UUID value) implements Serializable {
    public ServiceAgentId {
        Objects.requireNonNull(value, "value must not be null");
    }

    public static ServiceAgentId generate() {
        return new ServiceAgentId(UUID.randomUUID());
    }

    public static ServiceAgentId of(UUID value) {
        return new ServiceAgentId(value);
    }
}
