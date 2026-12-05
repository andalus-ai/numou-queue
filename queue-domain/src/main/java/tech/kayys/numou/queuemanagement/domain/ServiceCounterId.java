package tech.kayys.numou.queuemanagement.domain;

import java.io.Serializable;
import java.util.Objects;
import java.util.UUID;

public record ServiceCounterId(UUID value) implements Serializable {
    public ServiceCounterId {
        Objects.requireNonNull(value, "value must not be null");
    }

    public static ServiceCounterId generate() {
        return new ServiceCounterId(UUID.randomUUID());
    }

    public static ServiceCounterId of(UUID value) {
        return new ServiceCounterId(value);
    }
}
