package tech.kayys.numou.queuemanagement.domain;

import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.util.Locale;
import java.util.Objects;

/**
 * A tenant-owned physical or virtual service position. Counter lifecycle is independent
 * of queue-entry lifecycle; a counter never owns the source business record.
 */
public final class ServiceCounter {
    private final ServiceCounterId id;
    private final TenantId tenantId;
    private final QueueId queueId;
    private final String code;
    private String displayName;
    private ServiceCounterStatus status;

    private ServiceCounter(ServiceCounterId id, TenantId tenantId, QueueId queueId,
                           String code, String displayName, ServiceCounterStatus status) {
        this.id = Objects.requireNonNull(id, "id must not be null");
        this.tenantId = Objects.requireNonNull(tenantId, "tenantId must not be null");
        this.queueId = Objects.requireNonNull(queueId, "queueId must not be null");
        this.code = normalizeCode(code);
        this.displayName = required(displayName, "displayName", 120);
        this.status = Objects.requireNonNull(status, "status must not be null");
    }

    public static ServiceCounter create(ServiceCounterId id, TenantId tenantId, QueueId queueId,
                                        String code, String displayName) {
        return new ServiceCounter(id, tenantId, queueId, code, displayName, ServiceCounterStatus.OPEN);
    }

    public static ServiceCounter reconstitute(ServiceCounterId id, TenantId tenantId, QueueId queueId,
                                               String code, String displayName, ServiceCounterStatus status) {
        return new ServiceCounter(id, tenantId, queueId, code, displayName, status);
    }

    public void rename(String displayName) {
        ensureOpen();
        this.displayName = required(displayName, "displayName", 120);
    }

    public void close() {
        if (status == ServiceCounterStatus.CLOSED) {
            throw new IllegalStateException("Counter is already closed");
        }
        status = ServiceCounterStatus.CLOSED;
    }

    public void reopen() {
        if (status != ServiceCounterStatus.CLOSED) {
            throw new IllegalStateException("Only a closed counter can be reopened");
        }
        status = ServiceCounterStatus.OPEN;
    }

    private void ensureOpen() {
        if (status != ServiceCounterStatus.OPEN) {
            throw new IllegalStateException("Closed counter cannot be changed");
        }
    }

    private static String normalizeCode(String value) {
        String code = required(value, "code", 64).toUpperCase(Locale.ROOT);
        if (!code.matches("[A-Z0-9][A-Z0-9._-]{0,63}")) {
            throw new IllegalArgumentException("code contains unsupported characters");
        }
        return code;
    }

    private static String required(String value, String name, int max) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(name + " must not be blank");
        String normalized = value.trim();
        if (normalized.length() > max) throw new IllegalArgumentException(name + " exceeds " + max + " characters");
        return normalized;
    }

    public ServiceCounterId id() { return id; }
    public TenantId tenantId() { return tenantId; }
    public QueueId queueId() { return queueId; }
    public String code() { return code; }
    public String displayName() { return displayName; }
    public ServiceCounterStatus status() { return status; }
    public boolean isOpen() { return status == ServiceCounterStatus.OPEN; }
}
