package tech.kayys.numou.queuemanagement.domain;

import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.util.Objects;

/**
 * Queue-facing service-agent availability projection. HR/workforce identity and employment
 * data remain owned by the workforce/customer identity capabilities.
 */
public final class ServiceAgent {
    private final ServiceAgentId id;
    private final TenantId tenantId;
    private final String externalReference;
    private String displayName;
    private ServiceAgentStatus status;

    private ServiceAgent(ServiceAgentId id, TenantId tenantId, String externalReference,
                         String displayName, ServiceAgentStatus status) {
        this.id = Objects.requireNonNull(id, "id must not be null");
        this.tenantId = Objects.requireNonNull(tenantId, "tenantId must not be null");
        this.externalReference = required(externalReference, "externalReference", 200);
        this.displayName = required(displayName, "displayName", 120);
        this.status = Objects.requireNonNull(status, "status must not be null");
    }

    public static ServiceAgent register(ServiceAgentId id, TenantId tenantId,
                                        String externalReference, String displayName) {
        return new ServiceAgent(id, tenantId, externalReference, displayName, ServiceAgentStatus.AVAILABLE);
    }

    public static ServiceAgent reconstitute(ServiceAgentId id, TenantId tenantId,
                                             String externalReference, String displayName,
                                             ServiceAgentStatus status) {
        return new ServiceAgent(id, tenantId, externalReference, displayName, status);
    }

    public void rename(String displayName) {
        if (status == ServiceAgentStatus.OFFLINE) throw new IllegalStateException("Offline agent cannot be changed");
        this.displayName = required(displayName, "displayName", 120);
    }

    public void markBusy() {
        require(ServiceAgentStatus.AVAILABLE);
        status = ServiceAgentStatus.BUSY;
    }

    public void markAvailable() {
        require(ServiceAgentStatus.BUSY);
        status = ServiceAgentStatus.AVAILABLE;
    }

    public void startBreak() {
        if (status != ServiceAgentStatus.AVAILABLE) {
            throw new IllegalStateException("Only an available agent can start a break");
        }
        status = ServiceAgentStatus.ON_BREAK;
    }

    public void endBreak() {
        require(ServiceAgentStatus.ON_BREAK);
        status = ServiceAgentStatus.AVAILABLE;
    }

    public void goOffline() {
        if (status == ServiceAgentStatus.BUSY) {
            throw new IllegalStateException("Busy agent must be released from the active service first");
        }
        if (status == ServiceAgentStatus.OFFLINE) throw new IllegalStateException("Agent is already offline");
        status = ServiceAgentStatus.OFFLINE;
    }

    public void goOnline() {
        require(ServiceAgentStatus.OFFLINE);
        status = ServiceAgentStatus.AVAILABLE;
    }

    private void require(ServiceAgentStatus expected) {
        if (status != expected) throw new IllegalStateException("Expected " + expected + " but was " + status);
    }

    private static String required(String value, String name, int max) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(name + " must not be blank");
        String normalized = value.trim();
        if (normalized.length() > max) throw new IllegalArgumentException(name + " exceeds " + max + " characters");
        return normalized;
    }

    public ServiceAgentId id() { return id; }
    public TenantId tenantId() { return tenantId; }
    public String externalReference() { return externalReference; }
    public String displayName() { return displayName; }
    public ServiceAgentStatus status() { return status; }
    public boolean canBeAssigned() { return status == ServiceAgentStatus.AVAILABLE; }
}
