package tech.kayys.numou.queuemanagement.spi;

import tech.kayys.numou.foundation.domain.tenant.TenantId;
import tech.kayys.numou.queuemanagement.domain.QueueServiceAssignment;
import tech.kayys.numou.queuemanagement.domain.QueueServiceAssignmentId;
import tech.kayys.numou.queuemanagement.domain.ServiceAgent;
import tech.kayys.numou.queuemanagement.domain.ServiceAgentId;
import tech.kayys.numou.queuemanagement.domain.ServiceCounter;
import tech.kayys.numou.queuemanagement.domain.ServiceCounterId;

import java.util.Optional;

/**
 * Persistence contract for counter/agent assignment commands.
 * The *ForUpdate methods must lock tenant-scoped rows in a consistent order;
 * implementations must also enforce the partial unique indexes from migration V4.
 */
public interface QueueServiceOperationsPort {
    Optional<ServiceCounter> findCounterForUpdate(TenantId tenantId, ServiceCounterId counterId);

    Optional<ServiceAgent> findAgentForUpdate(TenantId tenantId, ServiceAgentId agentId);

    Optional<QueueServiceAssignment> findAssignmentForUpdate(
            TenantId tenantId, QueueServiceAssignmentId assignmentId);

    boolean hasActiveAssignmentForCounter(TenantId tenantId, ServiceCounterId counterId);

    boolean hasActiveAssignmentForAgent(TenantId tenantId, ServiceAgentId agentId);

    /** True while an assignment still owns a CALLED or SERVING entry. */
    default boolean hasActiveServiceEntries(TenantId tenantId, QueueServiceAssignmentId assignmentId) {
        throw new UnsupportedOperationException("Active service-entry checks are not supported by this adapter");
    }

    void saveCounter(ServiceCounter counter);

    void saveAgent(ServiceAgent agent);

    void saveAssignment(QueueServiceAssignment assignment);
}
