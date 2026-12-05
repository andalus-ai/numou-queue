package tech.kayys.numou.queuemanagement.domain;

import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.time.Instant;
import java.util.Objects;

/**
 * Time-bounded association of one service agent with one queue counter.
 * The persistence adapter must enforce one active assignment per agent and counter.
 */
public final class QueueServiceAssignment {
    private final QueueServiceAssignmentId id;
    private final TenantId tenantId;
    private final QueueId queueId;
    private final ServiceCounterId counterId;
    private final ServiceAgentId agentId;
    private final Instant assignedAt;
    private Instant releasedAt;

    private QueueServiceAssignment(QueueServiceAssignmentId id, TenantId tenantId, QueueId queueId, ServiceCounterId counterId,
                                   ServiceAgentId agentId, Instant assignedAt, Instant releasedAt) {
        this.id = Objects.requireNonNull(id, "id must not be null");
        this.tenantId = Objects.requireNonNull(tenantId, "tenantId must not be null");
        this.queueId = Objects.requireNonNull(queueId, "queueId must not be null");
        this.counterId = Objects.requireNonNull(counterId, "counterId must not be null");
        this.agentId = Objects.requireNonNull(agentId, "agentId must not be null");
        this.assignedAt = Objects.requireNonNull(assignedAt, "assignedAt must not be null");
        if (releasedAt != null && releasedAt.isBefore(assignedAt)) {
            throw new IllegalArgumentException("releasedAt cannot be before assignedAt");
        }
        this.releasedAt = releasedAt;
    }

    public static QueueServiceAssignment assign(ServiceCounter counter, ServiceAgent agent, Instant now) {
        Objects.requireNonNull(counter, "counter must not be null");
        Objects.requireNonNull(agent, "agent must not be null");
        if (!counter.isOpen()) throw new IllegalStateException("Cannot assign an agent to a closed counter");
        if (!agent.canBeAssigned()) throw new IllegalStateException("Agent is not available for assignment");
        Objects.requireNonNull(now, "now must not be null");
        if (!counter.tenantId().equals(agent.tenantId())) {
            throw new IllegalArgumentException("Counter and agent must belong to the same tenant");
        }
        agent.markBusy();
        return new QueueServiceAssignment(QueueServiceAssignmentId.generate(), counter.tenantId(), counter.queueId(), counter.id(),
                agent.id(), now, null);
    }

    public static QueueServiceAssignment reconstitute(QueueServiceAssignmentId id, TenantId tenantId, QueueId queueId,
                                                       ServiceCounterId counterId, ServiceAgentId agentId,
                                                       Instant assignedAt, Instant releasedAt) {
        return new QueueServiceAssignment(id, tenantId, queueId, counterId, agentId, assignedAt, releasedAt);
    }

    public void release(ServiceAgent agent, Instant now) {
        Objects.requireNonNull(agent, "agent must not be null");
        if (releasedAt != null) throw new IllegalStateException("Assignment is already released");
        if (!tenantId.equals(agent.tenantId()) || !agentId.equals(agent.id())) {
            throw new IllegalArgumentException("Agent does not own this assignment");
        }
        if (now == null || now.isBefore(assignedAt)) {
            throw new IllegalArgumentException("release time cannot be before assignment time");
        }
        agent.markAvailable();
        releasedAt = now;
    }

    public QueueServiceAssignmentId id() { return id; }
    public TenantId tenantId() { return tenantId; }
    public QueueId queueId() { return queueId; }
    public ServiceCounterId counterId() { return counterId; }
    public ServiceAgentId agentId() { return agentId; }
    public Instant assignedAt() { return assignedAt; }
    public Instant releasedAt() { return releasedAt; }
    public boolean isActive() { return releasedAt == null; }
}
