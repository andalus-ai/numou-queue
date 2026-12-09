package tech.kayys.numou.queuemanagement.application;

import tech.kayys.numou.queuemanagement.domain.QueueServiceAssignment;
import tech.kayys.numou.queuemanagement.domain.QueueServiceAssignmentId;
import tech.kayys.numou.queuemanagement.domain.ServiceAgent;
import tech.kayys.numou.queuemanagement.domain.ServiceAgentId;
import tech.kayys.numou.queuemanagement.domain.ServiceCounter;
import tech.kayys.numou.queuemanagement.domain.ServiceCounterId;
import tech.kayys.numou.queuemanagement.spi.QueueAuditRecord;
import tech.kayys.numou.queuemanagement.spi.QueueCommandContext;
import tech.kayys.numou.queuemanagement.spi.QueueCommandResult;
import tech.kayys.numou.queuemanagement.spi.QueueCommandTransactionPort;
import tech.kayys.numou.queuemanagement.spi.QueueEventRecord;
import tech.kayys.numou.queuemanagement.spi.QueueServiceOperationsPort;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Tenant-scoped, idempotent counter/agent assignment orchestration. */
public final class QueueServiceAssignmentService {
    private static final int EVENT_SCHEMA_VERSION = 1;

    private final QueueServiceOperationsPort operations;
    private final QueueCommandTransactionPort transactions;

    public QueueServiceAssignmentService(QueueServiceOperationsPort operations,
                                         QueueCommandTransactionPort transactions) {
        this.operations = Objects.requireNonNull(operations, "operations must not be null");
        this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    }

    public QueueServiceAssignment assign(QueueCommandContext context,
                                         ServiceCounterId counterId, ServiceAgentId agentId) {
        Objects.requireNonNull(context, "context must not be null");
        Objects.requireNonNull(counterId, "counterId must not be null");
        Objects.requireNonNull(agentId, "agentId must not be null");
        return transactions.execute(context, "queue.service-assignment.assign",
                QueueRequestFingerprint.sha256("queue.service-assignment.assign",
                        counterId.value().toString(), agentId.value().toString()), () -> {
            ServiceCounter counter = operations.findCounterForUpdate(context.tenantId(), counterId)
                    .orElseThrow(() -> new IllegalArgumentException("Service counter not found"));
            ServiceAgent agent = operations.findAgentForUpdate(context.tenantId(), agentId)
                    .orElseThrow(() -> new IllegalArgumentException("Service agent not found"));
            if (!context.tenantId().equals(counter.tenantId()) || !context.tenantId().equals(agent.tenantId())) {
                throw new IllegalArgumentException("Counter or agent is outside the authenticated tenant");
            }
            if (operations.hasActiveAssignmentForCounter(context.tenantId(), counterId)) {
                throw new IllegalStateException("Counter already has an active service agent");
            }
            if (operations.hasActiveAssignmentForAgent(context.tenantId(), agentId)) {
                throw new IllegalStateException("Service agent already has an active counter assignment");
            }
            QueueServiceAssignment assignment = QueueServiceAssignment.assign(counter, agent, context.occurredAt());
            operations.saveAgent(agent);
            operations.saveAssignment(assignment);
            return result(context, assignment, "QueueServiceAgentAssigned", "SERVICE_AGENT_ASSIGNED");
        });
    }

    public QueueServiceAssignment release(QueueCommandContext context,
                                          QueueServiceAssignmentId assignmentId) {
        Objects.requireNonNull(context, "context must not be null");
        Objects.requireNonNull(assignmentId, "assignmentId must not be null");
        return transactions.execute(context, "queue.service-assignment.release",
                QueueRequestFingerprint.sha256("queue.service-assignment.release",
                        assignmentId.value().toString()), () -> {
            QueueServiceAssignment assignment = operations.findAssignmentForUpdate(
                    context.tenantId(), assignmentId)
                    .orElseThrow(() -> new IllegalArgumentException("Service assignment not found"));
            if (!context.tenantId().equals(assignment.tenantId())) {
                throw new IllegalArgumentException("Assignment is outside the authenticated tenant");
            }
            if (operations.hasActiveServiceEntries(context.tenantId(), assignmentId)) {
                throw new IllegalStateException("Cannot release an assignment while an entry is called or being served");
            }
            ServiceAgent agent = operations.findAgentForUpdate(context.tenantId(), assignment.agentId())
                    .orElseThrow(() -> new IllegalStateException("Assigned service agent not found"));
            assignment.release(agent, context.occurredAt());
            operations.saveAgent(agent);
            operations.saveAssignment(assignment);
            return result(context, assignment, "QueueServiceAgentReleased", "SERVICE_AGENT_RELEASED");
        });
    }

    private QueueCommandResult<QueueServiceAssignment> result(
            QueueCommandContext context, QueueServiceAssignment assignment, String eventType, String action) {
        String assignmentId = assignment.id().value().toString();
        String payload = "{\"assignmentId\":\"" + assignmentId + "\",\"queueId\":\""
                + assignment.queueId().value() + "\",\"counterId\":\""
                + assignment.counterId().value() + "\",\"agentId\":\""
                + assignment.agentId().value() + "\",\"active\":" + assignment.isActive() + "}";
        QueueAuditRecord audit = new QueueAuditRecord(context.tenantId(), context.actorId(), action,
                "queue-service-assignment", assignmentId, context.correlationId(), context.occurredAt());
        QueueEventRecord event = new QueueEventRecord(context.tenantId(), UUID.randomUUID().toString(),
                eventType, EVENT_SCHEMA_VERSION, "queue-service-assignment", assignmentId,
                context.correlationId(), context.occurredAt(), payload);
        return new QueueCommandResult<>(assignment, List.of(audit), List.of(event));
    }
}
