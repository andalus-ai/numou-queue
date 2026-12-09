package tech.kayys.numou.queuemanagement.application;

import tech.kayys.numou.queuemanagement.domain.*;
import tech.kayys.numou.queuemanagement.spi.*;

import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Explicit lifecycle commands for service counters and queue-facing agents.
 *
 * Availability changes are serialized on the agent row and are rejected while an
 * active counter assignment exists. Counter closure is similarly rejected while
 * an assignment owns the counter. Callers must release the assignment first;
 * assignment release itself rejects active CALLED/SERVING entries.
 */
public final class QueueServiceLifecycleService {
    private static final int EVENT_SCHEMA_VERSION = 1;

    private final QueueServiceOperationsPort operations;
    private final QueueCommandTransactionPort transactions;

    public QueueServiceLifecycleService(QueueServiceOperationsPort operations,
                                        QueueCommandTransactionPort transactions) {
        this.operations = Objects.requireNonNull(operations, "operations must not be null");
        this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    }

    public ServiceCounter closeCounter(QueueCommandContext context, ServiceCounterId counterId) {
        return updateCounter(context, counterId, "close", "QueueServiceCounterClosed",
                "SERVICE_COUNTER_CLOSED", ServiceCounter::close);
    }

    public ServiceCounter reopenCounter(QueueCommandContext context, ServiceCounterId counterId) {
        return updateCounter(context, counterId, "reopen", "QueueServiceCounterReopened",
                "SERVICE_COUNTER_REOPENED", ServiceCounter::reopen);
    }

    public ServiceAgent startBreak(QueueCommandContext context, ServiceAgentId agentId) {
        return updateAgent(context, agentId, "start-break", "QueueServiceAgentBreakStarted",
                "SERVICE_AGENT_BREAK_STARTED", ServiceAgent::startBreak);
    }

    public ServiceAgent endBreak(QueueCommandContext context, ServiceAgentId agentId) {
        return updateAgent(context, agentId, "end-break", "QueueServiceAgentBreakEnded",
                "SERVICE_AGENT_BREAK_ENDED", ServiceAgent::endBreak);
    }

    public ServiceAgent goOffline(QueueCommandContext context, ServiceAgentId agentId) {
        return updateAgent(context, agentId, "offline", "QueueServiceAgentOffline",
                "SERVICE_AGENT_OFFLINE", ServiceAgent::goOffline);
    }

    public ServiceAgent goOnline(QueueCommandContext context, ServiceAgentId agentId) {
        return updateAgent(context, agentId, "online", "QueueServiceAgentOnline",
                "SERVICE_AGENT_ONLINE", ServiceAgent::goOnline);
    }

    private ServiceCounter updateCounter(QueueCommandContext context, ServiceCounterId counterId,
                                         String operation, String eventType, String action,
                                         Consumer<ServiceCounter> transition) {
        Objects.requireNonNull(context, "context must not be null");
        Objects.requireNonNull(counterId, "counterId must not be null");
        String command = "queue.service-counter." + operation;
        return transactions.execute(context, command,
                QueueRequestFingerprint.sha256(command, counterId.value().toString()), () -> {
            ServiceCounter counter = operations.findCounterForUpdate(context.tenantId(), counterId)
                    .orElseThrow(() -> new IllegalArgumentException("Service counter not found"));
            if (!context.tenantId().equals(counter.tenantId())) {
                throw new IllegalArgumentException("Counter is outside the authenticated tenant");
            }
            if ("close".equals(operation)
                    && operations.hasActiveAssignmentForCounter(context.tenantId(), counterId)) {
                throw new IllegalStateException("Cannot close a counter while an active service assignment exists");
            }
            transition.accept(counter);
            operations.saveCounter(counter);
            return result(context, counter, eventType, action, "service-counter",
                    counter.id().value().toString(),
                    "{\"counterId\":\"" + counter.id().value() + "\",\"queueId\":\""
                            + counter.queueId().value() + "\",\"status\":\"" + counter.status().name() + "\"}");
        });
    }

    private ServiceAgent updateAgent(QueueCommandContext context, ServiceAgentId agentId,
                                     String operation, String eventType, String action,
                                     Consumer<ServiceAgent> transition) {
        Objects.requireNonNull(context, "context must not be null");
        Objects.requireNonNull(agentId, "agentId must not be null");
        String command = "queue.service-agent." + operation;
        return transactions.execute(context, command,
                QueueRequestFingerprint.sha256(command, agentId.value().toString()), () -> {
            ServiceAgent agent = operations.findAgentForUpdate(context.tenantId(), agentId)
                    .orElseThrow(() -> new IllegalArgumentException("Service agent not found"));
            if (!context.tenantId().equals(agent.tenantId())) {
                throw new IllegalArgumentException("Agent is outside the authenticated tenant");
            }
            if (operations.hasActiveAssignmentForAgent(context.tenantId(), agentId)) {
                throw new IllegalStateException("Release the active service assignment before changing agent availability");
            }
            transition.accept(agent);
            operations.saveAgent(agent);
            return result(context, agent, eventType, action, "service-agent",
                    agent.id().value().toString(),
                    "{\"agentId\":\"" + agent.id().value() + "\",\"status\":\"" + agent.status().name() + "\"}");
        });
    }

    private <T> QueueCommandResult<T> result(QueueCommandContext context, T value,
                                             String eventType, String action,
                                             String aggregateType, String aggregateId, String payload) {
        QueueAuditRecord audit = new QueueAuditRecord(context.tenantId(), context.actorId(), action,
                aggregateType, aggregateId, context.correlationId(), context.occurredAt());
        QueueEventRecord event = new QueueEventRecord(context.tenantId(), UUID.randomUUID().toString(),
                eventType, EVENT_SCHEMA_VERSION, aggregateType, aggregateId,
                context.correlationId(), context.occurredAt(), payload);
        return new QueueCommandResult<>(value, List.of(audit), List.of(event));
    }
}
