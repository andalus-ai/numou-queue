package tech.kayys.numou.queuemanagement.postgres;

import io.agroal.api.AgroalDataSource;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import org.junit.jupiter.api.Test;
import tech.kayys.numou.foundation.domain.tenant.TenantId;
import tech.kayys.numou.queuemanagement.domain.*;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

@QuarkusTest
@QuarkusTestResource(QueuePostgresQuarkusTestResource.class)
class QueuePostgresServiceOperationsQuarkusTest {
    private static final TenantId TENANT = TenantId.of(
            UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"));

    @Inject AgroalDataSource dataSource;
    @Inject QueuePostgresServiceOperationsAdapter operations;

    @Test
    @Transactional
    void persistsAssignmentAndAgentAvailabilityInTheSameTenant() throws Exception {
        UUID queueId = UUID.randomUUID();
        ServiceCounterId counterId = ServiceCounterId.generate();
        ServiceAgentId agentId = ServiceAgentId.generate();
        seedQueueCounterAndAgent(queueId, counterId, agentId);

        ServiceCounter counter = operations.findCounterForUpdate(TENANT, counterId).orElseThrow();
        ServiceAgent agent = operations.findAgentForUpdate(TENANT, agentId).orElseThrow();
        Instant assignedAt = Instant.parse("2026-12-05T01:00:00Z");
        QueueServiceAssignment assignment = QueueServiceAssignment.assign(counter, agent, assignedAt);

        operations.saveAgent(agent);
        operations.saveAssignment(assignment);

        assertEquals(ServiceAgentStatus.BUSY,
                operations.findAgentForUpdate(TENANT, agentId).orElseThrow().status());
        assertTrue(operations.hasActiveAssignmentForCounter(TENANT, counterId));
        assertTrue(operations.hasActiveAssignmentForAgent(TENANT, agentId));
        assertTrue(operations.findAssignmentForUpdate(TENANT, assignment.id()).orElseThrow().isActive());
    }

    @Test
    @Transactional
    void releasingAssignmentMakesAgentAvailableAndPreservesHistory() throws Exception {
        UUID queueId = UUID.randomUUID();
        ServiceCounterId counterId = ServiceCounterId.generate();
        ServiceAgentId agentId = ServiceAgentId.generate();
        seedQueueCounterAndAgent(queueId, counterId, agentId);

        ServiceCounter counter = operations.findCounterForUpdate(TENANT, counterId).orElseThrow();
        ServiceAgent agent = operations.findAgentForUpdate(TENANT, agentId).orElseThrow();
        Instant assignedAt = Instant.parse("2026-12-05T01:00:00Z");
        QueueServiceAssignment assignment = QueueServiceAssignment.assign(counter, agent, assignedAt);
        operations.saveAgent(agent);
        operations.saveAssignment(assignment);

        QueueServiceAssignment loaded = operations.findAssignmentForUpdate(TENANT, assignment.id()).orElseThrow();
        ServiceAgent loadedAgent = operations.findAgentForUpdate(TENANT, agentId).orElseThrow();
        loaded.release(loadedAgent, assignedAt.plusSeconds(300));
        operations.saveAgent(loadedAgent);
        operations.saveAssignment(loaded);

        assertEquals(ServiceAgentStatus.AVAILABLE,
                operations.findAgentForUpdate(TENANT, agentId).orElseThrow().status());
        assertFalse(operations.hasActiveAssignmentForCounter(TENANT, counterId));
        assertFalse(operations.hasActiveAssignmentForAgent(TENANT, agentId));
        QueueServiceAssignment history = operations.findAssignmentForUpdate(TENANT, assignment.id()).orElseThrow();
        assertFalse(history.isActive());
        assertEquals(assignedAt.plusSeconds(300), history.releasedAt());
    }

    private void seedQueueCounterAndAgent(UUID queueId, ServiceCounterId counterId,
                                          ServiceAgentId agentId) throws Exception {
        try (Connection connection = dataSource.getConnection()) {
            try (PreparedStatement tenant = connection.prepareStatement(
                    "SELECT set_config('numou.tenant_id', ?, true)")) {
                tenant.setString(1, TENANT.value().toString());
                tenant.execute();
            }
            try (PreparedStatement queue = connection.prepareStatement(
                    "INSERT INTO queue_definition (tenant_id, queue_id, code, display_name, profile, ordering_policy, status) "
                            + "VALUES (?, ?, ?, 'Assignment Queue', 'WAITING_SERVICE', 'FIFO', 'ACTIVE')")) {
                queue.setObject(1, TENANT.value());
                queue.setObject(2, queueId);
                queue.setString(3, "q-" + queueId.toString().substring(0, 8));
                queue.executeUpdate();
            }
            try (PreparedStatement counter = connection.prepareStatement(
                    "INSERT INTO queue_service_counter (tenant_id, counter_id, queue_id, code, display_name, status) "
                            + "VALUES (?, ?, ?, ?, 'Counter 1', 'OPEN')")) {
                counter.setObject(1, TENANT.value());
                counter.setObject(2, counterId.value());
                counter.setObject(3, queueId);
                counter.setString(4, "c-" + counterId.value().toString().substring(0, 8));
                counter.executeUpdate();
            }
            try (PreparedStatement agent = connection.prepareStatement(
                    "INSERT INTO queue_service_agent (tenant_id, agent_id, external_reference, display_name, status) "
                            + "VALUES (?, ?, ?, 'Agent One', 'AVAILABLE')")) {
                agent.setObject(1, TENANT.value());
                agent.setObject(2, agentId.value());
                agent.setString(3, "workforce-" + agentId.value());
                agent.executeUpdate();
            }
        }
    }
}
