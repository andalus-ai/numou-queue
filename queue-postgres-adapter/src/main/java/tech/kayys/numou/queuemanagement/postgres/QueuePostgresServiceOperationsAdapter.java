package tech.kayys.numou.queuemanagement.postgres;

import io.agroal.api.AgroalDataSource;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import tech.kayys.numou.foundation.domain.tenant.TenantId;
import tech.kayys.numou.queuemanagement.domain.*;
import tech.kayys.numou.queuemanagement.spi.QueueServiceOperationsPort;

import java.sql.*;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Tenant-qualified PostgreSQL persistence for service counters, agents and assignments.
 *
 * All mutating methods participate in the caller's JTA transaction so the assignment,
 * agent availability, audit record and outbox event commit or roll back together.
 */
@ApplicationScoped
public class QueuePostgresServiceOperationsAdapter implements QueueServiceOperationsPort {
    private final AgroalDataSource dataSource;

    @Inject
    public QueuePostgresServiceOperationsAdapter(AgroalDataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    @Transactional
    public Optional<ServiceCounter> findCounterForUpdate(TenantId tenantId, ServiceCounterId counterId) {
        String sql = "SELECT queue_id, code, display_name, status FROM queue_service_counter "
                + "WHERE tenant_id = ? AND counter_id = ? FOR UPDATE";
        try (Connection c = dataSource.getConnection()) {
            setTenant(c, tenantId);
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setObject(1, tenantId.value());
                ps.setObject(2, counterId.value());
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) return Optional.empty();
                    return Optional.of(ServiceCounter.reconstitute(counterId, tenantId,
                            QueueId.of(rs.getObject("queue_id", UUID.class)), rs.getString("code"),
                            rs.getString("display_name"), ServiceCounterStatus.valueOf(rs.getString("status"))));
                }
            }
        } catch (SQLException e) {
            throw failure("lock service counter", e);
        }
    }

    @Override
    @Transactional
    public Optional<ServiceAgent> findAgentForUpdate(TenantId tenantId, ServiceAgentId agentId) {
        String sql = "SELECT external_reference, display_name, status FROM queue_service_agent "
                + "WHERE tenant_id = ? AND agent_id = ? FOR UPDATE";
        try (Connection c = dataSource.getConnection()) {
            setTenant(c, tenantId);
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setObject(1, tenantId.value());
                ps.setObject(2, agentId.value());
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) return Optional.empty();
                    return Optional.of(ServiceAgent.reconstitute(agentId, tenantId,
                            rs.getString("external_reference"), rs.getString("display_name"),
                            ServiceAgentStatus.valueOf(rs.getString("status"))));
                }
            }
        } catch (SQLException e) {
            throw failure("lock service agent", e);
        }
    }

    @Override
    @Transactional
    public Optional<QueueServiceAssignment> findAssignmentForUpdate(
            TenantId tenantId, QueueServiceAssignmentId assignmentId) {
        String sql = "SELECT queue_id, counter_id, agent_id, assigned_at, released_at "
                + "FROM queue_service_assignment WHERE tenant_id = ? AND assignment_id = ? FOR UPDATE";
        try (Connection c = dataSource.getConnection()) {
            setTenant(c, tenantId);
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setObject(1, tenantId.value());
                ps.setObject(2, assignmentId.value());
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) return Optional.empty();
                    Timestamp released = rs.getTimestamp("released_at");
                    return Optional.of(QueueServiceAssignment.reconstitute(assignmentId, tenantId,
                            QueueId.of(rs.getObject("queue_id", UUID.class)),
                            ServiceCounterId.of(rs.getObject("counter_id", UUID.class)),
                            ServiceAgentId.of(rs.getObject("agent_id", UUID.class)),
                            rs.getTimestamp("assigned_at").toInstant(),
                            released == null ? null : released.toInstant()));
                }
            }
        } catch (SQLException e) {
            throw failure("lock service assignment", e);
        }
    }

    @Override
    @Transactional
    public boolean hasActiveAssignmentForCounter(TenantId tenantId, ServiceCounterId counterId) {
        return exists("SELECT 1 FROM queue_service_assignment WHERE tenant_id = ? AND counter_id = ? "
                        + "AND released_at IS NULL", tenantId, counterId.value());
    }

    @Override
    @Transactional
    public boolean hasActiveAssignmentForAgent(TenantId tenantId, ServiceAgentId agentId) {
        return exists("SELECT 1 FROM queue_service_assignment WHERE tenant_id = ? AND agent_id = ? "
                        + "AND released_at IS NULL", tenantId, agentId.value());
    }


    @Override
    @Transactional
    public boolean hasActiveServiceEntries(TenantId tenantId, QueueServiceAssignmentId assignmentId) {
        String sql = "SELECT 1 FROM queue_entry WHERE tenant_id = ? AND service_assignment_id = ? "
                + "AND status IN ('CALLED', 'SERVING') LIMIT 1";
        try (Connection c = dataSource.getConnection()) {
            setTenant(c, tenantId);
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setObject(1, tenantId.value());
                ps.setObject(2, assignmentId.value());
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next();
                }
            }
        } catch (SQLException e) {
            throw failure("check active service entries", e);
        }
    }

    @Override
    @Transactional
    public void saveCounter(ServiceCounter counter) {
        String sql = "UPDATE queue_service_counter SET display_name = ?, status = ?, "
                + "updated_at = CURRENT_TIMESTAMP, version = version + 1 "
                + "WHERE tenant_id = ? AND counter_id = ?";
        try (Connection c = dataSource.getConnection()) {
            setTenant(c, counter.tenantId());
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setString(1, counter.displayName());
                ps.setString(2, counter.status().name());
                ps.setObject(3, counter.tenantId().value());
                ps.setObject(4, counter.id().value());
                if (ps.executeUpdate() != 1) {
                    throw new IllegalStateException("Service counter was not found in the authenticated tenant");
                }
            }
        } catch (SQLException e) {
            throw failure("save service counter", e);
        }
    }

    @Override
    @Transactional
    public void saveAgent(ServiceAgent agent) {
        String sql = "UPDATE queue_service_agent SET display_name = ?, status = ?, "
                + "updated_at = CURRENT_TIMESTAMP, version = version + 1 "
                + "WHERE tenant_id = ? AND agent_id = ?";
        try (Connection c = dataSource.getConnection()) {
            setTenant(c, agent.tenantId());
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setString(1, agent.displayName());
                ps.setString(2, agent.status().name());
                ps.setObject(3, agent.tenantId().value());
                ps.setObject(4, agent.id().value());
                if (ps.executeUpdate() != 1) {
                    throw new IllegalStateException("Service agent was not found in the authenticated tenant");
                }
            }
        } catch (SQLException e) {
            throw failure("save service agent", e);
        }
    }

    @Override
    @Transactional
    public void saveAssignment(QueueServiceAssignment assignment) {
        String sql = "INSERT INTO queue_service_assignment "
                + "(tenant_id, assignment_id, queue_id, counter_id, agent_id, assigned_at, released_at) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (tenant_id, assignment_id) "
                + "DO UPDATE SET released_at = EXCLUDED.released_at "
                + "WHERE queue_service_assignment.released_at IS NULL";
        try (Connection c = dataSource.getConnection()) {
            setTenant(c, assignment.tenantId());
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setObject(1, assignment.tenantId().value());
                ps.setObject(2, assignment.id().value());
                ps.setObject(3, assignment.queueId().value());
                ps.setObject(4, assignment.counterId().value());
                ps.setObject(5, assignment.agentId().value());
                ps.setTimestamp(6, Timestamp.from(assignment.assignedAt()));
                if (assignment.releasedAt() == null) ps.setNull(7, Types.TIMESTAMP_WITH_TIMEZONE);
                else ps.setTimestamp(7, Timestamp.from(assignment.releasedAt()));
                if (ps.executeUpdate() != 1) {
                    throw new IllegalStateException("Service assignment was already changed");
                }
            }
        } catch (SQLException e) {
            throw failure("save service assignment", e);
        }
    }

    private boolean exists(String sql, TenantId tenantId, UUID id) {
        try (Connection c = dataSource.getConnection()) {
            setTenant(c, tenantId);
            try (PreparedStatement ps = c.prepareStatement(sql)) {
                ps.setObject(1, tenantId.value());
                ps.setObject(2, id);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next();
                }
            }
        } catch (SQLException e) {
            throw failure("check active service assignment", e);
        }
    }

    private static void setTenant(Connection c, TenantId tenantId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT set_config('numou.tenant_id', ?, true)")) {
            ps.setString(1, tenantId.value().toString());
            ps.execute();
        }
    }

    private static IllegalStateException failure(String operation, SQLException cause) {
        return new IllegalStateException("Unable to " + operation + " in Queue Management PostgreSQL adapter", cause);
    }
}
