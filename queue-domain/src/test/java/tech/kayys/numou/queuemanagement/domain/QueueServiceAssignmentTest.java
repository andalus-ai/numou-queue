package tech.kayys.numou.queuemanagement.domain;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

class QueueServiceAssignmentTest {
    private static final Instant T0 = Instant.parse("2026-12-01T00:00:00Z");

    @Test
    void assignmentMarksAgentBusyAndReleaseMakesAgentAvailable() {
        TenantId tenant = TenantId.generate();
        ServiceCounter counter = ServiceCounter.create(ServiceCounterId.generate(), tenant,
                QueueId.generate(), "C-01", "Counter 1");
        ServiceAgent agent = ServiceAgent.register(ServiceAgentId.generate(), tenant,
                "workforce:agent-1", "Agent One");

        QueueServiceAssignment assignment = QueueServiceAssignment.assign(counter, agent, T0);
        assertThat(assignment.isActive()).isTrue();
        assertThat(agent.status()).isEqualTo(ServiceAgentStatus.BUSY);

        assignment.release(agent, T0.plusSeconds(60));
        assertThat(assignment.isActive()).isFalse();
        assertThat(assignment.releasedAt()).isEqualTo(T0.plusSeconds(60));
        assertThat(agent.status()).isEqualTo(ServiceAgentStatus.AVAILABLE);
        assertThatIllegalStateException().isThrownBy(() -> assignment.release(agent, T0.plusSeconds(61)));
    }

    @Test
    void cannotAssignAcrossTenantsOrToClosedCounter() {
        TenantId tenant = TenantId.generate();
        ServiceCounter counter = ServiceCounter.create(ServiceCounterId.generate(), tenant,
                QueueId.generate(), "C-01", "Counter 1");
        ServiceAgent foreignAgent = ServiceAgent.register(ServiceAgentId.generate(), TenantId.generate(),
                "workforce:foreign", "Foreign Agent");

        assertThatIllegalArgumentException().isThrownBy(() -> QueueServiceAssignment.assign(counter, foreignAgent, T0));
        assertThat(foreignAgent.status()).isEqualTo(ServiceAgentStatus.AVAILABLE);

        counter.close();
        ServiceAgent localAgent = ServiceAgent.register(ServiceAgentId.generate(), tenant,
                "workforce:local", "Local Agent");
        assertThatIllegalStateException().isThrownBy(() -> QueueServiceAssignment.assign(counter, localAgent, T0));
        assertThat(localAgent.status()).isEqualTo(ServiceAgentStatus.AVAILABLE);
    }

    @Test
    void nullAssignmentTimeDoesNotMutateAgent() {
        TenantId tenant = TenantId.generate();
        ServiceCounter counter = ServiceCounter.create(ServiceCounterId.generate(), tenant,
                QueueId.generate(), "C-01", "Counter 1");
        ServiceAgent agent = ServiceAgent.register(ServiceAgentId.generate(), tenant,
                "workforce:agent-1", "Agent One");

        assertThatIllegalArgumentException().isThrownBy(() -> QueueServiceAssignment.assign(counter, agent, null));
        assertThat(agent.status()).isEqualTo(ServiceAgentStatus.AVAILABLE);
    }

    @Test
    void agentAvailabilityTransitionsAreExplicit() {
        ServiceAgent agent = ServiceAgent.register(ServiceAgentId.generate(), TenantId.generate(),
                "workforce:agent-1", "Agent One");
        agent.startBreak();
        assertThat(agent.status()).isEqualTo(ServiceAgentStatus.ON_BREAK);
        assertThatIllegalStateException().isThrownBy(agent::markBusy);
        agent.endBreak();
        agent.goOffline();
        assertThat(agent.canBeAssigned()).isFalse();
        agent.goOnline();
        assertThat(agent.canBeAssigned()).isTrue();
    }
}
