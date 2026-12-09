package tech.kayys.numou.queuemanagement.domain;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

class ServiceAgentLifecycleTest {
    @Test
    void breakAndOfflineTransitionsAreExplicitAndReversible() {
        ServiceAgent agent = ServiceAgent.register(ServiceAgentId.generate(), TenantId.generate(),
                "workforce:agent-17", "Service agent");

        agent.startBreak();
        assertThat(agent.status()).isEqualTo(ServiceAgentStatus.ON_BREAK);
        assertThatIllegalStateException().isThrownBy(agent::startBreak);
        agent.endBreak();
        assertThat(agent.status()).isEqualTo(ServiceAgentStatus.AVAILABLE);

        agent.goOffline();
        assertThat(agent.status()).isEqualTo(ServiceAgentStatus.OFFLINE);
        assertThatIllegalStateException().isThrownBy(() -> agent.rename("Changed"));
        agent.goOnline();
        assertThat(agent.status()).isEqualTo(ServiceAgentStatus.AVAILABLE);
    }

    @Test
    void busyAgentCannotGoOffline() {
        ServiceAgent agent = ServiceAgent.register(ServiceAgentId.generate(), TenantId.generate(),
                "workforce:agent-18", "Busy agent");
        agent.markBusy();

        assertThatIllegalStateException().isThrownBy(agent::goOffline);
        assertThat(agent.status()).isEqualTo(ServiceAgentStatus.BUSY);
    }
}
