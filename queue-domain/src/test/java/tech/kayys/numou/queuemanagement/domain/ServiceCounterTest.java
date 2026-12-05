package tech.kayys.numou.queuemanagement.domain;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

class ServiceCounterTest {
    @Test
    void normalizesCodeAndEnforcesOpenCloseLifecycle() {
        ServiceCounter counter = ServiceCounter.create(ServiceCounterId.generate(), TenantId.generate(),
                QueueId.generate(), " front-01 ", " Front desk ");

        assertThat(counter.code()).isEqualTo("FRONT-01");
        assertThat(counter.displayName()).isEqualTo("Front desk");
        assertThat(counter.isOpen()).isTrue();

        counter.close();
        assertThat(counter.status()).isEqualTo(ServiceCounterStatus.CLOSED);
        assertThatIllegalStateException().isThrownBy(() -> counter.rename("Closed"));
        assertThatIllegalStateException().isThrownBy(counter::close);

        counter.reopen();
        assertThat(counter.isOpen()).isTrue();
    }

    @Test
    void rejectsInvalidCounterCode() {
        assertThatIllegalArgumentException().isThrownBy(() -> ServiceCounter.create(
                ServiceCounterId.generate(), TenantId.generate(), QueueId.generate(), "bad code", "Counter"));
    }
}
