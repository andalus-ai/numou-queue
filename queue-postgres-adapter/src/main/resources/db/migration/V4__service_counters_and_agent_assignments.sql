-- M6: queue-facing counter and service-agent lifecycle.
-- Workforce identity remains external; external_reference is an opaque capability-owned ID.
CREATE TABLE queue_service_counter (
    tenant_id       UUID NOT NULL,
    counter_id      UUID NOT NULL,
    queue_id        UUID NOT NULL,
    code            VARCHAR(64) NOT NULL,
    display_name    VARCHAR(120) NOT NULL,
    status          VARCHAR(16) NOT NULL CHECK (status IN ('OPEN', 'CLOSED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    version         BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    PRIMARY KEY (tenant_id, counter_id),
    UNIQUE (tenant_id, code),
    FOREIGN KEY (tenant_id, queue_id) REFERENCES queue_definition (tenant_id, queue_id)
);

CREATE TABLE queue_service_agent (
    tenant_id          UUID NOT NULL,
    agent_id           UUID NOT NULL,
    external_reference VARCHAR(200) NOT NULL,
    display_name       VARCHAR(120) NOT NULL,
    status             VARCHAR(16) NOT NULL CHECK (status IN ('AVAILABLE', 'BUSY', 'ON_BREAK', 'OFFLINE')),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    version            BIGINT NOT NULL DEFAULT 0 CHECK (version >= 0),
    PRIMARY KEY (tenant_id, agent_id),
    UNIQUE (tenant_id, external_reference)
);

CREATE TABLE queue_service_assignment (
    tenant_id   UUID NOT NULL,
    assignment_id UUID NOT NULL,
    queue_id    UUID NOT NULL,
    counter_id  UUID NOT NULL,
    agent_id    UUID NOT NULL,
    assigned_at TIMESTAMPTZ NOT NULL,
    released_at TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, assignment_id),
    FOREIGN KEY (tenant_id, queue_id) REFERENCES queue_definition (tenant_id, queue_id),
    FOREIGN KEY (tenant_id, counter_id) REFERENCES queue_service_counter (tenant_id, counter_id),
    FOREIGN KEY (tenant_id, agent_id) REFERENCES queue_service_agent (tenant_id, agent_id),
    CHECK (released_at IS NULL OR released_at >= assigned_at)
);

-- A service agent can serve at only one counter, and a counter has only one active agent.
CREATE UNIQUE INDEX uq_queue_service_assignment_active_agent
    ON queue_service_assignment (tenant_id, agent_id) WHERE released_at IS NULL;
CREATE UNIQUE INDEX uq_queue_service_assignment_active_counter
    ON queue_service_assignment (tenant_id, counter_id) WHERE released_at IS NULL;
CREATE INDEX ix_queue_service_assignment_history
    ON queue_service_assignment (tenant_id, queue_id, assigned_at DESC);

ALTER TABLE queue_service_counter ENABLE ROW LEVEL SECURITY;
ALTER TABLE queue_service_counter FORCE ROW LEVEL SECURITY;
CREATE POLICY queue_service_counter_tenant_isolation ON queue_service_counter
    USING (tenant_id = NULLIF(current_setting('numou.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('numou.tenant_id', true), '')::uuid);

ALTER TABLE queue_service_agent ENABLE ROW LEVEL SECURITY;
ALTER TABLE queue_service_agent FORCE ROW LEVEL SECURITY;
CREATE POLICY queue_service_agent_tenant_isolation ON queue_service_agent
    USING (tenant_id = NULLIF(current_setting('numou.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('numou.tenant_id', true), '')::uuid);

ALTER TABLE queue_service_assignment ENABLE ROW LEVEL SECURITY;
ALTER TABLE queue_service_assignment FORCE ROW LEVEL SECURITY;
CREATE POLICY queue_service_assignment_tenant_isolation ON queue_service_assignment
    USING (tenant_id = NULLIF(current_setting('numou.tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('numou.tenant_id', true), '')::uuid);
