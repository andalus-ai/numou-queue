-- M6-C: bind a waiting/service entry to the assignment that called it.
-- The assignment is queue-owned; workforce identity and source business records remain external.
ALTER TABLE queue_entry
    ADD COLUMN service_assignment_id UUID;

ALTER TABLE queue_entry
    ADD CONSTRAINT fk_queue_entry_service_assignment
    FOREIGN KEY (tenant_id, service_assignment_id)
    REFERENCES queue_service_assignment (tenant_id, assignment_id);

CREATE INDEX ix_queue_entry_service_assignment_active_work
    ON queue_entry (tenant_id, queue_id, service_assignment_id, status)
    WHERE service_assignment_id IS NOT NULL
      AND status IN ('CALLED', 'SERVING', 'NO_SHOW');

COMMENT ON COLUMN queue_entry.service_assignment_id IS
    'Assignment that called this service entry; retained for audit/history after completion or release.';
