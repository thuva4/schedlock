CREATE TABLE schedlock_triggers (
    id VARCHAR(36) PRIMARY KEY,
    definition JSON NOT NULL,
    state VARCHAR(16) NOT NULL CHECK (state IN ('Pending', 'Running', 'Failed', 'Completed', 'DeadLetter')),
    scheduled_at DATETIME(6) NOT NULL,
    available_at DATETIME(6) NOT NULL,
    resume_at DATETIME(6),
    lease_id VARCHAR(36),
    locked_until DATETIME(6),
    retries INTEGER NOT NULL DEFAULT 0 CHECK (retries >= 0),
    last_error TEXT,
    CHECK ((state = 'Running' AND lease_id IS NOT NULL AND locked_until IS NOT NULL)
        OR (state <> 'Running' AND lease_id IS NULL AND locked_until IS NULL))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE INDEX schedlock_ready ON schedlock_triggers (state, available_at, id);
CREATE INDEX schedlock_expiry ON schedlock_triggers (state, locked_until, id);
