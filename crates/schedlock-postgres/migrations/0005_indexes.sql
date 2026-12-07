DROP INDEX IF EXISTS schedlock_expiry;
DROP INDEX IF EXISTS schedlock_due;
DROP INDEX IF EXISTS schedlock_active;

CREATE INDEX schedlock_due ON schedlock_triggers (queue_name, partition_id, due_at, id)
    INCLUDE (min_revision)
    WHERE due_at IS NOT NULL;
CREATE INDEX schedlock_active ON schedlock_triggers (queue_name, locked_until)
    WHERE locked_until IS NOT NULL;
CREATE INDEX schedlock_by_state ON schedlock_triggers (state, id);
