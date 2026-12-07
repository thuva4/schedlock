DROP INDEX IF EXISTS schedlock_expiry ON schedlock_triggers;
DROP INDEX IF EXISTS schedlock_due ON schedlock_triggers;
DROP INDEX IF EXISTS schedlock_completed ON schedlock_triggers;

CREATE INDEX schedlock_due ON schedlock_triggers (queue_name, partition_id, due_at, id, min_revision);
CREATE INDEX schedlock_completed ON schedlock_triggers (state, registration, completed_at, id);
CREATE INDEX schedlock_by_state ON schedlock_triggers (state, id);
