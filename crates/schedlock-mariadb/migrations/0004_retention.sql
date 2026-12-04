ALTER TABLE schedlock_triggers ADD COLUMN completed_at DATETIME(6);
-- Give legacy completions a full retention period after migration.
UPDATE schedlock_triggers SET completed_at = UTC_TIMESTAMP(6) WHERE state = 'Completed';
CREATE INDEX schedlock_completed ON schedlock_triggers (state, completed_at, id);
