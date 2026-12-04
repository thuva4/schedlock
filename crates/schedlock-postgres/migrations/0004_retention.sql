ALTER TABLE schedlock_triggers ADD COLUMN completed_at TIMESTAMPTZ(6);
-- Give legacy completions a full retention period after migration.
UPDATE schedlock_triggers SET completed_at = statement_timestamp() WHERE state = 'Completed';
CREATE INDEX schedlock_completed ON schedlock_triggers (completed_at, id)
    WHERE state = 'Completed' AND registration IS NULL;
