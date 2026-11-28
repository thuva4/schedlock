ALTER TABLE schedlock_triggers ADD COLUMN control VARCHAR(12) NOT NULL DEFAULT 'Active'
    CHECK (control IN ('Active', 'Paused', 'Cancelled'));

CREATE TABLE schedlock_history (
    seq BIGSERIAL PRIMARY KEY,
    trigger_id VARCHAR(36) NOT NULL,
    recorded_at TIMESTAMPTZ(6) NOT NULL,
    detail JSONB NOT NULL
);

CREATE INDEX schedlock_by_trigger ON schedlock_history (trigger_id, seq);
CREATE INDEX schedlock_retention ON schedlock_history (recorded_at, seq);
