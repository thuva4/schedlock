ALTER TABLE schedlock_triggers ADD COLUMN control VARCHAR(12) NOT NULL DEFAULT 'Active'
    CHECK (control IN ('Active', 'Paused', 'Cancelled'));

CREATE TABLE schedlock_history (
    seq BIGINT AUTO_INCREMENT PRIMARY KEY,
    trigger_id VARCHAR(36) NOT NULL,
    recorded_at DATETIME(6) NOT NULL,
    detail JSON NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE INDEX schedlock_by_trigger ON schedlock_history (trigger_id, seq);
CREATE INDEX schedlock_retention ON schedlock_history (recorded_at, seq);
