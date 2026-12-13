CREATE TABLE schedlock_queues (
    name VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    max_active BIGINT NOT NULL CHECK (max_active >= 0)
) ENGINE=InnoDB;
INSERT INTO schedlock_queues (name, max_active) VALUES ('default', 0);

-- Optional admission locks keep the queue row available for foreign key checks.
CREATE TABLE schedlock_queue_guards (
    name VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    CONSTRAINT schedlock_guard_queue_fk FOREIGN KEY (name) REFERENCES schedlock_queues(name)
) ENGINE=InnoDB;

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
    control VARCHAR(12) NOT NULL DEFAULT 'Active'
        CHECK (control IN ('Active', 'Paused', 'Cancelled')),
    registration VARCHAR(290) CHARACTER SET ascii COLLATE ascii_bin UNIQUE,
    queue_name VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'default',
    partition_id INTEGER NOT NULL DEFAULT 0,
    min_revision INTEGER NOT NULL DEFAULT 1,
    lease_owner VARCHAR(96),
    due_at DATETIME(6) GENERATED ALWAYS AS (
        CASE WHEN control <> 'Active' THEN NULL
             WHEN state IN ('Pending', 'Failed') THEN available_at
             WHEN state = 'Running' THEN locked_until END
    ) STORED,
    completed_at DATETIME(6),
    priority SMALLINT NOT NULL DEFAULT 2 CHECK (priority BETWEEN 0 AND 3),
    handler_name VARBINARY(128) GENERATED ALWAYS AS
        (LEFT(BINARY JSON_UNQUOTE(JSON_EXTRACT(definition, '$.handler')), 128)) VIRTUAL,
    CONSTRAINT schedlock_queue_fk FOREIGN KEY (queue_name) REFERENCES schedlock_queues(name),
    INDEX schedlock_due (queue_name, partition_id, priority, due_at, id, min_revision),
    INDEX schedlock_revision (queue_name, partition_id, min_revision, priority, due_at, id),
    INDEX schedlock_active (queue_name, locked_until),
    INDEX schedlock_completed (state, registration, completed_at, id),
    CHECK ((state = 'Running' AND lease_id IS NOT NULL AND locked_until IS NOT NULL)
        OR (state <> 'Running' AND lease_id IS NULL AND locked_until IS NULL))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE schedlock_history (
    seq BIGINT AUTO_INCREMENT PRIMARY KEY,
    trigger_id VARCHAR(36) NOT NULL,
    recorded_at DATETIME(6) NOT NULL,
    detail JSON NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
PARTITION BY RANGE (seq) (
    PARTITION history_0 VALUES LESS THAN (100000000),
    PARTITION history_1 VALUES LESS THAN (200000000),
    PARTITION history_tail VALUES LESS THAN MAXVALUE
);

CREATE INDEX schedlock_by_trigger ON schedlock_history (trigger_id, seq);
CREATE INDEX schedlock_retention ON schedlock_history (recorded_at, seq);

CREATE TABLE schedlock_partitions (
    queue_name VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id >= 0),
    owner VARCHAR(96) NOT NULL,
    lease_token VARCHAR(36) NOT NULL,
    locked_until DATETIME(6) NOT NULL,
    PRIMARY KEY (queue_name, partition_id),
    CONSTRAINT schedlock_part_queue_fk FOREIGN KEY (queue_name) REFERENCES schedlock_queues(name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE INDEX schedlock_partitions_expiry ON schedlock_partitions (queue_name, locked_until);
