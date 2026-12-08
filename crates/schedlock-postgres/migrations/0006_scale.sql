ALTER TABLE schedlock_triggers
    ADD COLUMN priority SMALLINT NOT NULL DEFAULT 2 CHECK (priority BETWEEN 0 AND 3);

DROP INDEX IF EXISTS schedlock_due;
CREATE INDEX schedlock_due ON schedlock_triggers (queue_name, partition_id, priority, due_at, id)
    INCLUDE (min_revision)
    WHERE due_at IS NOT NULL;

CREATE TABLE schedlock_partitions (
    queue_name VARCHAR(96) COLLATE "C" NOT NULL REFERENCES schedlock_queues(name),
    partition_id INTEGER NOT NULL CHECK (partition_id >= 0),
    owner VARCHAR(96) NOT NULL,
    lease_token VARCHAR(36) NOT NULL,
    locked_until TIMESTAMPTZ(6) NOT NULL,
    PRIMARY KEY (queue_name, partition_id)
);
CREATE INDEX schedlock_partitions_expiry ON schedlock_partitions (queue_name, locked_until);
