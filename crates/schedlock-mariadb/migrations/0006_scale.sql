ALTER TABLE schedlock_triggers
    ADD COLUMN priority SMALLINT NOT NULL DEFAULT 2 CHECK (priority BETWEEN 0 AND 3);

DROP INDEX IF EXISTS schedlock_due ON schedlock_triggers;
CREATE INDEX schedlock_due ON schedlock_triggers (queue_name, partition_id, priority, due_at, id, min_revision);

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
