CREATE TABLE schedlock_queues (
    name VARCHAR(96) COLLATE "C" PRIMARY KEY,
    max_active BIGINT NOT NULL CHECK (max_active >= 0)
);
INSERT INTO schedlock_queues (name, max_active) VALUES ('default', 0);

ALTER TABLE schedlock_triggers
    ADD COLUMN registration VARCHAR(290) COLLATE "C" UNIQUE,
    ADD COLUMN queue_name VARCHAR(96) COLLATE "C" NOT NULL DEFAULT 'default',
    ADD COLUMN partition_id INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN min_revision INTEGER NOT NULL DEFAULT 1,
    ADD COLUMN lease_owner VARCHAR(96),
    ADD COLUMN due_at TIMESTAMPTZ(6) GENERATED ALWAYS AS (
        CASE WHEN control <> 'Active' THEN NULL
             WHEN state IN ('Pending', 'Failed') THEN available_at
             WHEN state = 'Running' THEN locked_until END
    ) STORED,
    ADD CONSTRAINT schedlock_queue_fk FOREIGN KEY (queue_name) REFERENCES schedlock_queues(name);

CREATE INDEX schedlock_due ON schedlock_triggers (queue_name, partition_id, due_at, id);
CREATE INDEX schedlock_active ON schedlock_triggers (queue_name, locked_until);
