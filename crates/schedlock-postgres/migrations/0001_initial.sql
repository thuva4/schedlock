CREATE TABLE schedlock_queues (
    name VARCHAR(96) COLLATE "C" PRIMARY KEY,
    max_active BIGINT NOT NULL CHECK (max_active >= 0)
);
INSERT INTO schedlock_queues (name, max_active) VALUES ('default', 0);

-- Leave room for claim and completion updates on the same page.
CREATE TABLE schedlock_triggers (
    id VARCHAR(36) PRIMARY KEY,
    definition JSONB NOT NULL,
    state VARCHAR(16) NOT NULL CHECK (state IN ('Pending', 'Running', 'Failed', 'Completed', 'DeadLetter')),
    scheduled_at TIMESTAMPTZ(6) NOT NULL,
    available_at TIMESTAMPTZ(6) NOT NULL,
    resume_at TIMESTAMPTZ(6),
    lease_id VARCHAR(36),
    locked_until TIMESTAMPTZ(6),
    retries INTEGER NOT NULL DEFAULT 0 CHECK (retries >= 0),
    last_error TEXT,
    control VARCHAR(12) NOT NULL DEFAULT 'Active'
        CHECK (control IN ('Active', 'Paused', 'Cancelled')),
    registration VARCHAR(290) COLLATE "C",
    queue_name VARCHAR(96) COLLATE "C" NOT NULL DEFAULT 'default',
    partition_id INTEGER NOT NULL DEFAULT 0,
    min_revision INTEGER NOT NULL DEFAULT 1,
    lease_owner VARCHAR(96),
    due_at TIMESTAMPTZ(6) GENERATED ALWAYS AS (
        CASE WHEN control <> 'Active' THEN NULL
             WHEN state IN ('Pending', 'Failed') THEN available_at
             WHEN state = 'Running' THEN locked_until END
    ) STORED,
    completed_at TIMESTAMPTZ(6),
    priority SMALLINT NOT NULL DEFAULT 2 CHECK (priority BETWEEN 0 AND 3),
    CONSTRAINT schedlock_queue_fk FOREIGN KEY (queue_name) REFERENCES schedlock_queues(name),
    CHECK ((state = 'Running' AND lease_id IS NOT NULL AND locked_until IS NOT NULL)
        OR (state <> 'Running' AND lease_id IS NULL AND locked_until IS NULL))
-- Compress large definitions or keep them in TOAST across state changes.
) WITH (fillfactor = 50, toast_tuple_target = 512);

-- Independent jobs do not need an entry for a null registration.
CREATE UNIQUE INDEX schedlock_registered ON schedlock_triggers (registration)
    WHERE registration IS NOT NULL;

-- Claims and idle deadline lookups share this ordering. Each priority
-- has its own first due_at, including retry times and lease expirations.
CREATE INDEX schedlock_due ON schedlock_triggers (queue_name, partition_id, priority, due_at, id)
    INCLUDE (min_revision)
    WHERE due_at IS NOT NULL;

-- Revision 1 workers can only consume revision 1 jobs. Keep their ordered
-- scan independent of a backlog submitted during a rolling deployment.
CREATE INDEX schedlock_revision ON schedlock_triggers (queue_name, partition_id, priority, due_at, id)
    WHERE min_revision = 1 AND due_at IS NOT NULL;

CREATE INDEX schedlock_active ON schedlock_triggers (queue_name, locked_until)
    WHERE locked_until IS NOT NULL;
CREATE INDEX schedlock_by_state ON schedlock_triggers (state, id);
CREATE INDEX schedlock_completed ON schedlock_triggers (completed_at, id)
    WHERE state = 'Completed' AND registration IS NULL;

CREATE INDEX schedlock_dead_queue ON schedlock_triggers (queue_name, partition_id)
    WHERE state = 'DeadLetter';

CREATE TABLE schedlock_history (
    seq BIGSERIAL PRIMARY KEY,
    trigger_id VARCHAR(36) NOT NULL,
    recorded_at TIMESTAMPTZ(6) NOT NULL,
    detail JSONB NOT NULL
) PARTITION BY RANGE (seq);

-- Keep sequence cursors globally unique. The last partition accepts overflow.
CREATE TABLE schedlock_history_0 PARTITION OF schedlock_history
    FOR VALUES FROM (MINVALUE) TO (100000000);
CREATE TABLE schedlock_history_1 PARTITION OF schedlock_history
    FOR VALUES FROM (100000000) TO (200000000);
CREATE TABLE schedlock_history_tail PARTITION OF schedlock_history
    FOR VALUES FROM (200000000) TO (MAXVALUE);

CREATE INDEX schedlock_by_trigger ON schedlock_history (trigger_id, seq);
CREATE INDEX schedlock_retention ON schedlock_history (recorded_at, seq);

CREATE TABLE schedlock_partitions (
    queue_name VARCHAR(96) COLLATE "C" NOT NULL REFERENCES schedlock_queues(name),
    partition_id INTEGER NOT NULL CHECK (partition_id >= 0),
    owner VARCHAR(96) NOT NULL,
    lease_token VARCHAR(36) NOT NULL,
    locked_until TIMESTAMPTZ(6) NOT NULL,
    PRIMARY KEY (queue_name, partition_id)
);
CREATE INDEX schedlock_partitions_expiry ON schedlock_partitions (queue_name, locked_until);
