-- Revision 1 workers can only consume revision 1 jobs. Keep their ordered
-- scan independent of a backlog submitted during a rolling deployment.
CREATE INDEX schedlock_revision ON schedlock_triggers (queue_name, partition_id, priority, due_at, id)
    WHERE min_revision = 1 AND due_at IS NOT NULL;
DROP INDEX IF EXISTS schedlock_ready;
