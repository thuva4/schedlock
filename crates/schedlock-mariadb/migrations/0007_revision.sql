-- Revision 1 workers can only consume revision 1 jobs. Keep their ordered
-- scan independent of a backlog submitted during a rolling deployment.
CREATE INDEX schedlock_revision ON schedlock_triggers (queue_name, partition_id, min_revision, priority, due_at, id);
DROP INDEX IF EXISTS schedlock_ready ON schedlock_triggers;
