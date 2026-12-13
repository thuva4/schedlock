-- Restore the listing indexes from migration 0008 during a maintenance window.
CREATE INDEX IF NOT EXISTS schedlock_queue_page ON schedlock_triggers (queue_name, partition_id, id);
CREATE INDEX IF NOT EXISTS schedlock_handler_page ON schedlock_triggers
    (queue_name, partition_id, (left(definition->>'handler', 128)), id);
ALTER TABLE schedlock_triggers RESET (fillfactor);
