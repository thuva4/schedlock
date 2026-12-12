-- Restore the secondary indexes from migrations 0005 and 0008.
ALTER TABLE schedlock_triggers
    ADD INDEX IF NOT EXISTS schedlock_queue_page (queue_name, partition_id, id),
    ADD INDEX IF NOT EXISTS schedlock_handler_page (queue_name, partition_id, handler_name, id),
    ADD INDEX IF NOT EXISTS schedlock_dead_queue (state, queue_name, partition_id),
    ADD INDEX IF NOT EXISTS schedlock_by_state (state, id);
