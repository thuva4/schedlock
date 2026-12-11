-- Queue pagination and live-state counts have different access patterns.
CREATE INDEX schedlock_queue_page ON schedlock_triggers (queue_name, partition_id, id);
CREATE INDEX schedlock_handler_page ON schedlock_triggers
    (queue_name, partition_id, (left(definition->>'handler', 128)), id);
CREATE INDEX schedlock_dead_queue ON schedlock_triggers (queue_name, partition_id)
    WHERE state = 'DeadLetter';
