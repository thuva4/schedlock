-- Optional, after migration 0008. Keep both claim indexes and the virtual
-- handler column. Queue and handler listing can require more reads.
ALTER TABLE schedlock_triggers
    DROP INDEX IF EXISTS schedlock_queue_page,
    DROP INDEX IF EXISTS schedlock_handler_page,
    DROP INDEX IF EXISTS schedlock_dead_queue,
    DROP INDEX IF EXISTS schedlock_by_state;
