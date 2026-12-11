-- Only the bounded handler key is stored in the secondary index.
ALTER TABLE schedlock_triggers
    ADD COLUMN handler_name VARBINARY(128) GENERATED ALWAYS AS
        (LEFT(BINARY JSON_UNQUOTE(JSON_EXTRACT(definition, '$.handler')), 128)) VIRTUAL,
    ADD INDEX schedlock_queue_page (queue_name, partition_id, id),
    ADD INDEX schedlock_handler_page (queue_name, partition_id, handler_name, id),
    ADD INDEX schedlock_dead_queue (state, queue_name, partition_id);

-- Opt in per queue after all older workers have drained. This row
-- serializes admission without exclusively locking the insert FK parent.
CREATE TABLE schedlock_queue_guards (
    name VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    CONSTRAINT schedlock_guard_queue_fk FOREIGN KEY (name) REFERENCES schedlock_queues(name)
) ENGINE=InnoDB;
