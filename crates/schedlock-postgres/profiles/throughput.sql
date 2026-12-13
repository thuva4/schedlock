-- Optional, after migration 0008. Apply during provisioning on a dedicated
-- queue database. The queue and handler listing queries remain functional.
DROP INDEX IF EXISTS schedlock_queue_page;
DROP INDEX IF EXISTS schedlock_handler_page;

-- Reserve room for same-page lease and completion updates. PostgreSQL
-- can omit the unchanged prefix (including the definition) from WAL
-- when both tuple versions fit on one page. See the storage trade-off
-- in docs/OPERATIONS.md before applying this to a long-lived queue.
ALTER TABLE schedlock_triggers SET (fillfactor = 50);
