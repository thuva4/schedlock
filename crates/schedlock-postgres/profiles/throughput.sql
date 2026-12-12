-- Optional, after migration 0008. Apply during provisioning on a dedicated
-- queue database. The queue and handler listing queries remain functional.
DROP INDEX IF EXISTS schedlock_queue_page;
DROP INDEX IF EXISTS schedlock_handler_page;
