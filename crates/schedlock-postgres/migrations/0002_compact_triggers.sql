-- Let TOAST compress or move large definitions off the mutable heap row.
-- Existing definitions need no rewrite. New rows use the lower threshold.
ALTER TABLE schedlock_triggers SET (toast_tuple_target = 512);

-- Most jobs have no registration. Avoid a null index entry on every update.
CREATE UNIQUE INDEX schedlock_registered ON schedlock_triggers (registration)
    WHERE registration IS NOT NULL;
ALTER TABLE schedlock_triggers DROP CONSTRAINT schedlock_triggers_registration_key;
