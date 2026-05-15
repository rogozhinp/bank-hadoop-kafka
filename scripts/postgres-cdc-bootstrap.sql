-- One-time Postgres bootstrap for Debezium logical replication.
--
-- Apply with:
--   psql -U postgres -d fx_settle -f scripts/postgres-cdc-bootstrap.sql
--
-- Cluster-level prerequisite (NOT in this script -- requires editing
-- postgresql.conf and restarting Postgres):
--   wal_level = logical
--   max_wal_senders = 10
--   max_replication_slots = 10
-- On macOS Homebrew (postgresql@17):
--   $(brew --prefix)/var/postgresql@17/postgresql.conf
--   brew services restart postgresql@17
-- Verify:  SHOW wal_level;  -- must return 'logical'

-- Grant REPLICATION on the runtime user. Debezium will create the publication
-- (publication.autocreate.mode=filtered) and replication slot on first connect.
ALTER ROLE fx WITH REPLICATION;

-- Make sure fx can read app.counterparty (it owns the table via Liquibase, but
-- explicit grants are cheap and document intent).
GRANT USAGE ON SCHEMA app TO fx;
GRANT SELECT ON app.counterparty TO fx;

-- Sanity checks (no DDL, just RAISE NOTICE on failure).
DO $$
BEGIN
    IF current_setting('wal_level') <> 'logical' THEN
        RAISE EXCEPTION 'wal_level must be logical (current: %). Edit postgresql.conf and restart.', current_setting('wal_level');
    END IF;
END$$;
