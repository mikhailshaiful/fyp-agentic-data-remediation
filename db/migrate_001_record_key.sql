-- Migration 001 (11 Nov 2026): add record_key to an existing clean_data table.
-- Needed only for databases created before record_key was added to init.sql.
--
-- Run with:
--   docker exec -i fyp-postgres-1 psql -U airflow -d airflow < db/migrate_001_record_key.sql
--
-- Existing rows have no record_key and were exact repeat loads of the same
-- batch (952 rows x N runs), so they are removed; re-run the DAG to reload
-- the batch once, with keys.

BEGIN;
ALTER TABLE clean_data ADD COLUMN IF NOT EXISTS record_key VARCHAR(50);
DELETE FROM clean_data WHERE record_key IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS clean_data_record_key_uq ON clean_data (record_key);
COMMIT;
