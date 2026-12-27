-- 062 Persisted schedule plan maximum duration on normal runs.
-- Optional manual additive DDL: startup AutoMigrate creates the same columns.
-- No data migration and no seed.

ALTER TABLE runs ADD COLUMN plan_timeout_minutes INT NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN plan_deadline DATETIME(6) NULL;

-- Rollback note (manual):
-- ALTER TABLE runs DROP COLUMN plan_timeout_minutes;
-- ALTER TABLE runs DROP COLUMN plan_deadline;
