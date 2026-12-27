-- 059 schedule plan run ledger (定时计划运行账本).
-- Optional manual additive DDL: startup AutoMigrate creates the same tables/columns.
-- No data migration and no seed. Existing ScheduleJob tables are untouched.

CREATE TABLE IF NOT EXISTS schedule_plan_runs (
  id VARCHAR(64) NOT NULL PRIMARY KEY,
  plan_id VARCHAR(64) NOT NULL,
  trigger_key VARCHAR(255) NOT NULL,
  status VARCHAR(32) NOT NULL,
  run_id VARCHAR(64) NULL,
  lease_owner VARCHAR(255) NULL,
  lease_until DATETIME(3) NULL,
  attempts INT NOT NULL DEFAULT 0,
  revision INT NOT NULL DEFAULT 0,
  payload JSON,
  created_at DATETIME(3) NULL,
  updated_at DATETIME(3) NULL,
  UNIQUE INDEX idx_schedule_plan_runs_plan_trigger (plan_id, trigger_key),
  INDEX idx_schedule_plan_runs_plan (plan_id),
  INDEX idx_schedule_plan_runs_status (status),
  INDEX idx_schedule_plan_runs_run (run_id)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

ALTER TABLE runs ADD COLUMN schedule_plan_id VARCHAR(64) NULL;
ALTER TABLE runs ADD COLUMN schedule_plan_run_id VARCHAR(64) NULL;
ALTER TABLE runs ADD COLUMN schedule_plan_revision INT NOT NULL DEFAULT 0;
ALTER TABLE runs ADD COLUMN trigger_origin VARCHAR(32) NULL;
ALTER TABLE runs ADD COLUMN scheduled_for DATETIME(3) NULL;
CREATE INDEX idx_runs_schedule_plan ON runs (schedule_plan_id);
CREATE INDEX idx_runs_schedule_plan_run ON runs (schedule_plan_run_id);

-- Rollback notes (manual):
-- DROP INDEX idx_runs_schedule_plan ON runs;
-- DROP INDEX idx_runs_schedule_plan_run ON runs;
-- ALTER TABLE runs DROP COLUMN scheduled_for, DROP COLUMN trigger_origin,
--   DROP COLUMN schedule_plan_revision, DROP COLUMN schedule_plan_run_id,
--   DROP COLUMN schedule_plan_id;
-- DROP TABLE schedule_plan_runs;
