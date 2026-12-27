-- 060 schedule plan run durable queue ordering (计划运行排队序号).
-- Optional manual additive DDL: startup AutoMigrate creates the same column.
-- No data migration and no seed. Existing ScheduleJob tables are untouched.

ALTER TABLE schedule_plan_runs ADD COLUMN queue_seq BIGINT NOT NULL DEFAULT 0;

-- Rollback note (manual):
-- ALTER TABLE schedule_plan_runs DROP COLUMN queue_seq;
