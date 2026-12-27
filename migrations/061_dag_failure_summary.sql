-- 061 DAG failure summary fields on plan runs (计划运行根因节点与被阻断下游).
-- Optional manual additive DDL: startup AutoMigrate creates the same columns.
-- No data migration and no seed. Existing runs and schedules are untouched.

ALTER TABLE schedule_plan_runs ADD COLUMN root_cause_node_id VARCHAR(128) NOT NULL DEFAULT '';
ALTER TABLE schedule_plan_runs ADD COLUMN blocked_node_ids JSON NULL;
ALTER TABLE runs ADD COLUMN root_cause_node_id VARCHAR(128) NOT NULL DEFAULT '';
ALTER TABLE runs ADD COLUMN blocked_node_ids JSON NULL;

-- Rollback note (manual):
-- ALTER TABLE schedule_plan_runs DROP COLUMN root_cause_node_id;
-- ALTER TABLE schedule_plan_runs DROP COLUMN blocked_node_ids;
-- ALTER TABLE runs DROP COLUMN root_cause_node_id;
-- ALTER TABLE runs DROP COLUMN blocked_node_ids;
