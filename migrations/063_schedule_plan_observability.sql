-- 063 Durable scheduler/execution events and metric samples for schedule plans.
-- Additive table only; startup AutoMigrate creates the same table in tests.
-- No data migration and no seed.

CREATE TABLE IF NOT EXISTS schedule_plan_events (
  id VARCHAR(64) NOT NULL PRIMARY KEY,
  plan_id VARCHAR(64) NOT NULL DEFAULT '',
  plan_run_id VARCHAR(64) NOT NULL DEFAULT '',
  project_id VARCHAR(64) NOT NULL DEFAULT '',
  run_id VARCHAR(64) NOT NULL DEFAULT '',
  node_id VARCHAR(64) NOT NULL DEFAULT '',
  trace_id VARCHAR(64) NOT NULL DEFAULT '',
  span_id VARCHAR(64) NOT NULL DEFAULT '',
  event_type VARCHAR(64) NOT NULL,
  phase VARCHAR(32) NOT NULL DEFAULT '',
  metric_name VARCHAR(64) NOT NULL DEFAULT '',
  metric_value DOUBLE NOT NULL DEFAULT 0,
  metric_unit VARCHAR(16) NOT NULL DEFAULT '',
  duration_ms BIGINT NOT NULL DEFAULT 0,
  message VARCHAR(512) NOT NULL DEFAULT '',
  timestamp DATETIME(6) NOT NULL,
  payload JSON NOT NULL,
  created_at DATETIME(6) NULL,
  INDEX idx_schedule_plan_events_plan_ts (plan_id, timestamp),
  INDEX idx_schedule_plan_events_run (plan_run_id),
  INDEX idx_schedule_plan_events_project (project_id),
  INDEX idx_schedule_plan_events_runid (run_id),
  INDEX idx_schedule_plan_events_trace (trace_id),
  INDEX idx_schedule_plan_events_type (event_type),
  INDEX idx_schedule_plan_events_metric (metric_name),
  INDEX idx_schedule_plan_events_ts (timestamp)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

-- Rollback note (manual):
-- DROP TABLE schedule_plan_events;
