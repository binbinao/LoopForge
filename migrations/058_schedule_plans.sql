-- 058 schedule plans (定时编排计划).
-- Optional manual additive DDL: startup AutoMigrate creates the same table.
-- No data migration and no seed. Existing ScheduleJob tables are untouched.
-- Secret parameter definitions store only references, never plaintext values.

CREATE TABLE IF NOT EXISTS schedule_plans (
  id VARCHAR(64) NOT NULL PRIMARY KEY,
  project_id VARCHAR(64),
  name VARCHAR(255),
  enabled INT NOT NULL DEFAULT 0,
  archived INT NOT NULL DEFAULT 0,
  revision INT NOT NULL DEFAULT 0,
  payload JSON,
  created_at DATETIME(3) NULL,
  updated_at DATETIME(3) NULL,
  INDEX idx_schedule_plans_project_archived (project_id, archived)
) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
