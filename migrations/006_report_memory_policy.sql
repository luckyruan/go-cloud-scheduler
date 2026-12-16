ALTER TABLE report_runs ADD COLUMN IF NOT EXISTS memory_enabled boolean NOT NULL DEFAULT true;
