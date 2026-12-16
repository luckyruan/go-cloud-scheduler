ALTER TABLE report_runs
    ADD COLUMN IF NOT EXISTS state text NOT NULL DEFAULT 'ACTIVE'
        CHECK (state IN ('ACTIVE','SUCCEEDED','FAILED','CANCELLED','TIMED_OUT')),
    ADD COLUMN IF NOT EXISTS timeout_seconds integer NOT NULL DEFAULT 300
        CHECK (timeout_seconds BETWEEN 1 AND 3600),
    ADD COLUMN IF NOT EXISTS deadline_at timestamptz NOT NULL DEFAULT (now() + interval '5 minutes');

UPDATE report_runs r SET state='SUCCEEDED'
WHERE state='ACTIVE' AND EXISTS (
    SELECT 1 FROM report_steps s WHERE s.report_id=r.id AND s.name IN ('single','write') AND s.status='SUCCEEDED'
);
UPDATE report_runs r SET state='FAILED'
WHERE state='ACTIVE' AND EXISTS (
    SELECT 1 FROM report_steps s WHERE s.report_id=r.id AND s.status='FAILED'
);

ALTER TABLE report_steps
    ADD COLUMN IF NOT EXISTS previous_execution_ids uuid[] NOT NULL DEFAULT '{}';
ALTER TABLE report_steps DROP CONSTRAINT IF EXISTS report_steps_status_check;
ALTER TABLE report_steps ADD CONSTRAINT report_steps_status_check
    CHECK (status IN ('WAITING','QUEUED','SUCCEEDED','FAILED','SKIPPED','CANCELLED'));

CREATE INDEX IF NOT EXISTS idx_report_runs_active_deadline ON report_runs(deadline_at) WHERE state='ACTIVE';
