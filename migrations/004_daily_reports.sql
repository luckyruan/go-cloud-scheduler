CREATE TABLE IF NOT EXISTS report_daily_metrics (
    report_date date PRIMARY KEY,
    order_count integer NOT NULL CHECK (order_count >= 0),
    http_requests integer NOT NULL CHECK (http_requests >= 0),
    http_errors integer NOT NULL CHECK (http_errors BETWEEN 0 AND http_requests)
);

CREATE TABLE IF NOT EXISTS report_runs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    report_date date NOT NULL REFERENCES report_daily_metrics(report_date),
    goal text NOT NULL CHECK (goal IN ('snapshot','compare')),
    mode text NOT NULL CHECK (mode IN ('single','orchestrated')),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS report_steps (
    report_id uuid NOT NULL REFERENCES report_runs(id),
    position integer NOT NULL CHECK (position BETWEEN 1 AND 5),
    name text NOT NULL CHECK (name IN ('single','collect','plan','baseline','analyze','write')),
    execution_id uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    status text NOT NULL DEFAULT 'WAITING' CHECK (status IN ('WAITING','QUEUED','SUCCEEDED','FAILED','SKIPPED')),
    result jsonb,
    error_message text,
    checked_at timestamptz,
    PRIMARY KEY (report_id, position),
    UNIQUE (report_id, name)
);

CREATE INDEX IF NOT EXISTS idx_report_steps_reconcile
    ON report_steps(checked_at NULLS FIRST, report_id, position)
    WHERE status IN ('WAITING', 'QUEUED');
