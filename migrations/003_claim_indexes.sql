CREATE INDEX IF NOT EXISTS idx_executions_pending_ready
    ON executions(scheduled_at, id) WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_executions_running_heartbeat
    ON executions(heartbeat_at) WHERE status = 'RUNNING';
