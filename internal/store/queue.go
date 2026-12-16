package store

import (
	"context"
	"time"
)

type QueueDepth struct {
	Ready, Scheduled, Running, ExpiredLeases int64
	OldestReadySeconds                       float64
}

func (p *Postgres) QueueDepth(ctx context.Context, staleBefore time.Time) (QueueDepth, error) {
	var depth QueueDepth
	err := p.Pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status='PENDING' AND scheduled_at<=statement_timestamp()),
			count(*) FILTER (WHERE status='PENDING' AND scheduled_at>statement_timestamp()),
			count(*) FILTER (WHERE status='RUNNING' AND heartbeat_at>=$1),
			count(*) FILTER (WHERE status='RUNNING' AND (heartbeat_at IS NULL OR heartbeat_at<$1)),
			coalesce(EXTRACT(EPOCH FROM (statement_timestamp()-
				min(scheduled_at) FILTER (WHERE status='PENDING' AND scheduled_at<=statement_timestamp()))),0)
		FROM executions WHERE status IN ('PENDING','RUNNING')`, staleBefore).
		Scan(&depth.Ready, &depth.Scheduled, &depth.Running, &depth.ExpiredLeases, &depth.OldestReadySeconds)
	return depth, err
}
