package api

import (
	"context"
	"time"

	"github.com/interview/go-cloud-scheduler/internal/store"
	"github.com/prometheus/client_golang/prometheus"
)

type queueCollector struct {
	db                         *store.Postgres
	claimTimeout               time.Duration
	depth, oldest, readSuccess *prometheus.Desc
}

func newQueueCollector(db *store.Postgres, claimTimeout time.Duration) *queueCollector {
	return &queueCollector{
		db: db, claimTimeout: claimTimeout,
		depth:       prometheus.NewDesc("scheduler_queue_executions", "Executions by current queue state.", []string{"state"}, nil),
		oldest:      prometheus.NewDesc("scheduler_queue_oldest_ready_seconds", "Age of the oldest due, pending execution.", nil, nil),
		readSuccess: prometheus.NewDesc("scheduler_queue_read_success", "Whether the last scrape could read queue state.", nil, nil),
	}
}

func (c *queueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.depth
	ch <- c.oldest
	ch <- c.readSuccess
}

func (c *queueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	depth, err := c.db.QueueDepth(ctx, time.Now().Add(-c.claimTimeout))
	if err != nil {
		ch <- prometheus.MustNewConstMetric(c.readSuccess, prometheus.GaugeValue, 0)
		return
	}
	ch <- prometheus.MustNewConstMetric(c.readSuccess, prometheus.GaugeValue, 1)
	ch <- prometheus.MustNewConstMetric(c.oldest, prometheus.GaugeValue, depth.OldestReadySeconds)
	for state, count := range map[string]int64{
		"ready": depth.Ready, "scheduled": depth.Scheduled,
		"running": depth.Running, "expired_lease": depth.ExpiredLeases,
	} {
		ch <- prometheus.MustNewConstMetric(c.depth, prometheus.GaugeValue, float64(count), state)
	}
}
