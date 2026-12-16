package report

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/interview/go-cloud-scheduler/internal/domain"
	"github.com/interview/go-cloud-scheduler/internal/store"
	"github.com/jackc/pgx/v5"
)

type scheduledStep struct {
	reportID, name, executionID, status string
	outcome                             domain.ExecutionStatus
	durationSeconds                     float64
}

// Run periodically submits ready work and observes the results of earlier submissions.
// The workflow survives a restart because every stage and its execution UUID live in PostgreSQL.
func (s *Service) Run(ctx context.Context) {
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for {
		if err := s.reconcile(ctx); err != nil && ctx.Err() == nil {
			slog.Error("report reconciliation failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (s *Service) reconcile(ctx context.Context) error {
	if err := s.expire(ctx); err != nil {
		return err
	}
	rows, err := s.db.Query(ctx, `SELECT r.report_id,r.name,r.execution_id,r.status,
		coalesce(e.status,''),coalesce(e.error_message,''),
		greatest(0,coalesce(EXTRACT(EPOCH FROM e.finished_at-e.created_at),0)) FROM report_steps r
		JOIN report_runs run ON run.id=r.report_id
		LEFT JOIN executions e ON e.id=r.execution_id
		WHERE run.state='ACTIVE' AND run.deadline_at>clock_timestamp() AND
		((r.status='QUEUED' AND e.status IN ('SUCCEEDED','FAILED','CANCELLED')) OR (r.status='WAITING' AND (r.position=1 OR EXISTS (
			SELECT 1 FROM report_steps prev WHERE prev.report_id=r.report_id
				AND prev.position=r.position-1 AND prev.status IN ('SUCCEEDED','SKIPPED')))))
		ORDER BY r.checked_at NULLS FIRST,r.report_id,r.position LIMIT 32`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ready []scheduledStep
	for rows.Next() {
		var step scheduledStep
		if err := rows.Scan(&step.reportID, &step.name, &step.executionID, &step.status,
			&step.outcome.Status, &step.outcome.Error, &step.durationSeconds); err != nil {
			return err
		}
		ready = append(ready, step)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, step := range ready {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := s.advance(ctx, step); err != nil {
			slog.Warn("report step will be checked again", "executionId", step.executionID, "error", err)
		}
	}
	return nil
}

func (s *Service) advance(ctx context.Context, step scheduledStep) error {
	if _, err := s.db.Exec(ctx, `UPDATE report_steps SET checked_at=now() WHERE execution_id=$1`, step.executionID); err != nil {
		return err
	}
	if step.status == "WAITING" {
		return s.enqueue(ctx, step)
	}
	return s.applyOutcome(ctx, step, step.outcome)
}

func (s *Service) enqueue(ctx context.Context, step scheduledStep) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	run, err := lockRun(ctx, tx, step.reportID)
	if err != nil || run.state != "ACTIVE" || run.expired {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE report_steps SET status='QUEUED'
		WHERE execution_id=$1 AND status='WAITING'`, step.executionID)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	// The Worker sees the execution only after the step is QUEUED. Concurrent
	// cancellation locks the same report so there is no late HTTP submission.
	task := domain.Task{
		Name: "daily-report-" + step.name, TimeoutSeconds: 120, MaxRetries: 1,
		Payload: map[string]any{
			"url":    s.workerURL + "/internal/reports/" + step.reportID + "/steps/" + step.name,
			"method": http.MethodPost,
			"headers": map[string]string{
				"X-Report-Step-Token": s.stepToken(step.reportID, step.name, step.executionID),
			},
		},
	}
	if err := store.EnqueueOneOff(ctx, tx, step.executionID, task); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Service) applyOutcome(ctx context.Context, step scheduledStep, outcome domain.ExecutionStatus) error {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	run, err := lockRun(ctx, tx, step.reportID)
	if err != nil || run.state != "ACTIVE" || run.expired {
		return err
	}
	var hasResult bool
	var route string
	err = tx.QueryRow(ctx, `SELECT result IS NOT NULL,coalesce(result->>'route','')
		FROM report_steps WHERE execution_id=$1 AND status='QUEUED'`, step.executionID).Scan(&hasResult, &route)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	state, message := "SUCCEEDED", ""
	if outcome.Status != "SUCCEEDED" {
		state, message = "FAILED", outcome.Error
		if message == "" {
			message = fmt.Sprintf("scheduler execution %s", outcome.Status)
		}
	} else if !hasResult {
		state, message = "FAILED", "execution completed without a saved result"
	}
	if _, err := tx.Exec(ctx, `UPDATE report_steps SET status=$2,error_message=NULLIF($3,'')
		WHERE execution_id=$1`, step.executionID, state, message); err != nil {
		return err
	}
	if state == "SUCCEEDED" && step.name == "plan" && route == "analyze" {
		if _, err := tx.Exec(ctx, `UPDATE report_steps SET status='SKIPPED'
			WHERE report_id=$1 AND name='baseline' AND status='WAITING'`, step.reportID); err != nil {
			return err
		}
	}
	if state == "FAILED" || step.name == "single" || step.name == "write" {
		if _, err := tx.Exec(ctx, `UPDATE report_runs SET state=$2 WHERE id=$1`, step.reportID, state); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	s.metrics.stepTime.WithLabelValues(stepMode(step.name), step.name, strings.ToLower(state)).Observe(step.durationSeconds)
	return nil
}
