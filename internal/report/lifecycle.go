package report

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const defaultReportTimeout = 300

type runState struct {
	state   string
	expired bool
}

// All phase changes lock the report row before changing its steps or scheduler executions.
func lockRun(ctx context.Context, tx pgx.Tx, id string) (runState, error) {
	var run runState
	var deadline time.Time
	err := tx.QueryRow(ctx, `SELECT state,deadline_at
		FROM report_runs WHERE id=$1 FOR UPDATE`, id).Scan(&run.state, &deadline)
	if err == nil && run.state == "ACTIVE" {
		// Check the database clock after the lock has actually been acquired.
		err = tx.QueryRow(ctx, `SELECT $1::timestamptz<=clock_timestamp()`, deadline).Scan(&run.expired)
	}
	return run, err
}

func (s *Service) cancel(w http.ResponseWriter, r *http.Request) {
	id, ok := pathUUID(w, r)
	if !ok {
		return
	}
	state, err := s.stop(r.Context(), id, "CANCELLED")
	writeLifecycle(w, id, state, "CANCELLED", err)
}

func (s *Service) retry(w http.ResponseWriter, r *http.Request) {
	id, ok := pathUUID(w, r)
	if !ok {
		return
	}
	state, err := s.resume(r.Context(), id)
	writeLifecycle(w, id, state, "ACTIVE", err)
}

func writeLifecycle(w http.ResponseWriter, id, state, expected string, err error) {
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		respond(w, 404, map[string]string{"error": "report not found"})
	case errors.Is(err, errRetryAlreadyStarted):
		respond(w, 409, map[string]string{"error": err.Error()})
	case err != nil:
		failed(w, err)
	case state != expected:
		respond(w, 409, map[string]string{"error": "report cannot change from " + state, "status": state})
	case state == "ACTIVE":
		respond(w, 202, map[string]string{"reportId": id, "status": "PENDING"})
	default:
		respond(w, 200, map[string]string{"reportId": id, "status": state})
	}
}

func (s *Service) stop(ctx context.Context, id, requested string) (string, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	run, err := lockRun(ctx, tx, id)
	if err != nil || run.state != "ACTIVE" {
		return run.state, err
	}
	if requested == "TIMED_OUT" && !run.expired {
		return run.state, nil
	}
	state, reason := "CANCELLED", "report cancelled by request"
	if run.expired {
		state, reason = "TIMED_OUT", "report deadline exceeded"
	}
	if _, err := tx.Exec(ctx, `UPDATE report_runs SET state=$2 WHERE id=$1`, id, state); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, `UPDATE executions e
		SET status='CANCELLED',claim_token=NULL,finished_at=clock_timestamp(),error_message=$2
		FROM report_steps s WHERE s.report_id=$1 AND s.execution_id=e.id
			AND e.status IN ('PENDING','RUNNING')`, id, reason); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, `UPDATE report_steps SET status='CANCELLED',error_message=$2
		WHERE report_id=$1 AND status IN ('WAITING','QUEUED')`, id, reason); err != nil {
		return "", err
	}
	return state, tx.Commit(ctx)
}

var errRetryAlreadyStarted = errors.New("report is already active")

func (s *Service) resume(ctx context.Context, id string) (string, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	run, err := lockRun(ctx, tx, id)
	if err != nil {
		return "", err
	}
	if run.state == "ACTIVE" {
		return "", errRetryAlreadyStarted
	}
	if run.state != "FAILED" && run.state != "TIMED_OUT" {
		return run.state, nil
	}
	// Keep successful and skipped steps. Rotate execution IDs for unfinished steps
	// so an older Worker cannot publish to the new attempt.
	if _, err := tx.Exec(ctx, `UPDATE report_steps s
		SET previous_execution_ids=CASE WHEN EXISTS (SELECT 1 FROM executions e WHERE e.id=s.execution_id)
				THEN array_append(previous_execution_ids,execution_id) ELSE previous_execution_ids END,
			execution_id=gen_random_uuid(),status='WAITING',error_message=NULL,checked_at=NULL
		WHERE report_id=$1 AND status IN ('FAILED','CANCELLED')`, id); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, `UPDATE report_runs SET state='ACTIVE',
		deadline_at=clock_timestamp()+timeout_seconds*interval '1 second' WHERE id=$1`, id); err != nil {
		return "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", err
	}
	s.metrics.resumptions.WithLabelValues(strings.ToLower(run.state)).Inc()
	return "ACTIVE", nil
}

func (s *Service) expire(ctx context.Context) error {
	rows, err := s.db.Query(ctx, `SELECT id FROM report_runs
		WHERE state='ACTIVE' AND deadline_at<=clock_timestamp() ORDER BY deadline_at LIMIT 32`)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, err := s.stop(ctx, id, "TIMED_OUT"); err != nil {
			return err
		}
	}
	return nil
}

// Observe database state so a cancellation made on another report replica also
// cancels the context passed to the running model request.
func (s *Service) watchExecution(ctx context.Context, cancel context.CancelFunc, id, executionID string, attempt int) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			check, finish := context.WithTimeout(ctx, time.Second)
			var running bool
			err := s.db.QueryRow(check, `SELECT EXISTS(SELECT 1
				FROM report_runs r JOIN report_steps s ON s.report_id=r.id JOIN executions e ON e.id=s.execution_id
				WHERE r.id=$1 AND s.execution_id=$2 AND r.state='ACTIVE'
					AND s.status='QUEUED' AND e.status='RUNNING' AND e.attempt=$3)`, id, executionID, attempt).Scan(&running)
			finish()
			if err == nil && !running {
				cancel()
				return
			}
		}
	}
}

func (s *Service) saveResult(ctx context.Context, id, executionID string, attempt int, result stepResult) (bool, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	run, err := lockRun(ctx, tx, id)
	if err != nil || run.state != "ACTIVE" || run.expired {
		return false, err
	}
	var owned string
	err = tx.QueryRow(ctx, `SELECT e.id FROM executions e JOIN report_steps s ON s.execution_id=e.id
		WHERE s.report_id=$1 AND s.status='QUEUED' AND e.id=$2 AND e.status='RUNNING' AND e.attempt=$3
		FOR UPDATE OF e`, id, executionID, attempt).Scan(&owned)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `UPDATE report_steps SET result=$2 WHERE execution_id=$1 AND result IS NULL`,
		owned, result); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}
