package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/interview/go-cloud-scheduler/internal/domain"
	"github.com/jackc/pgx/v5"
)

var ErrExecutionConflict = errors.New("execution ID already used for another submission")

// SubmitOneOff stores a disabled task definition and its one execution in one transaction.
// The caller retains the UUID, so a retry after losing the HTTP response returns the same job.
func (p *Postgres) SubmitOneOff(ctx context.Context, id string, task domain.Task) error {
	tx, err := p.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	if err := EnqueueOneOff(ctx, tx, id, task); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// EnqueueOneOff lets a coordinator commit its workflow state and the execution together.
func EnqueueOneOff(ctx context.Context, tx pgx.Tx, id string, task domain.Task) error {
	payload, err := json.Marshal(task.Payload)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO tasks(id,name,cron_expression,payload,timeout_seconds,max_retries,enabled,next_run_at)
		VALUES($1,$2,'',$3,$4,$5,false,now()) ON CONFLICT(id) DO NOTHING`,
		id, task.Name, payload, task.TimeoutSeconds, task.MaxRetries)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 0 {
		if _, err := tx.Exec(ctx, `INSERT INTO executions(id,task_id,scheduled_at) VALUES($1,$1,now())`, id); err != nil {
			return err
		}
	} else {
		var same bool
		err := tx.QueryRow(ctx, `SELECT EXISTS(
			SELECT 1 FROM tasks t JOIN executions e ON e.task_id=t.id AND e.id=t.id
			WHERE t.id=$1 AND t.cron_expression='' AND t.name=$2 AND t.payload=$3
				AND t.timeout_seconds=$4 AND t.max_retries=$5)`,
			id, task.Name, payload, task.TimeoutSeconds, task.MaxRetries).Scan(&same)
		if err != nil {
			return err
		}
		if !same {
			return ErrExecutionConflict
		}
	}
	return nil
}

func (p *Postgres) ExecutionStatus(ctx context.Context, id string) (domain.ExecutionStatus, error) {
	result := domain.ExecutionStatus{ID: id}
	err := p.Pool.QueryRow(ctx, `SELECT status,attempt,coalesce(error_message,'') FROM executions WHERE id=$1`, id).
		Scan(&result.Status, &result.Attempt, &result.Error)
	return result, err
}
