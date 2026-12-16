package report

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

type memoryRef struct {
	ReportID string `json:"sourceReportId"`
	Step     string `json:"sourceStep"`
	summary  string
}

// A completed report is the memory store. Read at most one earlier result per role,
// with the same workflow mode and goal; an unfinished or failed report is excluded.
func (s *Service) recall(ctx context.Context, currentID, name string) (*memoryRef, error) {
	roles := []string{name}
	if name == "collect" || name == "baseline" {
		roles = []string{"collect", "baseline"}
	}
	var memory memoryRef
	var previous stepResult
	err := s.db.QueryRow(ctx, `
		SELECT prior.id, step.name, step.result
		FROM report_runs current
		JOIN report_runs prior ON prior.mode=current.mode AND prior.goal=current.goal
			AND prior.created_at<current.created_at AND prior.report_date<=current.report_date
		JOIN report_steps step ON step.report_id=prior.id
		WHERE current.id=$1 AND current.memory_enabled AND prior.memory_enabled
			AND step.name=ANY($2) AND step.status='SUCCEEDED'
			AND EXISTS (SELECT 1 FROM report_steps terminal WHERE terminal.report_id=prior.id
				AND terminal.name IN ('single','write') AND terminal.status='SUCCEEDED')
		ORDER BY prior.created_at DESC, prior.id DESC, step.position DESC LIMIT 1`,
		currentID, roles).Scan(&memory.ReportID, &memory.Step, &previous)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	switch name {
	case "collect", "baseline":
		memory.summary = "The same data role previously used the tool " + previous.Tool + "."
	case "plan":
		memory.summary = "For this goal, the previous orchestrator chose " + previous.Route + "."
	case "single":
		memory.summary = "The previous report agent used " + previous.Tool + " and chose a " + previous.Focus + " headline."
	case "analyze":
		memory.summary = "The previous analysis agent chose " + previous.Focus + " as the investigation."
	default:
		memory.summary = "The previous writing agent chose a " + previous.Focus + " headline."
	}
	return &memory, nil
}

func history(memory *memoryRef) string {
	if memory == nil {
		return ""
	}
	return "\nHistorical memory from an older report. Use as an example only; do not copy its numbers or treat it as current data.\n" +
		memory.summary
}
