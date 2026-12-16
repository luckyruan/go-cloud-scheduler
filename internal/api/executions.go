package api

import (
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/interview/go-cloud-scheduler/internal/domain"
	"github.com/interview/go-cloud-scheduler/internal/service"
	"github.com/interview/go-cloud-scheduler/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func (s *Server) submitExecution(w http.ResponseWriter, r *http.Request) {
	var input domain.OneOffRequest
	if !decode(w, r, &input) {
		return
	}
	var id pgtype.UUID
	if err := id.Scan(r.PathValue("id")); err != nil || !id.Valid {
		writeJSON(w, 400, map[string]string{"error": "invalid execution UUID"})
		return
	}
	rawURL, _ := input.Payload["url"].(string)
	target, err := url.Parse(rawURL)
	if err != nil || target.Hostname() == "" || target.User != nil || (target.Scheme != "http" && target.Scheme != "https") {
		writeJSON(w, 400, map[string]string{"error": "payload.url must be an HTTP or HTTPS URL"})
		return
	}
	task := domain.Task{
		Name: input.Name, Payload: input.Payload, TimeoutSeconds: input.TimeoutSeconds,
		MaxRetries: input.MaxRetries, CronExpression: "@hourly",
	}
	if err := service.PrepareTask(&task, time.Now()); err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	err = s.store.SubmitOneOff(r.Context(), id.String(), task)
	if errors.Is(err, store.ErrExecutionConflict) {
		writeJSON(w, 409, map[string]string{"error": err.Error()})
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, 202, map[string]string{"executionId": id.String()})
}

func (s *Server) executionStatus(w http.ResponseWriter, r *http.Request) {
	var id pgtype.UUID
	if err := id.Scan(r.PathValue("id")); err != nil || !id.Valid {
		writeJSON(w, 400, map[string]string{"error": "invalid execution UUID"})
		return
	}
	status, err := s.store.ExecutionStatus(r.Context(), id.String())
	if errors.Is(err, pgx.ErrNoRows) {
		writeJSON(w, 404, map[string]string{"error": "execution not found"})
		return
	}
	if err != nil {
		serverError(w, err)
		return
	}
	writeJSON(w, 200, status)
}
