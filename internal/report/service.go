package report

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Config struct {
	APIKey, WorkerURL, GatewayURL, GatewayKey, Model string
}

type Service struct {
	db        *pgxpool.Pool
	apiKey    string
	workerURL string
	gateway   jsonClient
	model     string
	metrics   *reportMetrics
}

func New(db *pgxpool.Pool, cfg Config) *Service {
	return &Service{
		db: db, apiKey: cfg.APIKey, workerURL: cfg.WorkerURL, model: cfg.Model,
		gateway: newClient(cfg.GatewayURL, "Authorization", "Bearer "+cfg.GatewayKey, 90*time.Second),
		metrics: newReportMetrics(),
	}
}

func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.metrics.registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := s.db.Ping(ctx); err != nil {
			respond(w, 503, map[string]string{"status": "DOWN"})
			return
		}
		respond(w, 200, map[string]string{"status": "UP"})
	})
	mux.HandleFunc("POST /reports", s.authorize(s.create))
	mux.HandleFunc("GET /reports/{id}", s.authorize(s.get))
	mux.HandleFunc("POST /reports/{id}/cancel", s.authorize(s.cancel))
	mux.HandleFunc("POST /reports/{id}/retry", s.authorize(s.retry))
	mux.HandleFunc("GET /skills", s.authorize(func(w http.ResponseWriter, _ *http.Request) {
		respond(w, 200, skills)
	}))
	mux.HandleFunc("POST /internal/reports/{id}/steps/{step}", s.executeStep)
	return mux
}

func (s *Service) authorize(handler http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.apiKey == "" || !hmac.Equal([]byte(s.apiKey), []byte(r.Header.Get("X-API-Key"))) {
			respond(w, 401, map[string]string{"error": "invalid report API key"})
			return
		}
		handler(w, r)
	}
}

func (s *Service) create(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Date           string `json:"date"`
		Goal           string `json:"goal"`
		Mode           string `json:"mode"`
		TimeoutSeconds *int   `json:"timeoutSeconds"`
		MemoryEnabled  *bool  `json:"memoryEnabled"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil || decoder.Decode(new(any)) != io.EOF {
		respond(w, 400, map[string]string{"error": "expected a JSON object with date and optional goal, mode and timeoutSeconds"})
		return
	}
	date, err := time.Parse(time.DateOnly, input.Date)
	if err != nil || date.Year() < 1 || date.Format(time.DateOnly) != input.Date {
		respond(w, 400, map[string]string{"error": "date must have format YYYY-MM-DD"})
		return
	}
	if input.Goal == "" {
		input.Goal = "snapshot"
	}
	if input.Goal != "snapshot" && input.Goal != "compare" {
		respond(w, 400, map[string]string{"error": "goal must be snapshot or compare"})
		return
	}
	if input.Mode == "" {
		input.Mode = "single"
	}
	if input.Mode != "single" && input.Mode != "orchestrated" {
		respond(w, 400, map[string]string{"error": "mode must be single or orchestrated"})
		return
	}
	timeout := defaultReportTimeout
	if input.TimeoutSeconds != nil {
		timeout = *input.TimeoutSeconds
	}
	if timeout < 1 || timeout > 3600 {
		respond(w, 400, map[string]string{"error": "timeoutSeconds must be between 1 and 3600"})
		return
	}
	var id string
	var deadline time.Time
	err = s.db.QueryRow(r.Context(), `WITH run AS (
		INSERT INTO report_runs(report_date,goal,mode,timeout_seconds,deadline_at,memory_enabled)
		SELECT report_date,$2,$3,$4::integer,clock_timestamp()+$4::integer*interval '1 second',coalesce($5,true)
		FROM report_daily_metrics WHERE report_date=$1 RETURNING id,mode,deadline_at
	), steps AS (
		INSERT INTO report_steps(report_id,position,name)
		SELECT run.id,stage.position,stage.name FROM run CROSS JOIN
			(VALUES ('single',1,'single'),('orchestrated',1,'collect'),('orchestrated',2,'plan'),
				('orchestrated',3,'baseline'),('orchestrated',4,'analyze'),('orchestrated',5,'write'))
			stage(mode,position,name)
		WHERE run.mode=stage.mode
	) SELECT id,deadline_at FROM run`, date, input.Goal, input.Mode, timeout, input.MemoryEnabled).Scan(&id, &deadline)
	if errors.Is(err, pgx.ErrNoRows) {
		respond(w, 404, map[string]string{"error": "no metrics for this date"})
		return
	}
	if err != nil {
		failed(w, err)
		return
	}
	w.Header().Set("Location", "/reports/"+id)
	respond(w, 202, map[string]any{"reportId": id, "status": "PENDING", "deadlineAt": deadline})
}

type stepView struct {
	Name        string      `json:"name"`
	ExecutionID string      `json:"executionId"`
	PreviousIDs []string    `json:"previousExecutionIds,omitempty"`
	Status      string      `json:"status"`
	Result      *stepResult `json:"result,omitempty"`
	Error       string      `json:"error,omitempty"`
}

func (s *Service) get(w http.ResponseWriter, r *http.Request) {
	id, ok := pathUUID(w, r)
	if !ok {
		return
	}
	rows, err := s.db.Query(r.Context(), `SELECT to_char(run.report_date,'YYYY-MM-DD'),run.goal,run.mode,run.state,run.deadline_at,
		step.name,step.execution_id,step.previous_execution_ids::text[],step.status,step.result,coalesce(step.error_message,'')
		FROM report_runs run JOIN report_steps step ON step.report_id=run.id
		WHERE run.id=$1 ORDER BY step.position`, id)
	if err != nil {
		failed(w, err)
		return
	}
	defer rows.Close()
	steps := make([]stepView, 0, 5)
	var date, goal, mode, state, reportText string
	var deadline time.Time
	status := "PENDING"
	for rows.Next() {
		var step stepView
		var data []byte
		if err := rows.Scan(&date, &goal, &mode, &state, &deadline,
			&step.Name, &step.ExecutionID, &step.PreviousIDs, &step.Status, &data, &step.Error); err != nil {
			failed(w, err)
			return
		}
		switch {
		case step.Status == "WAITING" && state == "FAILED":
			step.Status = "BLOCKED"
		case step.Status != "WAITING" && status == "PENDING":
			status = "RUNNING"
		}
		if step.Status == "SUCCEEDED" {
			if err := json.Unmarshal(data, &step.Result); err != nil || step.Result == nil {
				failed(w, errors.New("invalid saved step result"))
				return
			}
			if step.Name == "write" || step.Name == "single" {
				reportText = step.Result.Text
			}
		}
		steps = append(steps, step)
	}
	if err := rows.Err(); err != nil {
		failed(w, err)
		return
	}
	if len(steps) == 0 {
		respond(w, 404, map[string]string{"error": "report not found"})
		return
	}
	if state != "ACTIVE" {
		status = state
	}
	respond(w, 200, struct {
		ID       string     `json:"reportId"`
		Date     string     `json:"date"`
		Goal     string     `json:"goal"`
		Mode     string     `json:"mode"`
		Status   string     `json:"status"`
		Deadline time.Time  `json:"deadlineAt"`
		Steps    []stepView `json:"steps"`
		Text     string     `json:"report,omitempty"`
	}{id, date, goal, mode, status, deadline, steps, reportText})
}

func (s *Service) stepToken(reportID, step, executionID string) string {
	mac := hmac.New(sha256.New, []byte(s.apiKey))
	_, _ = io.WriteString(mac, "daily-report:"+reportID+":"+step+":"+executionID)
	return hex.EncodeToString(mac.Sum(nil))
}

func pathUUID(w http.ResponseWriter, r *http.Request) (string, bool) {
	var id pgtype.UUID
	if err := id.Scan(r.PathValue("id")); err != nil || !id.Valid {
		respond(w, 400, map[string]string{"error": "invalid report UUID"})
		return "", false
	}
	return id.String(), true
}

func failed(w http.ResponseWriter, err error) {
	slog.Error("report request failed", "error", err)
	respond(w, 500, map[string]string{"error": "internal report error"})
}

func respond(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func (s *Service) previous(ctx context.Context, reportID, step string, result *stepResult) error {
	return s.db.QueryRow(ctx, `SELECT result FROM report_steps WHERE report_id=$1 AND name=$2
		AND status='SUCCEEDED'`, reportID, step).Scan(result)
}
