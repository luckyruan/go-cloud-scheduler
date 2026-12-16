package report

import (
	"context"
	"crypto/hmac"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type metricSet struct {
	Orders       int `json:"orders"`
	HTTPRequests int `json:"httpRequests"`
	HTTPErrors   int `json:"httpErrors"`
}

type modelTrace struct {
	Model            string `json:"model"`
	Provider         string `json:"provider"`
	GatewayRequestID string `json:"gatewayRequestId"`
	PromptTokens     *int   `json:"promptTokens,omitempty"`
	CompletionTokens *int   `json:"completionTokens,omitempty"`
	TotalTokens      *int   `json:"totalTokens,omitempty"`
}

type stepResult struct {
	Metrics   *metricSet  `json:"metrics,omitempty"`
	Tool      string      `json:"tool,omitempty"`
	Route     string      `json:"route,omitempty"`
	Focus     string      `json:"focus,omitempty"`
	Text      string      `json:"text,omitempty"`
	Trace     modelTrace  `json:"modelCall"`
	ToolTrace *modelTrace `json:"toolSelectionCall,omitempty"`
	Memory    *memoryRef  `json:"memory,omitempty"`
	Skills    []skillCall `json:"skillCalls"`
}

func (s *Service) executeStep(w http.ResponseWriter, r *http.Request) {
	id, ok := pathUUID(w, r)
	if !ok {
		return
	}
	name := r.PathValue("step")
	executionID := r.Header.Get("Idempotency-Key")
	if s.apiKey == "" || executionID == "" ||
		!hmac.Equal([]byte(s.stepToken(id, name, executionID)), []byte(r.Header.Get("X-Report-Step-Token"))) {
		respond(w, 401, map[string]string{"error": "invalid report step token"})
		return
	}
	var saved []byte
	var date, goal, state, executionState string
	var deadline time.Time
	var attempt int
	ctx := r.Context()
	err := s.db.QueryRow(ctx, `SELECT step.result,to_char(run.report_date,'YYYY-MM-DD'),run.goal,
		run.state,run.deadline_at,coalesce(e.status,''),coalesce(e.attempt,0)
		FROM report_steps step JOIN report_runs run ON run.id=step.report_id
		LEFT JOIN executions e ON e.id=step.execution_id
		WHERE step.report_id=$1 AND step.name=$2 AND step.execution_id::text=$3`,
		id, name, executionID).Scan(&saved, &date, &goal, &state, &deadline, &executionState, &attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		respond(w, 404, map[string]string{"error": "report step not found"})
		return
	}
	if err != nil {
		failed(w, err)
		return
	}
	if state == "CANCELLED" || state == "TIMED_OUT" {
		respond(w, 409, map[string]string{"error": "report has stopped"})
		return
	}
	if saved == nil {
		if state != "ACTIVE" || executionState != "RUNNING" ||
			r.Header.Get("X-Scheduler-Attempt") != strconv.Itoa(attempt) || !time.Now().Before(deadline) {
			respond(w, 409, map[string]string{"error": "report execution is no longer active"})
			return
		}
		ctx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		go s.watchExecution(ctx, cancel, id, executionID, attempt)
		memory, err := s.recall(ctx, id, name)
		if err != nil {
			failed(w, err)
			return
		}
		result, err := s.runAgent(ctx, id, name, date, goal, memory)
		if err != nil {
			slog.Warn("report agent failed", "reportId", id, "step", name, "error", err)
			respond(w, 502, map[string]string{"error": "report agent step failed; see report service log"})
			return
		}
		result.Memory = memory
		saved, err := s.saveResult(ctx, id, executionID, attempt, result)
		if err != nil {
			failed(w, err)
			return
		}
		if !saved {
			respond(w, 409, map[string]string{"error": "report execution is no longer active"})
			return
		}
	}
	// The scheduler only needs a reference. The coordinator reads the saved result.
	respond(w, 200, map[string]string{"executionId": executionID, "step": name})
}

func (s *Service) runAgent(ctx context.Context, id, name, date, goal string, memory *memoryRef) (stepResult, error) {
	switch name {
	case "single":
		return s.singleAgent(ctx, date, goal, memory)
	case "collect", "baseline":
		offset := 0
		if name == "baseline" {
			offset = -1
		}
		// The delegated step exposes only the registered read-only metrics action.
		call, trace, err := s.choose(ctx, name, metricsSkill,
			"Delegated task: load orders, requests, and errors for a specific day."+history(memory), "load_daily_metrics")
		if err != nil {
			return stepResult{}, err
		}
		_, data, err := s.loadMetrics(ctx, date, offset)
		return stepResult{Metrics: &data, Tool: call.Action, Trace: trace, Skills: []skillCall{call}}, err
	case "plan":
		facts, err := s.facts(ctx, id, date)
		if err != nil {
			return stepResult{}, err
		}
		call, trace, err := s.choose(ctx, name, routingSkill,
			"Goal: "+goal+"\nOnly the current day's metrics are available.\n"+facts+history(memory),
			"analyze", "baseline")
		if err != nil {
			return stepResult{}, err
		}
		if goal == "compare" && call.Action != "baseline" {
			return stepResult{}, errors.New("orchestrator skipped required prior-day data")
		}
		return stepResult{Route: call.Action, Trace: trace, Skills: []skillCall{call}}, nil
	case "analyze", "write":
		facts, err := s.facts(ctx, id, date)
		if err != nil {
			return stepResult{}, err
		}
		if name == "analyze" {
			call, trace, err := s.choose(ctx, name, analysisSkill, facts+history(memory), "inspect_errors", "review_orders")
			if err != nil {
				return stepResult{}, err
			}
			return stepResult{Focus: call.Action, Text: followUp(call.Action), Trace: trace, Skills: []skillCall{call}}, nil
		}
		var analysis stepResult
		if err := s.previous(ctx, id, "analyze", &analysis); err != nil {
			return stepResult{}, err
		}
		call, trace, err := s.choose(ctx, name, writingSkill,
			facts+"\nAnalyst notes: "+analysis.Text+history(memory), "reliability_first", "business_first")
		if err != nil {
			return stepResult{}, err
		}
		return stepResult{Focus: call.Action, Text: renderReport(facts, call.Action, analysis.Focus),
			Trace: trace, Skills: []skillCall{call}}, nil
	default:
		return stepResult{}, errors.New("unknown report step")
	}
}

func (s *Service) singleAgent(ctx context.Context, date, goal string, memory *memoryRef) (stepResult, error) {
	read, toolTrace, err := s.choose(ctx, "single", metricsSkill, "Goal: "+goal+history(memory),
		"load_daily_metrics", "load_daily_metrics_with_baseline")
	if err != nil {
		return stepResult{}, err
	}
	tool := read.Action
	if goal == "compare" && tool != "load_daily_metrics_with_baseline" {
		return stepResult{}, errors.New("single agent skipped required prior-day data")
	}
	_, today, err := s.loadMetrics(ctx, date, 0)
	if err != nil {
		return stepResult{}, err
	}
	facts := metricsText(date, today)
	if tool == "load_daily_metrics_with_baseline" {
		priorDate, before, err := s.loadMetrics(ctx, date, -1)
		if err != nil {
			return stepResult{}, err
		}
		facts += previousFacts(priorDate, today, before)
	}
	// Compact the working context to the outcome of the tool call. The
	// instruction to emit an action name belongs to the earlier phase.
	write, trace, err := s.choose(ctx, "single", writingSkill,
		"Database tool result:\n"+facts, "reliability_first", "business_first")
	if err != nil {
		return stepResult{}, err
	}
	return stepResult{Tool: tool, Metrics: &today, Trace: trace, ToolTrace: &toolTrace,
		Focus: write.Action, Skills: []skillCall{read, write}, Text: renderReport(facts, write.Action, "")}, nil
}

func renderReport(facts, focus, investigation string) string {
	title := "HTTP reliability update"
	if focus == "business_first" {
		title = "Order activity update"
	}
	if investigation == "" {
		if focus == "business_first" {
			investigation = "review_orders"
		} else {
			investigation = "inspect_errors"
		}
	}
	return "# Daily report: " + title + "\n\n" + facts + "\n\n## Suggested follow-up\n\n" + followUp(investigation)
}

func followUp(action string) string {
	if action == "review_orders" {
		return "Review order totals by time window before drawing conclusions."
	}
	return "Inspect HTTP errors by endpoint and status code before drawing conclusions."
}

func (s *Service) loadMetrics(ctx context.Context, date string, offset int) (string, metricSet, error) {
	day, err := time.Parse(time.DateOnly, date)
	if err != nil {
		return "", metricSet{}, err
	}
	day = day.AddDate(0, 0, offset)
	var data metricSet
	err = s.db.QueryRow(ctx, `SELECT order_count,http_requests,http_errors FROM report_daily_metrics
		WHERE report_date=$1`, day).Scan(&data.Orders, &data.HTTPRequests, &data.HTTPErrors)
	return day.Format(time.DateOnly), data, err
}

func (s *Service) facts(ctx context.Context, id, date string) (string, error) {
	var collected, baseline stepResult
	if err := s.previous(ctx, id, "collect", &collected); err != nil {
		return "", err
	}
	if collected.Metrics == nil {
		return "", errors.New("missing collected metrics")
	}
	facts := metricsText(date, *collected.Metrics)
	err := s.previous(ctx, id, "baseline", &baseline)
	if errors.Is(err, pgx.ErrNoRows) {
		return facts, nil
	}
	if err != nil {
		return "", err
	}
	if baseline.Metrics == nil {
		return "", errors.New("missing baseline metrics")
	}
	day, err := time.Parse(time.DateOnly, date)
	if err != nil {
		return "", err
	}
	return facts + previousFacts(day.AddDate(0, 0, -1).Format(time.DateOnly), *collected.Metrics, *baseline.Metrics), nil
}

func previousFacts(date string, today, prior metricSet) string {
	facts := "\n\nPrevious day:\n" + metricsText(date, prior)
	if today.HTTPRequests > 0 && prior.HTTPRequests > 0 {
		currentRate := 100 * float64(today.HTTPErrors) / float64(today.HTTPRequests)
		previousRate := 100 * float64(prior.HTTPErrors) / float64(prior.HTTPRequests)
		facts += fmt.Sprintf("\n\nChanges vs previous day: orders %+d; HTTP error rate %+.2f percentage points.",
			today.Orders-prior.Orders, currentRate-previousRate)
	}
	return facts
}

func metricsText(date string, m metricSet) string {
	rate := "unavailable (no requests)"
	if m.HTTPRequests > 0 {
		rate = fmt.Sprintf("%.2f%%", 100*float64(m.HTTPErrors)/float64(m.HTTPRequests))
	}
	return fmt.Sprintf("Date: %s\nOrders: %d\nHTTP requests: %d\nHTTP errors: %d\nHTTP error rate: %s",
		date, m.Orders, m.HTTPRequests, m.HTTPErrors, rate)
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func (s *Service) complete(ctx context.Context, messages []chatMessage, maxTokens int, responseFormat any) (string, modelTrace, error) {
	input := map[string]any{
		"model": s.model, "stream": false, "temperature": 0, "max_tokens": maxTokens,
		"messages": messages,
	}
	input["response_format"] = responseFormat
	var response struct {
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     *int `json:"prompt_tokens"`
			CompletionTokens *int `json:"completion_tokens"`
			TotalTokens      *int `json:"total_tokens"`
		} `json:"usage"`
	}
	headers, err := s.gateway.do(ctx, http.MethodPost, "/v1/chat/completions", input, &response)
	if err != nil {
		return "", modelTrace{}, err
	}
	trace := modelTrace{
		Model: response.Model, Provider: headers.Get("X-Upstream-Provider"),
		GatewayRequestID: headers.Get("X-Request-ID"),
	}
	if trace.Model == "" {
		trace.Model = s.model
	}
	if trace.GatewayRequestID == "" || trace.Provider == "" || strings.HasPrefix(strings.ToLower(trace.Provider), "mock") ||
		strings.EqualFold(trace.Model, "mock-chat") {
		return "", modelTrace{}, errors.New("report requires a routed, non-Mock gateway provider")
	}
	trace.PromptTokens = nonnegativeTokens(response.Usage.PromptTokens)
	trace.CompletionTokens = nonnegativeTokens(response.Usage.CompletionTokens)
	trace.TotalTokens = nonnegativeTokens(response.Usage.TotalTokens)
	if trace.TotalTokens == nil && trace.PromptTokens != nil && trace.CompletionTokens != nil {
		total := *trace.PromptTokens + *trace.CompletionTokens
		trace.TotalTokens = &total
	}
	if len(response.Choices) == 0 || strings.TrimSpace(response.Choices[0].Message.Content) == "" {
		return "", trace, errors.New("model returned no text")
	}
	return strings.TrimSpace(response.Choices[0].Message.Content), trace, nil
}

func nonnegativeTokens(count *int) *int {
	if count != nil && *count < 0 {
		return nil
	}
	return count
}
