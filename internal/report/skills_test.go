package report

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestSkillDispatchValidatesRoleAndAction(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := calls.Add(1)
		var body struct {
			Format struct {
				Type string `json:"type"`
			} `json:"response_format"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Format.Type != "json_schema" {
			t.Error("expected JSON-schema-constrained model call")
		}
		action := "analyze"
		usage := map[string]int{"prompt_tokens": 4, "completion_tokens": 2}
		if count == 2 {
			action = "unregistered"
			usage = map[string]int{"total_tokens": 3}
		}
		w.Header().Set("X-Request-ID", "test-request")
		w.Header().Set("X-Upstream-Provider", "test-provider")
		respond(w, 200, map[string]any{
			"model":   "test-model",
			"choices": []any{map[string]any{"message": map[string]string{"content": `{"action":"` + action + `"}`}}},
			"usage":   usage,
		})
	}))
	defer upstream.Close()
	s := Service{
		model: "test-model", gateway: newClient(upstream.URL, "Authorization", "Bearer test", time.Second),
		metrics: newReportMetrics(),
	}
	ctx := context.Background()
	if _, _, err := s.choose(ctx, "write", routingSkill, "test", "analyze"); err == nil || calls.Load() != 0 {
		t.Fatalf("unauthorized skill reached model: calls=%d err=%v", calls.Load(), err)
	}
	call, trace, err := s.choose(ctx, "plan", routingSkill, "test", "analyze", "baseline")
	if err != nil || call.Action != "analyze" || trace.GatewayRequestID != "test-request" {
		t.Fatalf("call=%+v trace=%+v err=%v", call, trace, err)
	}
	if _, _, err := s.choose(ctx, "plan", routingSkill, "test", "analyze", "baseline"); err == nil {
		t.Fatal("accepted an unregistered model action")
	}
	response := httptest.NewRecorder()
	s.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, sample := range []string{
		`report_model_calls_total{mode="orchestrated",outcome="ok",step="plan",usage="split"} 1`,
		`report_model_calls_total{mode="orchestrated",outcome="invalid_action",step="plan",usage="total_only"} 1`,
		`report_model_tokens_total{kind="prompt",mode="orchestrated",step="plan"} 4`,
		`report_model_tokens_total{kind="completion",mode="orchestrated",step="plan"} 2`,
		`report_model_tokens_total{kind="total",mode="orchestrated",step="plan"} 9`,
	} {
		if !strings.Contains(response.Body.String(), sample+"\n") {
			t.Errorf("missing metric %s", sample)
		}
	}
}
