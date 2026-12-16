package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/interview/go-cloud-scheduler/internal/api"
	"github.com/interview/go-cloud-scheduler/internal/report"
	"github.com/interview/go-cloud-scheduler/internal/store"
)

type reportSnapshot struct {
	ID     string `json:"reportId"`
	Status string
	Steps  []struct {
		Name, ExecutionID, Status string
		PreviousExecutionIDs      []string
	}
}

func TestReportLifecycleWithPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	db := workerTestDB(t, ctx, true)
	const key = "report-test-key"
	scheduler := httptest.NewServer(api.New(&store.Postgres{Pool: db}, key, 400*time.Millisecond).Handler())
	defer scheduler.Close()
	entered, interrupted := make(chan struct{}, 16), make(chan struct{}, 16)
	var block, failAnalysis atomic.Bool
	var sequence atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var input struct {
			Format struct {
				Schema struct {
					Schema struct {
						Properties struct {
							Action struct{ Enum []string }
						}
					}
				} `json:"json_schema"`
			} `json:"response_format"`
		}
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
			return
		}
		if block.Load() {
			entered <- struct{}{}
			<-r.Context().Done()
			interrupted <- struct{}{}
			return
		}
		options := input.Format.Schema.Schema.Properties.Action.Enum
		if len(options) == 0 {
			t.Error("model received no action alternatives")
			return
		}
		if failAnalysis.Load() && slices.Contains(options, "inspect_errors") {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("X-Upstream-Provider", "test-provider")
		w.Header().Set("X-Request-ID", fmt.Sprint(sequence.Add(1)))
		response := map[string]any{"choices": []any{
			map[string]any{"message": map[string]string{"content": fmt.Sprintf(`{"action":%q}`, options[0])}},
		}}
		_ = json.NewEncoder(w).Encode(response)
	}))
	defer model.Close()

	// Bind listener first so the scheduler can receive its stable callback URL.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	base := "http://" + listener.Addr().String()
	reports := report.New(db, report.Config{
		APIKey: key, WorkerURL: base, GatewayURL: model.URL, GatewayKey: key, Model: "test-model",
	})
	server := &http.Server{Handler: reports.Handler()}
	defer server.Close()
	go server.Serve(listener)
	done := make(chan struct{})
	go func() { defer close(done); reports.Run(ctx) }()
	defer func() { cancel(); <-done }()

	startWorker := func(id string) func() {
		workerCtx, stop := context.WithCancel(ctx)
		workerDone := make(chan struct{})
		w := &worker{
			id: id, apiKey: key, baseURL: scheduler.URL, client: scheduler.Client(), jobClient: serverClient,
			concurrency: 1, pollInterval: 10 * time.Millisecond, heartbeatInterval: 50 * time.Millisecond,
		}
		go func() { defer close(workerDone); w.run(workerCtx) }()
		return func() { stop(); <-workerDone }
	}
	stopWorker := startWorker("report-worker")
	defer stopWorker()

	t.Run("cancel while model request is in flight", func(t *testing.T) {
		block.Store(true)
		defer block.Store(false)
		job := reportAPI(t, ctx, base, key, http.MethodPost, "/reports", `{"date":"2026-12-15","timeoutSeconds":30}`, 202)
		awaitSignal(t, ctx, entered)
		path := "/reports/" + job.ID
		reportAPI(t, ctx, base, key, http.MethodPost, path+"/cancel", "", 200)
		reportAPI(t, ctx, base, key, http.MethodPost, path+"/cancel", "", 200)
		awaitSignal(t, ctx, interrupted)
		stopped := waitReport(t, ctx, base, key, job.ID, "CANCELLED")
		reportAPI(t, ctx, base, key, http.MethodPost, path+"/retry", "", 409)
		assertExecutionState(t, ctx, &store.Postgres{Pool: db}, stopped.Steps[0].ExecutionID, "CANCELLED", 1)
		t.Log("cancellation interrupted upstream context and revoked scheduler ownership")
	})

	t.Run("overall deadline and retry", func(t *testing.T) {
		block.Store(true)
		defer block.Store(false)
		job := reportAPI(t, ctx, base, key, http.MethodPost, "/reports", `{"date":"2026-12-15","timeoutSeconds":3}`, 202)
		awaitSignal(t, ctx, entered)
		timedOut := waitReport(t, ctx, base, key, job.ID, "TIMED_OUT")
		awaitSignal(t, ctx, interrupted)
		old := timedOut.Steps[0].ExecutionID
		assertExecutionState(t, ctx, &store.Postgres{Pool: db}, old, "CANCELLED", 1)
		block.Store(false)
		reportAPI(t, ctx, base, key, http.MethodPost, "/reports/"+job.ID+"/retry", "", 202)
		finished := waitReport(t, ctx, base, key, job.ID, "SUCCEEDED")
		if finished.Steps[0].ExecutionID == old || !slices.Contains(finished.Steps[0].PreviousExecutionIDs, old) {
			t.Fatalf("retry did not rotate the timed-out execution: %+v", finished.Steps[0])
		}
		t.Log("3-second deadline stopped the request; retry received a fresh deadline and execution ID")
	})

	t.Run("failed analysis resumes without redoing predecessors", func(t *testing.T) {
		failAnalysis.Store(true)
		defer failAnalysis.Store(false)
		job := reportAPI(t, ctx, base, key, http.MethodPost, "/reports", `{"date":"2026-12-15","mode":"orchestrated"}`, 202)
		failed := waitReport(t, ctx, base, key, job.ID, "FAILED")
		if failed.Steps[0].Status != "SUCCEEDED" || failed.Steps[1].Status != "SUCCEEDED" ||
			failed.Steps[2].Status != "SKIPPED" || failed.Steps[3].Status != "FAILED" || failed.Steps[4].Status != "BLOCKED" {
			t.Fatalf("unexpected failed workflow: %+v", failed.Steps)
		}
		old := failed.Steps[3].ExecutionID
		assertExecutionState(t, ctx, &store.Postgres{Pool: db}, old, "FAILED", 2)
		calls := sequence.Load()
		failAnalysis.Store(false)
		reportAPI(t, ctx, base, key, http.MethodPost, "/reports/"+job.ID+"/retry", "", 202)
		finished := waitReport(t, ctx, base, key, job.ID, "SUCCEEDED")
		for i := 0; i < 3; i++ {
			if finished.Steps[i].ExecutionID != failed.Steps[i].ExecutionID {
				t.Fatalf("retry changed completed predecessor %s", finished.Steps[i].Name)
			}
		}
		if finished.Steps[3].ExecutionID == old || !slices.Contains(finished.Steps[3].PreviousExecutionIDs, old) ||
			sequence.Load()-calls != 2 {
			t.Fatalf("retry should only call analysis and writing: %+v", finished.Steps)
		}
		t.Log("analysis exhausted 2 attempts; manual recovery only called analysis and writing")
	})

	t.Run("Worker loss is recovered by another Worker", func(t *testing.T) {
		block.Store(true)
		defer block.Store(false)
		job := reportAPI(t, ctx, base, key, http.MethodPost, "/reports", `{"date":"2026-12-15","timeoutSeconds":30}`, 202)
		awaitSignal(t, ctx, entered)
		pending := reportAPI(t, ctx, base, key, http.MethodGet, "/reports/"+job.ID, "", 200)
		stopWorker()
		awaitSignal(t, ctx, interrupted)
		block.Store(false)
		stopReplacement := startWorker("replacement-worker")
		defer stopReplacement()
		finished := waitReport(t, ctx, base, key, job.ID, "SUCCEEDED")
		if finished.Steps[0].ExecutionID != pending.Steps[0].ExecutionID {
			t.Fatal("Worker takeover should reclaim the same execution")
		}
		assertExecutionState(t, ctx, &store.Postgres{Pool: db}, finished.Steps[0].ExecutionID, "SUCCEEDED", 2)
		t.Log("replacement Worker reused the execution ID and completed attempt 2")
	})
}

var serverClient = &http.Client{Timeout: 5 * time.Second}

func reportAPI(t *testing.T, ctx context.Context, base, key, method, path, body string, want int) reportSnapshot {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-API-Key", key)
	res, err := serverClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var result reportSnapshot
	if res.StatusCode != want {
		t.Fatalf("%s %s returned %d, want %d", method, path, res.StatusCode, want)
	}
	if err := json.NewDecoder(res.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	return result
}

func waitReport(t *testing.T, ctx context.Context, base, key, id, want string) reportSnapshot {
	t.Helper()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for {
		result := reportAPI(t, ctx, base, key, http.MethodGet, "/reports/"+id, "", 200)
		if result.Status == want {
			return result
		}
		if slices.Contains([]string{"FAILED", "CANCELLED", "TIMED_OUT", "SUCCEEDED"}, result.Status) {
			t.Fatalf("report ended as %s, want %s: %+v", result.Status, want, result.Steps)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %+v", want, result)
		case <-tick.C:
		}
	}
}

func awaitSignal(t *testing.T, ctx context.Context, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatal("expected gateway request state change")
	}
}

func assertExecutionState(t *testing.T, ctx context.Context, db *store.Postgres, id, state string, attempt int) {
	t.Helper()
	actual, err := db.ExecutionStatus(ctx, id)
	if err != nil || actual.Status != state || actual.Attempt != attempt {
		t.Fatalf("execution state=%+v err=%v, want %s attempt %d", actual, err, state, attempt)
	}
}
