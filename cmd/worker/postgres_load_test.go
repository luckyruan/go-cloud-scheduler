package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/interview/go-cloud-scheduler/internal/api"
	"github.com/interview/go-cloud-scheduler/internal/domain"
	"github.com/interview/go-cloud-scheduler/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPostgresWorkersReach128(t *testing.T) {
	const replicas, perWorker = 4, 32
	const capacity = replicas * perWorker
	const apiKey = "load-test"
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := workerTestDB(t, ctx, false)

	started := make(chan string, capacity+1)
	release := make(chan struct{})
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started <- r.Header.Get("Idempotency-Key")
		select {
		case <-release:
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer target.Close()
	db := &store.Postgres{Pool: pool}
	app := httptest.NewServer(api.New(db, apiKey, 60*time.Second).Handler())
	defer app.Close()
	task := domain.Task{
		Name: "load", CronExpression: "@hourly", Payload: map[string]any{"url": target.URL},
		TimeoutSeconds: 45, NextRunAt: time.Now(),
	}
	if err := db.CreateTask(ctx, &task); err != nil {
		t.Fatal(err)
	}
	keys := make(map[string]bool, capacity+1)
	for i := 0; i < capacity+1; i++ {
		id, err := db.Trigger(ctx, task.ID, time.Now().Add(-time.Second))
		if err != nil {
			t.Fatal(err)
		}
		keys[id] = false
	}

	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	begin := time.Now()
	for i := 0; i < replicas; i++ {
		w := &worker{
			id: fmt.Sprintf("worker-%d", i), apiKey: apiKey, baseURL: app.URL,
			client: app.Client(), jobClient: target.Client(), concurrency: perWorker, pollInterval: 50 * time.Millisecond,
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			w.run(ctx)
		}()
	}
	for i := 0; i < capacity; i++ {
		select {
		case key := <-started:
			if seen, exists := keys[key]; !exists || seen {
				t.Fatalf("invalid or duplicate execution key %q", key)
			}
			keys[key] = true
		case <-ctx.Done():
			t.Fatalf("only %d requests reached the target: %v", i, ctx.Err())
		}
	}
	fill := time.Since(begin)
	var running, owners, pending int
	if err := pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status='RUNNING'),
		count(DISTINCT worker_id) FILTER (WHERE status='RUNNING'),
		count(*) FILTER (WHERE status='PENDING') FROM executions`).Scan(&running, &owners, &pending); err != nil {
		t.Fatal(err)
	}
	if running != capacity || owners != replicas || pending != 1 {
		t.Fatalf("running=%d owners=%d pending=%d, want %d, %d and 1", running, owners, pending, capacity, replicas)
	}
	response, err := app.Client().Get(app.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil || !strings.Contains(string(data), `scheduler_queue_executions{state="ready"} 1`+"\n") ||
		!strings.Contains(string(data), fmt.Sprintf(`scheduler_queue_executions{state="running"} %d`+"\n", capacity)) {
		t.Fatalf("queue metrics do not match the database: %v\n%s", err, data)
	}
	close(release)
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		var succeeded int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM executions WHERE status='SUCCEEDED'`).Scan(&succeeded); err != nil {
			t.Fatal(err)
		}
		if succeeded == capacity+1 {
			t.Logf("peak=%d workers=%d succeeded=%d fill=%s elapsed=%s", running, owners, succeeded, fill, time.Since(begin))
			return
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("only %d succeeded: %v", succeeded, ctx.Err())
		}
	}
}

func workerTestDB(t *testing.T, ctx context.Context, reports bool) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to run with a local PostgreSQL test database")
	}
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := fmt.Sprintf("scheduler_test_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop test schema: %v", err)
		}
	})
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	files := []string{"../../migrations/001_init.sql", "../../migrations/002_claim_token.sql", "../../migrations/003_claim_indexes.sql"}
	if reports {
		files = append(files, "../../migrations/004_daily_reports.sql", "../../migrations/005_report_lifecycle.sql",
			"../../migrations/006_report_memory_policy.sql", "../../examples/daily-report-data.sql")
	}
	for _, name := range files {
		sql, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		// PostgreSQL 13+ provides gen_random_uuid in pg_catalog.
		migration := strings.Replace(string(sql), "CREATE EXTENSION IF NOT EXISTS pgcrypto;", "", 1)
		if _, err := pool.Exec(ctx, migration); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
	}
	return pool
}
