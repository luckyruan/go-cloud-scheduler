package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/interview/go-cloud-scheduler/internal/domain"
)

func TestLongJobRenewsAndCompletionCarriesOwnership(t *testing.T) {
	var renewals atomic.Int32
	completed := make(chan domain.Completion, 1)
	scheduler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/complete") {
			var c domain.Completion
			if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
				t.Error(err)
			}
			completed <- c
		} else if strings.Contains(r.URL.Path, "/executions/") {
			var b map[string]string
			if err := json.NewDecoder(r.Body).Decode(&b); err != nil {
				t.Error(err)
			}
			if b["claimToken"] != "owner-token" {
				t.Error("renewal lost token")
			}
			renewals.Add(1)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer scheduler.Close()
	job := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Idempotency-Key") != "e1" || r.Header.Get("X-Scheduler-Execution-ID") != "e1" {
			t.Error("missing stable downstream deduplication key")
		}
		deadline := time.NewTimer(2 * time.Second)
		defer deadline.Stop()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for renewals.Load() == 0 {
			select {
			case <-tick.C:
			case <-deadline.C:
				t.Error("no execution renewal")
				return
			}
		}
		_, _ = w.Write([]byte("done"))
	}))
	defer job.Close()
	worker := worker{baseURL: scheduler.URL, id: "w1", client: scheduler.Client(), jobClient: job.Client(), heartbeatInterval: 5 * time.Millisecond}
	worker.execute(context.Background(), &domain.Execution{ID: "e1", ClaimToken: "owner-token", TimeoutSecs: 3, Payload: map[string]any{"url": job.URL}})
	select {
	case c := <-completed:
		if !c.Success || c.ClaimToken != "owner-token" || c.Output != "done" {
			t.Fatalf("completion=%+v", c)
		}
	default:
		t.Fatal("missing completion")
	}
}

func TestWorkersRespectCapacityAndReach128ActiveRequests(t *testing.T) {
	const replicas, perWorker = 4, 32
	const capacity = replicas * perWorker
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)

	release := make(chan struct{})
	started := make(chan struct{}, capacity+1)
	completed := make(chan struct{}, capacity+1)
	var active, peak, claims atomic.Int32
	job := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		now := active.Add(1)
		defer active.Add(-1)
		for previous := peak.Load(); now > previous && !peak.CompareAndSwap(previous, now); previous = peak.Load() {
		}
		started <- struct{}{}
		select {
		case <-release:
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer job.Close()

	scheduler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/claim"):
			n := claims.Add(1)
			if n <= capacity+1 {
				execution := domain.Execution{
					ID: fmt.Sprint(n), ClaimToken: "token", TimeoutSecs: 20,
					Payload: map[string]any{"url": job.URL},
				}
				_ = json.NewEncoder(w).Encode(execution)
				return
			}
		case strings.HasSuffix(r.URL.Path, "/complete"):
			completed <- struct{}{}
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer scheduler.Close()
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	for i := 0; i < replicas; i++ {
		w := &worker{
			id: fmt.Sprint(i), baseURL: scheduler.URL, client: scheduler.Client(),
			jobClient: job.Client(), concurrency: perWorker, pollInterval: 10 * time.Millisecond,
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			w.run(ctx)
		}()
	}
	for i := 0; i < capacity; i++ {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatalf("only %d active requests reached the target", peak.Load())
		}
	}
	if peak.Load() != capacity || claims.Load() != capacity {
		t.Fatalf("at capacity: peak=%d claims=%d, want %d each", peak.Load(), claims.Load(), capacity)
	}
	close(release)
	for i := 0; i <= capacity; i++ {
		select {
		case <-completed:
		case <-ctx.Done():
			t.Fatalf("completed only %d tasks, want %d", i, capacity+1)
		}
	}
	if peak.Load() != capacity {
		t.Fatalf("peak=%d, want %d", peak.Load(), capacity)
	}
	t.Logf("peak downstream concurrency=%d across %d worker instances", peak.Load(), replicas)
}
