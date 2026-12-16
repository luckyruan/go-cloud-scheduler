package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/interview/go-cloud-scheduler/internal/report"
	"github.com/interview/go-cloud-scheduler/internal/store"
)

func main() {
	if err := run(); err != nil {
		slog.Error("report service stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg := report.Config{
		APIKey: os.Getenv("REPORT_API_KEY"), WorkerURL: env("REPORT_WORKER_URL", "http://127.0.0.1:8092"),
		GatewayURL: env("REPORT_GATEWAY_URL", "http://127.0.0.1:8091"),
		GatewayKey: os.Getenv("REPORT_GATEWAY_KEY"), Model: strings.TrimSpace(os.Getenv("REPORT_MODEL")),
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" || cfg.APIKey == "" || cfg.GatewayKey == "" || cfg.Model == "" {
		return errors.New("set DATABASE_URL, REPORT_API_KEY, REPORT_GATEWAY_KEY and REPORT_MODEL")
	}
	if strings.EqualFold(cfg.Model, "mock-chat") {
		return errors.New("REPORT_MODEL must name a real gateway model")
	}
	for _, target := range []struct{ name, value string }{
		{"REPORT_WORKER_URL", cfg.WorkerURL}, {"REPORT_GATEWAY_URL", cfg.GatewayURL},
	} {
		u, err := url.Parse(target.value)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
			(u.Scheme != "http" && u.Scheme != "https") {
			return fmt.Errorf("invalid HTTP base URL in %s", target.name)
		}
	}
	cfg.WorkerURL = strings.TrimRight(cfg.WorkerURL, "/")
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	connect, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	db, err := store.Open(connect, dsn)
	if err != nil {
		return fmt.Errorf("open report database: %w", err)
	}
	defer db.Close()
	var migrated bool
	err = db.Pool.QueryRow(connect, `SELECT EXISTS(
		SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('report_runs')
			AND attname='memory_enabled' AND NOT attisdropped)`).Scan(&migrated)
	if err != nil {
		return err
	}
	if !migrated {
		return errors.New("apply the scheduler migrations through 006_report_memory_policy.sql before starting the report service")
	}
	service := report.New(db.Pool, cfg)
	server := &http.Server{
		Addr: env("REPORT_ADDRESS", "127.0.0.1:8092"), Handler: service.Handler(),
		ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 110 * time.Second,
	}
	coordinator := make(chan struct{})
	go func() {
		defer close(coordinator)
		service.Run(ctx)
	}()
	defer func() { stop(); <-coordinator }()
	serving := make(chan error, 1)
	go func() {
		slog.Info("report service listening", "address", server.Addr, "model", cfg.Model)
		serving <- server.ListenAndServe()
	}()
	select {
	case err := <-serving:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
