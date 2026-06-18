package main

import (
	"crypto/rand"
	"fmt"
	"log/slog"
	"net/http"
	"os"
)

func newUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	}))
	slog.SetDefault(logger)

	store := NewStore()
	metrics := NewMetrics()
	h := NewHandler(store, metrics, logger)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/process", h.CreateProcess)
	mux.HandleFunc("POST /api/process/{key}/event", h.SendEvent)
	mux.HandleFunc("GET /api/process/{key}", h.GetProcess)
	mux.HandleFunc("GET /health/live", h.Liveness)
	mux.HandleFunc("GET /health/ready", h.Readiness)
	mux.HandleFunc("GET /metrics", h.GetMetrics)

	addr := ":8080"
	logger.Info("server starting", slog.String("addr", addr))
	if err := http.ListenAndServe(addr, mux); err != nil {
		logger.Error("server failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
}
