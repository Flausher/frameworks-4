package main

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"
)

type Handler struct {
	store   *Store
	metrics *Metrics
	logger  *slog.Logger
}

func NewHandler(store *Store, metrics *Metrics, logger *slog.Logger) *Handler {
	return &Handler{store: store, metrics: metrics, logger: logger}
}

type createProcessRequest struct {
	ProcessKey string `json:"process_key"`
}

type createProcessResponse struct {
	CorrelationID string `json:"correlation_id"`
	ProcessKey    string `json:"process_key"`
	State         string `json:"state"`
}

type eventRequest struct {
	IdempotencyKey  string `json:"idempotency_key"`
	Event           string `json:"event"`
	SimulateFailure bool   `json:"simulate_failure"`
}

type eventResponse struct {
	CorrelationID    string `json:"correlation_id"`
	ProcessKey       string `json:"process_key"`
	PreviousState    string `json:"previous_state"`
	CurrentState     string `json:"current_state"`
	Event            string `json:"event"`
	IdempotentReplay bool   `json:"idempotent_replay"`
	Compensated      bool   `json:"compensated"`
}

type processStateResponse struct {
	CorrelationID string `json:"correlation_id"`
	ProcessKey    string `json:"process_key"`
	State         string `json:"state"`
}

type errorResponse struct {
	CorrelationID string `json:"correlation_id"`
	Error         string `json:"error"`
}

type readinessResponse struct {
	Status    string `json:"status"`
	Processes int    `json:"processes,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

func getCorrelationID(r *http.Request) string {
	if id := r.Header.Get("X-Correlation-ID"); id != "" {
		return id
	}
	return newUUID()
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (h *Handler) CreateProcess(w http.ResponseWriter, r *http.Request) {
	corrID := getCorrelationID(r)

	var req createProcessRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ProcessKey == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{CorrelationID: corrID, Error: "process_key is required"})
		return
	}

	process, err := h.store.Create(req.ProcessKey)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrAlreadyExists) {
			status = http.StatusConflict
		}
		writeJSON(w, status, errorResponse{CorrelationID: corrID, Error: err.Error()})
		return
	}

	h.logger.Info("process created",
		slog.String("correlation_id", corrID),
		slog.String("process_key", process.Key),
		slog.String("state", string(StateNew)),
	)

	writeJSON(w, http.StatusCreated, createProcessResponse{
		CorrelationID: corrID,
		ProcessKey:    process.Key,
		State:         string(StateNew),
	})
}

func (h *Handler) SendEvent(w http.ResponseWriter, r *http.Request) {
	corrID := getCorrelationID(r)
	processKey := r.PathValue("key")

	var req eventRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{CorrelationID: corrID, Error: "invalid request body"})
		return
	}
	if req.IdempotencyKey == "" || req.Event == "" {
		writeJSON(w, http.StatusBadRequest, errorResponse{CorrelationID: corrID, Error: "idempotency_key and event are required"})
		return
	}

	process, err := h.store.Get(processKey)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrProcessNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, errorResponse{CorrelationID: corrID, Error: err.Error()})
		return
	}

	start := time.Now()
	result, err := process.Apply(req.IdempotencyKey, Event(req.Event), req.SimulateFailure)
	elapsed := time.Since(start)

	if err != nil {
		h.metrics.FailedTransitions.Add(1)
		h.logger.Error("transition rejected",
			slog.String("correlation_id", corrID),
			slog.String("process_key", processKey),
			slog.String("event", req.Event),
			slog.String("error", err.Error()),
		)
		writeJSON(w, http.StatusUnprocessableEntity, errorResponse{CorrelationID: corrID, Error: err.Error()})
		return
	}

	switch {
	case result.IdempotentReplay:
		h.metrics.RepeatedDeliveries.Add(1)
		h.logger.Info("idempotent replay, event ignored",
			slog.String("correlation_id", corrID),
			slog.String("process_key", processKey),
			slog.String("event", req.Event),
			slog.String("idempotency_key", req.IdempotencyKey),
			slog.String("previous_state", string(result.PreviousState)),
			slog.String("current_state", string(result.NewState)),
		)
	case result.Compensated:
		h.metrics.FailedTransitions.Add(1)
		h.metrics.Compensations.Add(1)
		h.metrics.RecordLatency(req.Event, elapsed)
		h.logger.Warn("step failed, compensation executed",
			slog.String("correlation_id", corrID),
			slog.String("process_key", processKey),
			slog.String("event", req.Event),
			slog.String("idempotency_key", req.IdempotencyKey),
			slog.String("previous_state", string(result.PreviousState)),
			slog.String("new_state", string(result.NewState)),
			slog.Duration("elapsed", elapsed),
		)
	default:
		if result.NewState == StateError {
			h.metrics.FailedTransitions.Add(1)
		} else {
			h.metrics.SuccessfulTransitions.Add(1)
		}
		h.metrics.RecordLatency(req.Event, elapsed)
		h.logger.Info("state transition",
			slog.String("correlation_id", corrID),
			slog.String("process_key", processKey),
			slog.String("event", req.Event),
			slog.String("idempotency_key", req.IdempotencyKey),
			slog.String("previous_state", string(result.PreviousState)),
			slog.String("new_state", string(result.NewState)),
			slog.Duration("elapsed", elapsed),
		)
	}

	writeJSON(w, http.StatusOK, eventResponse{
		CorrelationID:    corrID,
		ProcessKey:       processKey,
		PreviousState:    string(result.PreviousState),
		CurrentState:     string(result.NewState),
		Event:            req.Event,
		IdempotentReplay: result.IdempotentReplay,
		Compensated:      result.Compensated,
	})
}

func (h *Handler) GetProcess(w http.ResponseWriter, r *http.Request) {
	corrID := getCorrelationID(r)
	processKey := r.PathValue("key")

	process, err := h.store.Get(processKey)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, ErrProcessNotFound) {
			status = http.StatusNotFound
		}
		writeJSON(w, status, errorResponse{CorrelationID: corrID, Error: err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, processStateResponse{
		CorrelationID: corrID,
		ProcessKey:    processKey,
		State:         string(process.CurrentState()),
	})
}

func (h *Handler) Liveness(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) Readiness(w http.ResponseWriter, r *http.Request) {
	if !h.metrics.IsHealthy() {
		writeJSON(w, http.StatusServiceUnavailable, readinessResponse{
			Status: "degraded",
			Reason: "error rate exceeds threshold",
		})
		return
	}
	writeJSON(w, http.StatusOK, readinessResponse{
		Status:    "ok",
		Processes: h.store.Count(),
	})
}

func (h *Handler) GetMetrics(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.metrics.Snapshot())
}
