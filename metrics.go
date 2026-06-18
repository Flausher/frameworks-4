package main

import (
	"sync"
	"sync/atomic"
	"time"
)

type Metrics struct {
	SuccessfulTransitions atomic.Int64
	FailedTransitions     atomic.Int64
	RepeatedDeliveries    atomic.Int64
	Compensations         atomic.Int64

	mu            sync.Mutex
	stepLatencies map[string][]time.Duration
}

func NewMetrics() *Metrics {
	return &Metrics{stepLatencies: make(map[string][]time.Duration)}
}

func (m *Metrics) RecordLatency(step string, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stepLatencies[step] = append(m.stepLatencies[step], d)
}

type MetricsSnapshot struct {
	SuccessfulTransitions int64              `json:"successful_transitions"`
	FailedTransitions     int64              `json:"failed_transitions"`
	RepeatedDeliveries    int64              `json:"repeated_deliveries"`
	Compensations         int64              `json:"compensations"`
	StepLatenciesAvgMs    map[string]float64 `json:"step_latencies_avg_ms"`
}

func (m *Metrics) Snapshot() MetricsSnapshot {
	m.mu.Lock()
	latencies := make(map[string]float64, len(m.stepLatencies))
	for step, durations := range m.stepLatencies {
		if len(durations) == 0 {
			continue
		}
		var total time.Duration
		for _, d := range durations {
			total += d
		}
		latencies[step] = float64(total) / float64(len(durations)) / float64(time.Millisecond)
	}
	m.mu.Unlock()
	return MetricsSnapshot{
		SuccessfulTransitions: m.SuccessfulTransitions.Load(),
		FailedTransitions:     m.FailedTransitions.Load(),
		RepeatedDeliveries:    m.RepeatedDeliveries.Load(),
		Compensations:         m.Compensations.Load(),
		StepLatenciesAvgMs:    latencies,
	}
}

func (m *Metrics) IsHealthy() bool {
	successful := m.SuccessfulTransitions.Load()
	failed := m.FailedTransitions.Load()
	total := successful + failed
	if total < 5 {
		return true
	}
	return failed*2 < total
}
