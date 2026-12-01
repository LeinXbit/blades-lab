package gateway

import (
	"fmt"
	"io"
	"sync"
	"sync/atomic"
)

// metrics is a dependency-free Prometheus exposition. Keeping it hand-rolled
// avoids pulling client_golang into a lab module, while still exposing the four
// numbers that actually matter for a streaming LLM service: how many runs, how
// long they take, how long until the first token, and how many are in flight.
type metrics struct {
	runsStarted   atomic.Int64
	runsCompleted atomic.Int64
	runsFailed    atomic.Int64
	runsActive    atomic.Int64
	events        atomic.Int64
	resumes       atomic.Int64
	steerQueued   atomic.Int64
	steerRejected atomic.Int64
	tokensIn      atomic.Int64
	tokensOut     atomic.Int64

	runDuration *histogram
	firstToken  *histogram
}

func newMetrics() *metrics {
	return &metrics{
		runDuration: newHistogram([]float64{0.1, 0.5, 1, 2, 5, 10, 30}),
		firstToken:  newHistogram([]float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5}),
	}
}

// histogram is a fixed-bucket histogram rendered in Prometheus text format.
type histogram struct {
	mu     sync.Mutex
	bounds []float64
	counts []uint64 // one extra bucket for +Inf
	sum    float64
	total  uint64
}

func newHistogram(bounds []float64) *histogram {
	return &histogram{bounds: bounds, counts: make([]uint64, len(bounds)+1)}
}

func (h *histogram) observe(v float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	i := 0
	for i < len(h.bounds) && v > h.bounds[i] {
		i++
	}
	h.counts[i]++
	h.sum += v
	h.total++
}

func (h *histogram) write(w io.Writer, name, help string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	fmt.Fprintf(w, "# HELP %s %s\n", name, help)
	fmt.Fprintf(w, "# TYPE %s histogram\n", name)
	var cumulative uint64
	for i, b := range h.bounds {
		cumulative += h.counts[i]
		fmt.Fprintf(w, "%s_bucket{le=\"%g\"} %d\n", name, b, cumulative)
	}
	cumulative += h.counts[len(h.bounds)]
	fmt.Fprintf(w, "%s_bucket{le=\"+Inf\"} %d\n", name, cumulative)
	fmt.Fprintf(w, "%s_sum %g\n", name, h.sum)
	fmt.Fprintf(w, "%s_count %d\n", name, h.total)
}

func (m *metrics) write(w io.Writer, openSessions, openRuns func() int) {
	counter := func(name, help string, v int64) {
		fmt.Fprintf(w, "# HELP %s %s\n", name, help)
		fmt.Fprintf(w, "# TYPE %s counter\n", name)
		fmt.Fprintf(w, "%s %d\n", name, v)
	}
	gauge := func(name, help string, v int) {
		fmt.Fprintf(w, "# HELP %s %s\n", name, help)
		fmt.Fprintf(w, "# TYPE %s gauge\n", name)
		fmt.Fprintf(w, "%s %d\n", name, v)
	}

	counter("blades_runs_started_total", "Chat runs started.", m.runsStarted.Load())
	counter("blades_runs_completed_total", "Chat runs that finished without an error event.", m.runsCompleted.Load())
	counter("blades_runs_failed_total", "Chat runs that ended with an error event.", m.runsFailed.Load())
	counter("blades_sse_events_total", "SSE frames published to the journal.", m.events.Load())
	counter("blades_stream_resumes_total", "Streams resumed from Last-Event-ID.", m.resumes.Load())
	counter("blades_tokens_input_total", "Input tokens reported by providers.", m.tokensIn.Load())
	counter("blades_tokens_output_total", "Output tokens reported by providers.", m.tokensOut.Load())

	fmt.Fprintf(w, "# HELP blades_steering_total Steering attempts by result.\n")
	fmt.Fprintf(w, "# TYPE blades_steering_total counter\n")
	fmt.Fprintf(w, "blades_steering_total{result=\"queued\"} %d\n", m.steerQueued.Load())
	fmt.Fprintf(w, "blades_steering_total{result=\"rejected\"} %d\n", m.steerRejected.Load())

	gauge("blades_sessions_open", "Sessions held open in this process.", openSessions())
	gauge("blades_runs_active", "Runs currently in flight.", openRuns())

	m.runDuration.write(w, "blades_run_duration_seconds", "Wall time of a chat run.")
	m.firstToken.write(w, "blades_first_token_seconds", "Time from run start to the first text delta.")
}
