// Package gateway exposes a Blades agent over HTTP with Server-Sent Events.
//
// One session ID maps to one persisted conversation. A session runs at most one
// Agent execution at a time; while it runs, /steer and /abort inject input
// through the same event channel the Agent loop is reading, and /stream can
// attach to the live event journal from any sequence number.
package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-kratos/blades"
	"github.com/go-kratos/blades/content"
	"github.com/go-kratos/blades/contrib/session/jsonl"
	"github.com/go-kratos/blades/event"
	"github.com/go-kratos/blades/model"
	"github.com/go-kratos/blades/session"
)

var (
	// ErrRunInProgress is returned when a second chat starts on a busy session.
	ErrRunInProgress = errors.New("gateway: a run is already in progress for this session")
	// ErrNoActiveRun is returned when steering, aborting, or streaming an idle session.
	ErrNoActiveRun = errors.New("gateway: no active run for this session")
	// ErrBackpressure is returned when the steering queue is full.
	ErrBackpressure = errors.New("gateway: input queue is full")
	// ErrShuttingDown is returned once Close has started.
	ErrShuttingDown = errors.New("gateway: server is shutting down")
)

const (
	maxBodyBytes   = 1 << 20 // 1 MiB JSON body limit
	inputQueueSize = 8
)

// Defaults for a long-lived service.
const (
	defaultSessionTTL    = 30 * time.Minute
	defaultSweepInterval = 1 * time.Minute
	defaultHeartbeat     = 15 * time.Second
	defaultDrainTimeout  = 30 * time.Second
)

// Option configures a Server.
type Option func(*Server)

// WithSessionTTL evicts an idle session (closing its log file) after d.
// A non-positive value disables eviction.
func WithSessionTTL(d time.Duration) Option {
	return func(s *Server) { s.ttl = d }
}

// WithSweepInterval sets how often the janitor looks for idle sessions.
func WithSweepInterval(d time.Duration) Option {
	return func(s *Server) { s.sweep = d }
}

// WithHeartbeat sets the SSE comment interval that keeps proxies from closing an
// idle stream. A non-positive value disables heartbeats.
func WithHeartbeat(d time.Duration) Option {
	return func(s *Server) { s.heartbeat = d }
}

// WithDrainTimeout bounds how long Close waits for in-flight runs.
func WithDrainTimeout(d time.Duration) Option {
	return func(s *Server) { s.drain = d }
}

// Server wires an Agent and a session store into an HTTP handler.
type Server struct {
	agent blades.Agent
	store *jsonl.Store

	ttl       time.Duration
	sweep     time.Duration
	heartbeat time.Duration
	drain     time.Duration

	baseCtx context.Context
	cancel  context.CancelFunc

	mu      sync.Mutex
	convs   map[string]*conversation
	closing bool
	closed  bool

	stop    chan struct{}
	janitor sync.WaitGroup
	runs    sync.WaitGroup

	m        *metrics
	runCount atomic.Int64
}

// New creates a Server. The Agent must be safe for concurrent use: the default
// LLM Agent keeps its configuration immutable after construction, so a single
// instance is shared by every session.
func New(agent blades.Agent, store *jsonl.Store, opts ...Option) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		agent:     agent,
		store:     store,
		ttl:       defaultSessionTTL,
		sweep:     defaultSweepInterval,
		heartbeat: defaultHeartbeat,
		drain:     defaultDrainTimeout,
		baseCtx:   ctx,
		cancel:    cancel,
		convs:     make(map[string]*conversation),
		stop:      make(chan struct{}),
		m:         newMetrics(),
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.sweep <= 0 {
		s.sweep = time.Minute
	}
	if s.ttl > 0 {
		s.janitor.Add(1)
		go s.janitorLoop()
	}
	return s
}

// conversation is one persisted session plus its current run, if any.
type conversation struct {
	mu   sync.Mutex
	sess *jsonl.Session
	run  *liveRun

	// refs and lastUsed are guarded by Server.mu.
	refs     int
	lastUsed time.Time
}

// liveRun is an in-flight Agent execution: the channel its loop reads and the
// journal its events are published to.
type liveRun struct {
	id     string
	input  chan event.Input
	st     *stream
	closed bool
}

func (r *liveRun) closeLocked() {
	if r.closed {
		return
	}
	r.closed = true
	close(r.input)
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("POST /v1/sessions/{id}/chat", s.handleChat)
	mux.HandleFunc("GET /v1/sessions/{id}/stream", s.handleStream)
	mux.HandleFunc("POST /v1/sessions/{id}/steer", s.handleSteer)
	mux.HandleFunc("POST /v1/sessions/{id}/abort", s.handleAbort)
	mux.HandleFunc("GET /v1/sessions/{id}/messages", s.handleMessages)
	return mux
}

// Close stops accepting work, cancels in-flight runs so their loops return, and
// only then closes the session files. Closing the files first would make a
// running loop append to a closed handle and lose the turn it just produced.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.closing = true
	s.mu.Unlock()

	close(s.stop)
	s.janitor.Wait()
	s.cancel()

	drained := make(chan struct{})
	go func() {
		s.runs.Wait()
		close(drained)
	}()
	select {
	case <-drained:
	case <-time.After(s.drain):
		log.Printf("gateway: drain timeout after %s, closing session files anyway", s.drain)
	}

	s.mu.Lock()
	convs := make([]*conversation, 0, len(s.convs))
	for _, c := range s.convs {
		convs = append(convs, c)
	}
	s.convs = make(map[string]*conversation)
	s.mu.Unlock()

	var firstErr error
	for _, c := range convs {
		if err := c.sess.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// acquire returns the session for id with a reference held, opening it on first
// use. Callers must release it.
func (s *Server) acquire(id string) (*conversation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closing {
		return nil, ErrShuttingDown
	}
	c, ok := s.convs[id]
	if !ok {
		sess, err := s.store.Open(id)
		if err != nil {
			return nil, err
		}
		c = &conversation{sess: sess}
		s.convs[id] = c
	}
	c.refs++
	c.lastUsed = time.Now()
	return c, nil
}

// peek is acquire for operations that must not create a session.
func (s *Server) peek(id string) (*conversation, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	c, ok := s.convs[id]
	if !ok {
		return nil, false
	}
	c.refs++
	c.lastUsed = time.Now()
	return c, true
}

func (s *Server) release(c *conversation) {
	s.mu.Lock()
	c.refs--
	s.mu.Unlock()
}

// janitorLoop closes sessions that have been idle longer than the TTL.
func (s *Server) janitorLoop() {
	defer s.janitor.Done()
	ticker := time.NewTicker(s.sweep)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case now := <-ticker.C:
			s.evictIdle(now)
		}
	}
}

// evictIdle drops idle sessions, releasing their file handles. A session with a
// reference held (any in-flight request, including a running turn) is left
// alone, which is also why the run needs no separate check here.
func (s *Server) evictIdle(now time.Time) {
	s.mu.Lock()
	var closing []*conversation
	for id, c := range s.convs {
		if c.refs == 0 && now.Sub(c.lastUsed) > s.ttl {
			delete(s.convs, id)
			closing = append(closing, c)
		}
	}
	s.mu.Unlock()

	for _, c := range closing {
		if err := c.sess.Close(); err != nil {
			log.Printf("gateway: close idle session %s: %v", c.sess.ID(), err)
		}
	}
}

func (c *conversation) start(id string) (*liveRun, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.run != nil {
		return nil, ErrRunInProgress
	}
	run := &liveRun{id: id, input: make(chan event.Input, inputQueueSize), st: newStream()}
	c.run = run
	return run, nil
}

// finish ends the run and is safe to call more than once.
func (c *conversation) finish(run *liveRun) {
	c.mu.Lock()
	defer c.mu.Unlock()
	run.closeLocked()
	if c.run == run {
		c.run = nil
	}
}

// closeInput stops accepting new input while letting the loop drain the turn it
// already started.
func (c *conversation) closeInput(run *liveRun) {
	c.mu.Lock()
	defer c.mu.Unlock()
	run.closeLocked()
}

func (c *conversation) current() *liveRun {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.run
}

func (c *conversation) send(in event.Input) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.run == nil || c.run.closed {
		return ErrNoActiveRun
	}
	select {
	case c.run.input <- in:
		return nil
	default:
		return ErrBackpressure
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	closing := s.closing
	sessions := len(s.convs)
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"status":   "ok",
		"sessions": sessions,
		"closing":  closing,
	})
}

// handleChat starts one interaction and streams it as SSE.
//
// The run is owned by the server, not by this request: it keeps producing after
// the connection drops, and the frames stay in the journal so /stream can resume
// from Last-Event-ID.
func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Prompt string `json:"prompt"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	if body.Prompt == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "prompt is required"})
		return
	}

	conv, err := s.acquire(r.PathValue("id"))
	if err != nil {
		writeJSON(w, statusForAcquireError(err), map[string]string{"error": err.Error()})
		return
	}
	defer s.release(conv)

	run, err := conv.start(fmt.Sprintf("%s#%d", conv.sess.ID(), s.runCount.Add(1)))
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}

	// Queue the prompt before the loop starts; the channel is buffered.
	run.input <- event.NewPrompt(body.Prompt)

	s.runs.Add(1)
	go func() {
		defer s.runs.Done()
		s.drive(conv, run)
	}()

	s.streamRun(w, r, conv, run, 1)
}

// drive runs the agent loop and publishes every event to the journal. It owns
// the run's lifetime, which is why it is started in its own goroutine.
func (s *Server) drive(conv *conversation, run *liveRun) {
	start := time.Now()
	var (
		firstToken time.Duration
		turns      int
		runErr     error
	)
	s.m.runsStarted.Add(1)
	s.m.runsActive.Add(1)

	defer func() {
		s.m.runsActive.Add(-1)
		s.m.runDuration.observe(time.Since(start).Seconds())
		if runErr != nil {
			s.m.runsFailed.Add(1)
		} else {
			s.m.runsCompleted.Add(1)
		}
		slog.Info("run finished",
			"run", run.id,
			"session", conv.sess.ID(),
			"turns", turns,
			"first_token_ms", firstToken.Milliseconds(),
			"duration_ms", time.Since(start).Milliseconds(),
			"err", runErr,
		)
	}()
	defer conv.finish(run)
	defer run.st.finish()

	ctx := session.NewContext(s.baseCtx, conv.sess)
	out, err := blades.NewRunner(s.agent).RunLive(ctx, run.input)
	if err != nil {
		runErr = err
		run.st.publish("error", map[string]any{"type": "error", "message": err.Error()})
		run.st.publish("done", map[string]any{"type": "done"})
		return
	}

	record := func(name string, payload any) {
		s.m.events.Add(1)
		run.st.publish(name, payload)
	}

	for e := range out {
		if name, payload := encodeEvent(e); name != "" {
			if _, ok := e.(event.TextDelta); ok && firstToken == 0 {
				firstToken = time.Since(start)
				s.m.firstToken.observe(firstToken.Seconds())
			}
			record(name, payload)
		}
		switch v := e.(type) {
		case event.TurnEnd:
			turns++
			conv.addUsage(v.Usage)
			s.m.tokensIn.Add(v.Usage.TotalInputTokens)
			s.m.tokensOut.Add(v.Usage.TotalOutputTokens)
		case event.Error:
			runErr = v.Err
		}
		switch e.(type) {
		case event.TurnEnd, event.Done:
			// The loop may still finish turns it already started (a tool wave),
			// but no new input is accepted after the first TurnEnd.
			conv.closeInput(run)
		}
		if _, done := e.(event.Done); done {
			return
		}
	}
}

// handleStream attaches to a running session from Last-Event-ID (exclusive) or
// ?from= (inclusive), replaying the journal and then following live events.
func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	conv, ok := s.peek(r.PathValue("id"))
	if !ok {
		writeJSON(w, http.StatusConflict, map[string]string{"error": ErrNoActiveRun.Error()})
		return
	}
	defer s.release(conv)

	run := conv.current()
	if run == nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": ErrNoActiveRun.Error()})
		return
	}

	from := resumeFrom(r)
	if from > 1 {
		s.m.resumes.Add(1)
	}
	s.streamRun(w, r, conv, run, from)
}

// resumeFrom turns Last-Event-ID into the first sequence number to send.
func resumeFrom(r *http.Request) int64 {
	if v := strings.TrimSpace(r.Header.Get("Last-Event-ID")); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n >= 0 {
			return n + 1
		}
	}
	if v := strings.TrimSpace(r.URL.Query().Get("from")); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n >= 0 {
			return n
		}
	}
	return 1
}

// streamRun writes SSE frames: the meta frame, the replay, then live events with
// heartbeats in between. It returns when the run finishes, the client leaves, or
// the write fails — in every case the run itself keeps going.
func (s *Server) streamRun(w http.ResponseWriter, r *http.Request, conv *conversation, run *liveRun, from int64) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "streaming is not supported"})
		return
	}

	replay, live, gap, cancel := run.st.subscribe(from)
	defer cancel()

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no") // nginx: don't buffer the stream
	w.WriteHeader(http.StatusOK)

	meta, _ := json.Marshal(map[string]any{
		"type":    "meta",
		"session": conv.sess.ID(),
		"run":     run.id,
		"from":    from,
		"head":    run.st.head(),
		"gap":     gap,
	})
	if !writeFrame(w, flusher, frame{name: "meta", data: meta}) {
		return
	}

	for _, f := range replay {
		if !writeFrame(w, flusher, f) {
			return
		}
		if f.name == "done" {
			return
		}
	}

	var tick <-chan time.Time
	if s.heartbeat > 0 {
		t := time.NewTicker(s.heartbeat)
		defer t.Stop()
		tick = t.C
	}

	for {
		select {
		case f, ok := <-live:
			if !ok {
				return
			}
			if !writeFrame(w, flusher, f) {
				return
			}
			if f.name == "done" {
				return
			}
		case <-tick:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

// writeFrame writes one SSE frame and flushes it.
func writeFrame(w io.Writer, f http.Flusher, fr frame) bool {
	var b strings.Builder
	if fr.seq > 0 {
		fmt.Fprintf(&b, "id: %d\n", fr.seq)
	}
	fmt.Fprintf(&b, "event: %s\n", fr.name)
	fmt.Fprintf(&b, "data: %s\n\n", fr.data)
	if _, err := io.WriteString(w, b.String()); err != nil {
		return false
	}
	f.Flush()
	return true
}

// usageStateKey is where cumulative token usage lives in session state, so it
// survives restarts together with the messages.
const usageStateKey = "usage"

// usageTotals is the persisted shape of cumulative token usage.
type usageTotals struct {
	Input  int64 `json:"input"`
	Output int64 `json:"output"`
}

// addUsage folds a turn's token usage into the session state.
func (c *conversation) addUsage(u model.Usage) {
	if u.TotalInputTokens == 0 && u.TotalOutputTokens == 0 {
		return
	}
	in, out := usageFromState(c.sess.State())
	c.sess.SetState(usageStateKey, usageTotals{
		Input:  in + u.TotalInputTokens,
		Output: out + u.TotalOutputTokens,
	})
}

// usageFromState reads cumulative usage back. Both shapes are needed: the live
// value is the struct we wrote, while a replayed log produces map[string]any
// with float64 leaves.
func usageFromState(state map[string]any) (in, out int64) {
	switch v := state[usageStateKey].(type) {
	case usageTotals:
		return v.Input, v.Output
	case *usageTotals:
		return v.Input, v.Output
	case map[string]any:
		return toInt64(v["input"]), toInt64(v["output"])
	case map[string]int64:
		return v["input"], v["output"]
	default:
		return 0, 0
	}
}

func toInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	default:
		return 0
	}
}

// handleMetrics exposes the counters in Prometheus text format.
func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	sessions := len(s.convs)
	s.mu.Unlock()

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.m.write(w,
		func() int { return sessions },
		func() int { return int(s.m.runsActive.Load()) },
	)
}

// handleSteer queues a steering message into the running loop.
func (s *Server) handleSteer(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Text string `json:"text"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	if body.Text == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "text is required"})
		return
	}

	conv, ok := s.peek(r.PathValue("id"))
	if !ok {
		s.m.steerRejected.Add(1)
		writeJSON(w, http.StatusConflict, map[string]string{"error": ErrNoActiveRun.Error()})
		return
	}
	defer s.release(conv)

	if err := conv.send(event.NewSteer(body.Text)); err != nil {
		s.m.steerRejected.Add(1)
		writeJSON(w, statusForSendError(err), map[string]string{"error": err.Error()})
		return
	}
	s.m.steerQueued.Add(1)
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "queued"})
}

func (s *Server) handleAbort(w http.ResponseWriter, r *http.Request) {
	conv, ok := s.peek(r.PathValue("id"))
	if !ok {
		writeJSON(w, http.StatusConflict, map[string]string{"error": ErrNoActiveRun.Error()})
		return
	}
	defer s.release(conv)

	if err := conv.send(event.Abort{Reason: "client request"}); err != nil {
		writeJSON(w, statusForSendError(err), map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "aborting"})
}

// handleMessages returns a readable history view, replaying the log on first
// read so a client can resume a conversation right after a restart. Content
// parts are summarized as text on purpose: the wire format keeps no part kind,
// so returning the raw slice would produce objects a client cannot interpret.
func (s *Server) handleMessages(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	conv, ok := s.peek(id)
	if !ok {
		// Only replay an existing log: opening an unknown id would create a file.
		exists, err := s.store.Exists(id)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if !exists {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown session"})
			return
		}
		if conv, err = s.acquire(id); err != nil {
			writeJSON(w, statusForAcquireError(err), map[string]string{"error": err.Error()})
			return
		}
	}
	defer s.release(conv)

	msgs, err := conv.sess.Messages(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	type messageView struct {
		Role  string `json:"role"`
		Text  string `json:"text"`
		Parts int    `json:"parts"`
	}
	views := make([]messageView, 0, len(msgs))
	for _, m := range msgs {
		views = append(views, messageView{
			Role:  string(m.Role),
			Text:  content.TextFromParts(m.Parts),
			Parts: len(m.Parts),
		})
	}

	run := conv.current()
	in, out := usageFromState(conv.sess.State())
	writeJSON(w, http.StatusOK, map[string]any{
		"session":  conv.sess.ID(),
		"messages": views,
		"running":  run != nil,
		"usage":    map[string]int64{"input": in, "output": out, "total": in + out},
	})
}

func statusForAcquireError(err error) int {
	switch {
	case errors.Is(err, ErrShuttingDown):
		return http.StatusServiceUnavailable
	default:
		return http.StatusBadRequest
	}
}

func statusForSendError(err error) int {
	switch {
	case errors.Is(err, ErrNoActiveRun):
		return http.StatusConflict
	case errors.Is(err, ErrBackpressure):
		return http.StatusTooManyRequests
	default:
		return http.StatusInternalServerError
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
