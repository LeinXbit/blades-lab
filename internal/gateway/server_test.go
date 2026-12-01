package gateway

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kratos/blades"
	"github.com/go-kratos/blades/content"
	"github.com/go-kratos/blades/contrib/session/jsonl"
	"github.com/go-kratos/blades/model"
	"github.com/go-kratos/blades/tests/dummyprovider"
	"github.com/go-kratos/blades/tests/testtools"
	"github.com/go-kratos/blades/tools"
)

// scriptedProvider records every request it sees and streams a fixed reply. When
// hold is non-nil the stream blocks after its first chunk until hold is closed,
// which lets a test act on a live run.
type scriptedProvider struct {
	reply string
	usage *model.Usage

	mu   sync.Mutex
	reqs []*model.Request
	hold chan struct{}
}

func newScripted(reply string) *scriptedProvider {
	return &scriptedProvider{reply: reply}
}

func (p *scriptedProvider) Name() string { return "scripted" }

func (p *scriptedProvider) setHold(ch chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.hold = ch
}

func (p *scriptedProvider) record(req *model.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	clone := *req
	clone.Messages = append([]*model.Message(nil), req.Messages...)
	p.reqs = append(p.reqs, &clone)
}

func (p *scriptedProvider) requests() []*model.Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]*model.Request(nil), p.reqs...)
}

func (p *scriptedProvider) response() *model.Response {
	resp := &model.Response{
		Message: &model.Message{
			Role:  model.RoleAssistant,
			Parts: []content.Part{content.Text{Text: p.reply}},
		},
		StopReason: model.StopEnd,
	}
	if p.usage != nil {
		resp.Usage = *p.usage
	}
	return resp
}

func (p *scriptedProvider) Generate(_ context.Context, req *model.Request) (*model.Response, error) {
	p.record(req)
	return p.response(), nil
}

func (p *scriptedProvider) Stream(ctx context.Context, req *model.Request) iter.Seq2[*model.Chunk, error] {
	return func(yield func(*model.Chunk, error) bool) {
		p.record(req)

		p.mu.Lock()
		hold := p.hold
		p.mu.Unlock()

		if !yield(&model.Chunk{Parts: []content.Part{content.Text{Text: p.reply}}}, nil) {
			return
		}
		if hold != nil {
			select {
			case <-hold:
			case <-ctx.Done():
				yield(nil, ctx.Err())
				return
			}
		}
		last := &model.Chunk{StopReason: model.StopEnd}
		if p.usage != nil {
			usage := *p.usage
			last.Usage = &usage
		}
		yield(last, nil)
	}
}

type testServer struct {
	*httptest.Server
	gw  *Server
	dir string
}

func startServer(t *testing.T, provider model.Provider, dir string, agentTools ...tools.Tool) *testServer {
	t.Helper()
	return startServerOpts(t, provider, dir, nil, agentTools...)
}

func startServerOpts(t *testing.T, provider model.Provider, dir string, opts []Option, agentTools ...tools.Tool) *testServer {
	t.Helper()

	agent, err := blades.NewAgent("test",
		blades.WithModel(provider),
		blades.WithInstruction("be brief"),
		blades.WithTools(agentTools...),
	)
	if err != nil {
		t.Fatalf("new agent: %v", err)
	}
	store, err := jsonl.NewStore(dir)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	gw := New(agent, store, opts...)
	ts := httptest.NewServer(gw.Handler())
	return &testServer{Server: ts, gw: gw, dir: dir}
}

func (ts *testServer) close(t *testing.T) {
	t.Helper()
	ts.Server.Close()
	if err := ts.gw.Close(); err != nil {
		t.Fatalf("close server: %v", err)
	}
}

func (ts *testServer) post(t *testing.T, path, body string) (int, string) {
	t.Helper()
	resp, err := http.Post(ts.URL+path, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return resp.StatusCode, string(data)
}

func (ts *testServer) chat(t *testing.T, id, prompt string) (int, string) {
	t.Helper()
	return ts.post(t, "/v1/sessions/"+id+"/chat", fmt.Sprintf(`{"prompt":%q}`, prompt))
}

func (ts *testServer) get(t *testing.T, path string) (int, string) {
	t.Helper()
	resp, err := http.Get(ts.URL + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return resp.StatusCode, string(data)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func joinText(msgs []*model.Message) string {
	var b strings.Builder
	for _, m := range msgs {
		b.WriteString(content.TextFromParts(m.Parts))
		b.WriteString("\n")
	}
	return b.String()
}

func TestChatStreamsSSEAndPersists(t *testing.T) {
	ts := startServer(t, newScripted("hello there"), t.TempDir())
	defer ts.close(t)

	status, body := ts.chat(t, "demo", "hi")
	if status != http.StatusOK {
		t.Fatalf("chat status = %d, body = %s", status, body)
	}
	for _, want := range []string{`"type":"delta"`, `"type":"turn_end"`, `"type":"done"`, "hello there"} {
		if !strings.Contains(body, want) {
			t.Errorf("stream missing %q:\n%s", want, body)
		}
	}

	status, body = ts.get(t, "/v1/sessions/demo/messages")
	if status != http.StatusOK {
		t.Fatalf("messages status = %d, body = %s", status, body)
	}
	if !strings.Contains(body, `"role":"user"`) || !strings.Contains(body, `"role":"assistant"`) {
		t.Fatalf("history missing roles: %s", body)
	}
	if !strings.Contains(body, "hello there") {
		t.Fatalf("history missing assistant text: %s", body)
	}
}

// TestRestartReplaysHistory is the point of the JSONL store: a new process on the
// same directory must continue the conversation, not start over.
func TestRestartReplaysHistory(t *testing.T) {
	dir := t.TempDir()

	first := newScripted("first answer")
	srv1 := startServer(t, first, dir)
	if status, body := srv1.chat(t, "demo", "第一句"); status != http.StatusOK {
		t.Fatalf("chat 1 status = %d, body = %s", status, body)
	}
	srv1.close(t)

	// A fresh process: new provider, new store, same directory.
	second := newScripted("second answer")
	srv2 := startServer(t, second, dir)
	defer srv2.close(t)

	if status, body := srv2.chat(t, "demo", "第二句"); status != http.StatusOK {
		t.Fatalf("chat 2 status = %d, body = %s", status, body)
	}

	reqs := second.requests()
	if len(reqs) == 0 {
		t.Fatal("provider was never called")
	}
	history := joinText(reqs[0].Messages)
	for _, want := range []string{"第一句", "first answer", "第二句"} {
		if !strings.Contains(history, want) {
			t.Errorf("replayed history missing %q:\n%s", want, history)
		}
	}
}

func TestMessagesReplayAfterRestart(t *testing.T) {
	dir := t.TempDir()

	srv1 := startServer(t, newScripted("answer"), dir)
	if status, body := srv1.chat(t, "demo", "hi"); status != http.StatusOK {
		t.Fatalf("chat status = %d, body = %s", status, body)
	}
	srv1.close(t)

	srv2 := startServer(t, newScripted("unused"), dir)
	defer srv2.close(t)

	status, body := srv2.get(t, "/v1/sessions/demo/messages")
	if status != http.StatusOK {
		t.Fatalf("messages status = %d, body = %s", status, body)
	}
	if !strings.Contains(body, "answer") {
		t.Fatalf("history not replayed: %s", body)
	}
}

func TestBusySessionAndControlEndpoints(t *testing.T) {
	provider := newScripted("ok")
	hold := make(chan struct{})
	provider.setHold(hold)
	ts := startServer(t, provider, t.TempDir())
	defer ts.close(t)

	done := make(chan struct{})
	go func() {
		defer close(done)
		if status, body := ts.chat(t, "demo", "slow"); status != http.StatusOK {
			t.Errorf("chat status = %d, body = %s", status, body)
		}
	}()
	waitFor(t, "first model call", func() bool { return len(provider.requests()) == 1 })

	if status, body := ts.chat(t, "demo", "again"); status != http.StatusConflict {
		t.Errorf("second chat status = %d, want 409, body = %s", status, body)
	}
	if status, body := ts.post(t, "/v1/sessions/demo/steer", `{"text":"faster"}`); status != http.StatusAccepted {
		t.Errorf("steer status = %d, want 202, body = %s", status, body)
	}

	close(hold)
	<-done

	// The steer starts a second turn, so the provider sees another request.
	waitFor(t, "steer turn", func() bool { return len(provider.requests()) >= 2 })

	if status, body := ts.post(t, "/v1/sessions/demo/steer", `{"text":"nobody listening"}`); status != http.StatusConflict {
		t.Errorf("idle steer status = %d, want 409, body = %s", status, body)
	}
	if status, body := ts.post(t, "/v1/sessions/demo/abort", `{}`); status != http.StatusConflict {
		t.Errorf("idle abort status = %d, want 409, body = %s", status, body)
	}
}

func TestSteerReachesNextTurn(t *testing.T) {
	provider := newScripted("ok")
	hold := make(chan struct{})
	provider.setHold(hold)
	ts := startServer(t, provider, t.TempDir())
	defer ts.close(t)

	done := make(chan struct{})
	go func() {
		defer close(done)
		if status, body := ts.chat(t, "demo", "start"); status != http.StatusOK {
			t.Errorf("chat status = %d, body = %s", status, body)
		}
	}()
	waitFor(t, "first model call", func() bool { return len(provider.requests()) == 1 })
	if status, body := ts.post(t, "/v1/sessions/demo/steer", `{"text":"改用英文回答"}`); status != http.StatusAccepted {
		t.Fatalf("steer status = %d, body = %s", status, body)
	}
	close(hold)
	<-done

	waitFor(t, "steer turn", func() bool { return len(provider.requests()) >= 2 })
	second := joinText(provider.requests()[1].Messages)
	if !strings.Contains(second, "改用英文回答") {
		t.Fatalf("steer text not visible to the second turn:\n%s", second)
	}
}

func TestBadRequests(t *testing.T) {
	ts := startServer(t, newScripted("ok"), t.TempDir())
	defer ts.close(t)

	if status, body := ts.post(t, "/v1/sessions/demo/chat", `{"prompt":""}`); status != http.StatusBadRequest {
		t.Errorf("empty prompt status = %d, want 400, body = %s", status, body)
	}
	if status, body := ts.post(t, "/v1/sessions/demo/chat", `not json`); status != http.StatusBadRequest {
		t.Errorf("bad json status = %d, want 400, body = %s", status, body)
	}
	if status, body := ts.get(t, "/v1/sessions/unknown/messages"); status != http.StatusNotFound {
		t.Errorf("unknown session status = %d, want 404, body = %s", status, body)
	}
	if status, body := ts.get(t, "/v1/sessions/bad%20id/messages"); status != http.StatusBadRequest {
		t.Errorf("invalid id status = %d, want 400, body = %s", status, body)
	}
	if status, body := ts.get(t, "/healthz"); status != http.StatusOK {
		t.Errorf("healthz status = %d, body = %s", status, body)
	}
}

// TestToolWaveOrdering pins the documented event order for a turn with tools:
// every ToolEnd first, then AssistantMessageEnd, then TurnEnd.
func TestToolWaveOrdering(t *testing.T) {
	provider := dummyprovider.New(
		dummyprovider.ToolUseResponse("call-1", "calculate", []byte(`{"expression":"1+1"}`)),
		dummyprovider.TextResponse("1+1=2"),
	)
	ts := startServer(t, provider, t.TempDir(), testtools.NewCalculateTool())
	defer ts.close(t)

	status, body := ts.chat(t, "tools", "1+1 等于几")
	if status != http.StatusOK {
		t.Fatalf("chat status = %d, body = %s", status, body)
	}

	start := strings.Index(body, `"type":"tool_start"`)
	end := strings.Index(body, `"type":"tool_end"`)
	assistant := strings.Index(body, `"type":"assistant_end"`)
	turn1 := strings.Index(body, `"type":"turn_end"`)
	if start < 0 || end < 0 || assistant < 0 || turn1 < 0 {
		t.Fatalf("missing tool-stage events:\n%s", body)
	}
	if !(start < end && end < assistant && assistant < turn1) {
		t.Fatalf("wrong event order (tool_start=%d tool_end=%d assistant_end=%d turn_end=%d):\n%s",
			start, end, assistant, turn1, body)
	}
	if !strings.Contains(body, `"name":"calculate"`) || !strings.Contains(body, `"text":"1+1 = 2"`) {
		t.Fatalf("tool payload missing:\n%s", body)
	}
	if n := strings.Count(body, `"type":"turn_end"`); n != 2 {
		t.Fatalf("turn_end count = %d, want 2 (tool wave + final answer):\n%s", n, body)
	}
	if !strings.HasSuffix(strings.TrimSpace(body), `"type":"done"}`) {
		t.Fatalf("stream does not end with done:\n%s", body)
	}
}

// --- SSE 协议与生命周期测试 ---

// sseFrame is one parsed Server-Sent Event.
type sseFrame struct {
	id    int64
	event string
	data  string
}

func readFrame(br *bufio.Reader) (sseFrame, error) {
	var f sseFrame
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return sseFrame{}, err
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case line == "":
			if f.event == "" {
				continue
			}
			return f, nil
		case strings.HasPrefix(line, ":"):
			// comment / heartbeat
		case strings.HasPrefix(line, "id:"):
			if n, err := strconv.ParseInt(strings.TrimSpace(line[3:]), 10, 64); err == nil {
				f.id = n
			}
		case strings.HasPrefix(line, "event:"):
			f.event = strings.TrimSpace(line[6:])
		case strings.HasPrefix(line, "data:"):
			f.data += strings.TrimSpace(line[5:])
		}
	}
}

// nextDataFrame skips the meta frame and returns the first real event.
func nextDataFrame(t *testing.T, br *bufio.Reader) sseFrame {
	t.Helper()
	for {
		f, err := readFrame(br)
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		if f.event != "meta" {
			return f
		}
	}
}

func (ts *testServer) openChat(t *testing.T, id, prompt string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/v1/sessions/"+id+"/chat",
		strings.NewReader(fmt.Sprintf(`{"prompt":%q}`, prompt)))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("chat: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		t.Fatalf("chat status = %d", resp.StatusCode)
	}
	return resp
}

func (ts *testServer) sessionCount() int {
	ts.gw.mu.Lock()
	defer ts.gw.mu.Unlock()
	return len(ts.gw.convs)
}

// TestFramesCarryIDsAndEventNames pins the wire protocol: meta first, then
// monotonically increasing ids, then done.
func TestFramesCarryIDsAndEventNames(t *testing.T) {
	ts := startServer(t, newScripted("hello"), t.TempDir())
	defer ts.close(t)

	resp := ts.openChat(t, "frames", "hi")
	defer resp.Body.Close()

	br := bufio.NewReader(resp.Body)
	meta, err := readFrame(br)
	if err != nil {
		t.Fatalf("read meta: %v", err)
	}
	if meta.event != "meta" || !strings.Contains(meta.data, `"session":"frames"`) {
		t.Fatalf("meta frame = %+v", meta)
	}

	var events []string
	var lastID int64
	for {
		f, err := readFrame(br)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read frame: %v", err)
		}
		if f.id != lastID+1 {
			t.Fatalf("id not monotonic: got %d after %d (event %s)", f.id, lastID, f.event)
		}
		lastID = f.id
		events = append(events, f.event)
		if f.event == "done" {
			break
		}
	}
	if len(events) == 0 || events[len(events)-1] != "done" {
		t.Fatalf("events = %v, want a trailing done", events)
	}
}

// TestStreamResumesFromLastEventID is the point of the journal: drop the
// connection mid-run and continue from the last id without a gap or a duplicate.
func TestStreamResumesFromLastEventID(t *testing.T) {
	provider := newScripted("abcdefghijklmnop")
	hold := make(chan struct{})
	provider.setHold(hold)
	ts := startServer(t, provider, t.TempDir())
	defer ts.close(t)

	resp := ts.openChat(t, "resume", "go")
	br := bufio.NewReader(resp.Body)
	first := nextDataFrame(t, br)
	if first.event != "delta" {
		t.Fatalf("first event = %s, want delta", first.event)
	}
	resp.Body.Close() // 模拟网络中断

	// 用 Last-Event-ID 重连：只补 first.id 之后的帧
	req, err := http.NewRequest(http.MethodGet, ts.URL+"/v1/sessions/resume/stream", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Last-Event-ID", strconv.FormatInt(first.id, 10))
	resumed, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	defer resumed.Body.Close()
	if resumed.StatusCode != http.StatusOK {
		t.Fatalf("resume status = %d", resumed.StatusCode)
	}

	br2 := bufio.NewReader(resumed.Body)
	meta, err := readFrame(br2)
	if err != nil {
		t.Fatalf("read meta: %v", err)
	}
	if !strings.Contains(meta.data, `"gap":false`) {
		t.Fatalf("unexpected gap in meta: %s", meta.data)
	}
	if want := fmt.Sprintf(`"from":%d`, first.id+1); !strings.Contains(meta.data, want) {
		t.Fatalf("meta from mismatch, want %s in %s", want, meta.data)
	}

	close(hold) // 放行，让 run 跑完

	var ids []int64
	var last string
	for {
		f, err := readFrame(br2)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read resumed frame: %v", err)
		}
		if f.event == "meta" {
			continue
		}
		ids = append(ids, f.id)
		last = f.event
		if f.event == "done" {
			break
		}
	}
	if len(ids) == 0 {
		t.Fatal("resume produced no frames")
	}
	if ids[0] <= first.id {
		t.Fatalf("resume replayed an already-seen frame: %d <= %d", ids[0], first.id)
	}
	if last != "done" {
		t.Fatalf("resumed stream ended with %q, want done", last)
	}
}

// TestClientDisconnectDoesNotCancelRun: the run belongs to the server, so
// dropping the connection must not lose the turn — and the session must be
// usable afterwards.
func TestClientDisconnectDoesNotCancelRun(t *testing.T) {
	provider := newScripted("still here")
	hold := make(chan struct{})
	provider.setHold(hold)
	ts := startServer(t, provider, t.TempDir())
	defer ts.close(t)

	resp := ts.openChat(t, "dc", "hi")
	br := bufio.NewReader(resp.Body)
	nextDataFrame(t, br)
	resp.Body.Close()
	close(hold)

	waitFor(t, "assistant reply persisted after disconnect", func() bool {
		_, body := ts.get(t, "/v1/sessions/dc/messages")
		return strings.Contains(body, "still here")
	})

	if status, body := ts.chat(t, "dc", "again"); status != http.StatusOK {
		t.Fatalf("session stuck after disconnect: status=%d body=%s", status, body)
	}
}

// TestIdleSessionsEvicted checks the janitor releases file handles and that the
// history survives the close/reopen cycle.
func TestIdleSessionsEvicted(t *testing.T) {
	ts := startServerOpts(t, newScripted("evicted me"), t.TempDir(), []Option{
		WithSessionTTL(80 * time.Millisecond),
		WithSweepInterval(20 * time.Millisecond),
	})
	defer ts.close(t)

	if status, body := ts.chat(t, "evict", "hi"); status != http.StatusOK {
		t.Fatalf("chat status = %d body = %s", status, body)
	}
	if n := ts.sessionCount(); n != 1 {
		t.Fatalf("sessions = %d, want 1", n)
	}

	waitFor(t, "idle session eviction", func() bool { return ts.sessionCount() == 0 })

	status, body := ts.get(t, "/v1/sessions/evict/messages")
	if status != http.StatusOK {
		t.Fatalf("messages after eviction status = %d body = %s", status, body)
	}
	if !strings.Contains(body, "evicted me") {
		t.Fatalf("history lost across eviction: %s", body)
	}
}

// TestCloseDrainsInFlightRun guards the shutdown ordering: cancel the run, wait
// for it, and only then close the session files.
func TestCloseDrainsInFlightRun(t *testing.T) {
	provider := newScripted("never delivered")
	hold := make(chan struct{})
	defer close(hold)
	provider.setHold(hold)
	ts := startServer(t, provider, t.TempDir())
	defer ts.Server.Close()

	resp := ts.openChat(t, "drain", "hi")
	br := bufio.NewReader(resp.Body)
	nextDataFrame(t, br)

	done := make(chan error, 1)
	go func() { done <- ts.gw.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("close: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close hung while a run was in flight")
	}
	resp.Body.Close()

	// 关闭后再来请求必须是 503（带着原因，而不是空连接）
	if status, body := ts.chat(t, "drain", "after close"); status != http.StatusServiceUnavailable {
		t.Fatalf("chat after close status = %d body = %s", status, body)
	}
}

// --- 指标与 token 统计 ---

func TestMetricsExposeRunCounters(t *testing.T) {
	ts := startServer(t, newScripted("hi"), t.TempDir())
	defer ts.close(t)

	if status, body := ts.chat(t, "m", "one"); status != http.StatusOK {
		t.Fatalf("chat status = %d body = %s", status, body)
	}

	status, body := ts.get(t, "/metrics")
	if status != http.StatusOK {
		t.Fatalf("metrics status = %d", status)
	}
	for _, want := range []string{
		"blades_runs_started_total 1",
		"blades_runs_completed_total 1",
		"blades_runs_failed_total 0",
		"blades_sse_events_total ",
		"blades_stream_resumes_total 0",
		"blades_steering_total{result=\"queued\"} 0",
		"blades_sessions_open 1",
		`blades_run_duration_seconds_bucket{le="+Inf"} 1`,
		`blades_first_token_seconds_bucket{le="+Inf"} 1`,
		"blades_runs_active 0",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q\n%s", want, body)
		}
	}
}

func TestUsageAccumulatesAcrossTurns(t *testing.T) {
	provider := newScripted("ok")
	provider.usage = &model.Usage{TotalInputTokens: 7, TotalOutputTokens: 3, TotalTokens: 10}
	ts := startServer(t, provider, t.TempDir())
	defer ts.close(t)

	for i := 0; i < 2; i++ {
		if status, body := ts.chat(t, "usage", "hi"); status != http.StatusOK {
			t.Fatalf("chat %d status = %d body = %s", i, status, body)
		}
	}

	status, body := ts.get(t, "/v1/sessions/usage/messages")
	if status != http.StatusOK {
		t.Fatalf("messages status = %d body = %s", status, body)
	}
	if !strings.Contains(body, `"usage":{"input":14,"output":6,"total":20}`) {
		t.Fatalf("usage not accumulated: %s", body)
	}
}
