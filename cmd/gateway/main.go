// Command gateway serves a Blades agent over HTTP + SSE with restart-safe
// sessions.
//
//	BLADES_MOCK=1 go run ./cmd/gateway          # offline echo provider, no API key
//	BLADES_API_KEY=sk-xxx BLADES_BASE_URL=https://api.deepseek.com/v1 \\
//	  BLADES_MODEL=deepseek-chat go run ./cmd/gateway
//
// Then:
//
//	curl -N -X POST localhost:8080/v1/sessions/demo/chat \
//	  -H 'Content-Type: application/json' -d '{"prompt":"你好"}'
//	curl -X POST localhost:8080/v1/sessions/demo/steer -d '{"text":"用英文回答"}'
//	curl -X POST localhost:8080/v1/sessions/demo/abort
//	curl localhost:8080/v1/sessions/demo/messages
package main

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"blades-lab/internal/gateway"

	"github.com/go-kratos/blades"
	"github.com/go-kratos/blades/content"
	"github.com/go-kratos/blades/contrib/openai"
	"github.com/go-kratos/blades/contrib/session/jsonl"
	"github.com/go-kratos/blades/model"
	"github.com/go-kratos/blades/tests/dummyprovider"
	"github.com/go-kratos/blades/tests/testtools"
	"github.com/go-kratos/blades/tools"
)

func main() {
	addr := envOr("BLADES_ADDR", ":8080")
	sessionDir := envOr("BLADES_SESSION_DIR", "./sessions")

	var provider model.Provider
	var agentTools []tools.Tool
	switch os.Getenv("BLADES_MOCK") {
	case "1":
		provider = &echoProvider{delay: mockDelay()}
		log.Println("mock provider enabled: no API key required")
	case "tool":
		provider = &toolMockProvider{}
		agentTools = append(agentTools, testtools.NewCalculateTool())
		log.Println("tool mock enabled: every request runs one calculate tool wave")
	default:
		key := os.Getenv("BLADES_API_KEY")
		if key == "" {
			log.Fatal("BLADES_API_KEY is required (set BLADES_MOCK=1 to run offline)")
		}
		provider = openai.NewChat(envOr("BLADES_MODEL", "deepseek-chat"),
			openai.WithAPIKey(key),
			openai.WithBaseURL(os.Getenv("BLADES_BASE_URL")),
		)
	}

	agent, err := blades.NewAgent("assistant",
		blades.WithModel(provider),
		blades.WithDescription("blades gateway assistant"),
		blades.WithInstruction("你是一个简洁、准确的中文助手。"),
		blades.WithTools(agentTools...),
	)
	if err != nil {
		log.Fatalf("new agent: %v", err)
	}

	store, err := jsonl.NewStore(sessionDir)
	if err != nil {
		log.Fatalf("open session store: %v", err)
	}

	gw := gateway.New(agent, store)
	srv := &http.Server{
		Addr:              addr,
		Handler:           gw.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		// WriteTimeout is intentionally unset: SSE responses stay open for the
		// whole interaction.
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("listening on %s (sessions: %s)", addr, sessionDir)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("shutdown: %v", err)
	}
	if err := gw.Close(); err != nil {
		log.Printf("close sessions: %v", err)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// mockDelay is the per-chunk pause of the echo provider. It exists so the
// streaming (and therefore /steer) window is easy to observe by hand.
func mockDelay() time.Duration {
	ms, err := strconv.Atoi(os.Getenv("BLADES_MOCK_DELAY_MS"))
	if err != nil || ms < 0 {
		return 20 * time.Millisecond
	}
	return time.Duration(ms) * time.Millisecond
}

// echoProvider is an offline stand-in for a real model: it answers with the last
// user message, streamed in small chunks so SSE output is visible.
type echoProvider struct {
	delay time.Duration
}

func (*echoProvider) Name() string { return "echo" }

func (*echoProvider) Generate(ctx context.Context, req *model.Request) (*model.Response, error) {
	return &model.Response{
		Message:    &model.Message{Role: model.RoleAssistant, Parts: []content.Part{content.Text{Text: echoReply(req)}}},
		StopReason: model.StopEnd,
	}, nil
}

func (p *echoProvider) Stream(ctx context.Context, req *model.Request) iter.Seq2[*model.Chunk, error] {
	return func(yield func(*model.Chunk, error) bool) {
		runes := []rune(echoReply(req))
		const chunkSize = 4
		for i := 0; i < len(runes); i += chunkSize {
			end := i + chunkSize
			if end > len(runes) {
				end = len(runes)
			}
			if !yield(&model.Chunk{Parts: []content.Part{content.Text{Text: string(runes[i:end])}}}, nil) {
				return
			}
			select {
			case <-ctx.Done():
				yield(nil, ctx.Err())
				return
			case <-time.After(p.delay):
			}
		}
		yield(&model.Chunk{StopReason: model.StopEnd}, nil)
	}
}

func echoReply(req *model.Request) string {
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if req.Messages[i].Role == model.RoleUser {
			return "(mock) 收到：" + content.TextFromParts(req.Messages[i].Parts)
		}
	}
	return "(mock) 你好"
}

// toolMockProvider alternates between "call the calculate tool" and "summarize
// the result", so every request exercises one full tool wave: ToolStart ->
// ToolEnd -> AssistantMessageEnd -> TurnEnd. Deterministic and offline, which is
// what makes the SSE wire format easy to eyeball.
type toolMockProvider struct {
	mu    sync.Mutex
	calls int
}

func (p *toolMockProvider) Name() string { return "tool-mock" }

func (p *toolMockProvider) next() *model.Response {
	p.mu.Lock()
	p.calls++
	call := p.calls
	p.mu.Unlock()

	if call%2 == 1 {
		return dummyprovider.ToolUseResponse("call-"+strconv.Itoa(call), "calculate",
			json.RawMessage(`{"expression":"1+1"}`))
	}
	return dummyprovider.TextResponse("1+1=2，是 calculate 工具算出来的。")
}

func (p *toolMockProvider) Generate(_ context.Context, _ *model.Request) (*model.Response, error) {
	return p.next(), nil
}

func (p *toolMockProvider) Stream(_ context.Context, _ *model.Request) iter.Seq2[*model.Chunk, error] {
	return func(yield func(*model.Chunk, error) bool) {
		for _, chunk := range dummyprovider.ChunksFromResponse(p.next()) {
			if !yield(chunk, nil) {
				return
			}
		}
	}
}
