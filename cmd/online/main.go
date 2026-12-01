// 在线 demo：接任意 OpenAI 兼容端点（DeepSeek / 通义 / Kimi / 本地 vLLM 皆可）。
// 运行前设置：
//
//	$env:BLADES_BASE_URL="https://api.deepseek.com/v1"
//	$env:BLADES_API_KEY="sk-xxx"
//	$env:BLADES_MODEL="deepseek-chat"
//	go run ./cmd/online
//
// 这个 demo 串起了四个扩展点：provider / tool / policy / hook。
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/go-kratos/blades"
	"github.com/go-kratos/blades/contrib/openai"
	"github.com/go-kratos/blades/event"
	"github.com/go-kratos/blades/hook"
	"github.com/go-kratos/blades/model"
	"github.com/go-kratos/blades/policy"
	"github.com/go-kratos/blades/tools"
	"github.com/google/jsonschema-go/jsonschema"
)

// wordCountTool 是一个自写工具：统计文本字符数。
type wordCountTool struct{}

func (wordCountTool) Spec() tools.ToolSpec {
	return tools.ToolSpec{
		Name:        "word_count",
		Description: "统计一段文本的字数（按 rune 计数）",
		InputSchema: &jsonschema.Schema{Type: "object"},
	}
}

func (wordCountTool) Handle(_ context.Context, input json.RawMessage) (*tools.Result, error) {
	var args struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(input, &args); err != nil {
		return nil, err
	}
	return tools.TextResult(fmt.Sprintf("%d", len([]rune(args.Text)))), nil
}

// timingHook 记录每次模型调用的耗时与 token 用量。
type timingHook struct {
	hook.Noop
	start time.Time
}

func (h *timingHook) BeforeModel(ctx context.Context, req *model.Request) error {
	h.start = time.Now()
	return nil
}

func (h *timingHook) AfterModel(ctx context.Context, req *model.Request, resp *model.Response, err error) error {
	if err != nil {
		return nil
	}
	fmt.Printf("\n[hook] 模型调用耗时 %s, usage=%+v\n", time.Since(h.start).Round(time.Millisecond), resp.Usage)
	return nil
}

func main() {
	baseURL := os.Getenv("BLADES_BASE_URL")
	apiKey := os.Getenv("BLADES_API_KEY")
	name := os.Getenv("BLADES_MODEL")
	if name == "" {
		name = "deepseek-chat"
	}

	provider := openai.NewChat(name,
		openai.WithAPIKey(apiKey),
		openai.WithBaseURL(baseURL),
	)

	// policy 只放行 word_count，其余工具一律拒绝。
	allowList := policy.Chain(policy.PolicyFunc(func(_ context.Context, req policy.ToolRequest) (policy.Decision, error) {
		if req.Tool.Spec().Name != "word_count" {
			return policy.Decision{Action: policy.Deny, Reason: "tool not in allowlist"}, nil
		}
		return policy.Decision{Action: policy.Allow}, nil
	}))

	agent, err := blades.NewAgent(
		"assistant",
		blades.WithModel(provider),
		blades.WithInstruction("你是简洁的中文助手，需要计数时调用 word_count 工具。"),
		blades.WithTools(wordCountTool{}),
		blades.WithPolicy(allowList),
		blades.WithHooks(&timingHook{}),
	)
	if err != nil {
		log.Fatal(err)
	}

	out, err := blades.NewRunner(agent).RunStream(
		context.Background(),
		event.NewPrompt("“事件驱动 agent 框架”这句话有几个字？"),
	)
	if err != nil {
		log.Fatal(err)
	}

	for e := range out {
		switch v := e.(type) {
		case event.TextDelta:
			fmt.Print(v.Text)
		case event.ToolStart:
			fmt.Printf("\n[tool] -> %s %s\n", v.Name, v.Input)
		case event.ToolEnd:
			fmt.Printf("[tool] <- %s error=%v\n", v.Name, v.IsError)
		case event.Error:
			log.Fatal(v.Err)
		}
	}
	fmt.Println()
}
