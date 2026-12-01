// 离线 demo：不调用任何真实模型，用 dummyprovider 预置响应，
// 观察一次完整的「模型调用 -> 工具波次 -> 再调用模型 -> TurnEnd」事件流。
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/go-kratos/blades"
	"github.com/go-kratos/blades/event"
	"github.com/go-kratos/blades/hook"
	"github.com/go-kratos/blades/tests/dummyprovider"
	"github.com/go-kratos/blades/tests/testtools"
)

// logHook 观察 hook 生命周期与 Agent Loop 的调用顺序。
type logHook struct{ hook.Noop }

func (logHook) BeforeTurn(ctx context.Context, t *hook.Turn) error {
	fmt.Printf("[hook] BeforeTurn #%d\n", t.Turn)
	return nil
}

func main() {
	// 1) 预置两条模型响应：先要求调用 calculate，再给出最终文本。
	provider := dummyprovider.New(
		dummyprovider.ToolUseResponse("call-1", "calculate",
			[]byte(`{"expression":"1+1"}`)),
		dummyprovider.TextResponse("结果是 2。"),
	)

	agent, err := blades.NewAgent(
		"calculator",
		blades.WithModel(provider),
		blades.WithInstruction("你是一个计算助手。"),
		blades.WithTools(testtools.NewCalculateTool()),
		blades.WithHooks(logHook{}),
	)
	if err != nil {
		log.Fatal(err)
	}

	out, err := blades.NewRunner(agent).RunStream(context.Background(), event.NewPrompt("1+1 等于几？"))
	if err != nil {
		log.Fatal(err)
	}

	for e := range out {
		switch v := e.(type) {
		case event.TextDelta:
			fmt.Printf("[stream] %q\n", v.Text)
		case event.ToolStart:
			fmt.Printf("[tool] start %s input=%s\n", v.Name, v.Input)
		case event.ToolEnd:
			fmt.Printf("[tool] end   %s error=%v\n", v.Name, v.IsError)
		case event.AssistantMessageEnd:
			fmt.Printf("[assistant] one model call done, stop=%v\n", v.StopReason)
		case event.TurnEnd:
			fmt.Printf("[turn] ended, text=%q\n", v.Text())
		case event.Error:
			log.Fatal(v.Err)
		case event.Done:
			fmt.Println("[done]")
		}
	}
}
