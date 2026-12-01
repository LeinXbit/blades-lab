package gateway

import (
	"github.com/go-kratos/blades/content"
	"github.com/go-kratos/blades/event"
)

// encodeEvent maps an output event to (SSE event name, JSON payload). An empty
// name means the event has no wire representation and is skipped.
//
// The payload repeats the type so a curl session stays readable, but EventSource
// clients should dispatch on the event name.
func encodeEvent(e event.Output) (string, any) {
	switch v := e.(type) {
	case event.TextDelta:
		return "delta", map[string]any{"type": "delta", "text": v.Text}
	case event.ThinkingDelta:
		return "thinking", map[string]any{"type": "thinking", "text": v.Text}
	case event.ToolStart:
		return "tool_start", map[string]any{
			"type":  "tool_start",
			"id":    v.ID,
			"name":  v.Name,
			"input": v.Input,
		}
	case event.ToolDelta:
		return "tool_delta", map[string]any{
			"type": "tool_delta",
			"id":   v.ID,
			"data": string(v.Data),
		}
	case event.ToolEnd:
		return "tool_end", map[string]any{
			"type":     "tool_end",
			"id":       v.ID,
			"name":     v.Name,
			"is_error": v.IsError,
			"text":     content.TextFromParts(v.Parts),
		}
	case event.AssistantMessageEnd:
		return "assistant_end", map[string]any{
			"type":        "assistant_end",
			"stop_reason": v.StopReason,
			"usage":       v.Usage,
		}
	case event.TurnEnd:
		return "turn_end", map[string]any{
			"type":        "turn_end",
			"stop_reason": v.StopReason,
			"usage":       v.Usage,
		}
	case event.Error:
		return "error", map[string]any{"type": "error", "message": v.Err.Error()}
	case event.Done:
		return "done", map[string]any{"type": "done"}
	default:
		return "", nil
	}
}
