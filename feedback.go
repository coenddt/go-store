package gostore

import (
	"context"
	"encoding/json"
	"log"
)

// EmitFeedback sends a structured event to the optional aggregate sink. The
// event is copied through JSON so asynchronous adapters cannot observe later
// mutation of maps owned by the caller. Without a sink it logs.
func (s *Store) EmitFeedback(ctx context.Context, event map[string]any) {
	if len(event) == 0 {
		return
	}
	copied := cloneFeedbackEvent(event)
	if sink, ok := feedbackSinkFrom(ctx); ok {
		sink(ctx, copied)
		return
	}
	if s != nil && s.FeedbackSink != nil {
		s.FeedbackSink(ctx, copied)
		return
	}
	log.Printf("store feedback code=%v type=%v layer=%v message=%v", copied["code"], copied["type"], copied["layer"], copied["message"])
}

// CloneFeedbackEvent returns a JSON-detached copy suitable for audit trails.
func CloneFeedbackEvent(event map[string]any) map[string]any {
	return cloneFeedbackEvent(event)
}

func cloneFeedbackEvent(event map[string]any) map[string]any {
	data, err := json.Marshal(event)
	if err != nil {
		out := make(map[string]any, len(event))
		for key, value := range event {
			out[key] = value
		}
		return out
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		out = make(map[string]any, len(event))
		for key, value := range event {
			out[key] = value
		}
	}
	return out
}

func structFeedback(event any) map[string]any {
	data, err := json.Marshal(event)
	if err != nil {
		return map[string]any{"type": "feedback_encode_failed", "code": "feedbackEncodeFailed", "message": err.Error()}
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		return map[string]any{"type": "feedback_encode_failed", "code": "feedbackEncodeFailed", "message": err.Error()}
	}
	return out
}

func (s *Store) emitStructured(ctx context.Context, event any) {
	s.EmitFeedback(ctx, structFeedback(event))
}
