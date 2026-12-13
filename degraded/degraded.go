// Package degraded keeps the standalone request/event API compatible. The
// context bucket lives in go-store so query execution, vector hooks and HTTP
// adapters observe the same request state without an import cycle.
package degraded

import (
	"context"
	"log"
	"sync"

	gostore "github.com/coenddt/go-store"
)

// Event is one explicit fallback/degradation fact.
type Event map[string]any

// Status is an immutable snapshot of the request bucket.
type Status struct {
	Degraded bool    `json:"degraded"`
	Events   []Event `json:"events"`
}

// Sink receives events when no Store recorder is installed.
var Sink = func(event Event) {
	log.Printf("degraded event: %v", map[string]any(event))
}

var (
	recorderMu sync.RWMutex
	recorder   gostore.DegradedRecorder
)

// SetRecorder bridges events to the owning Store's aggregate feedback sink.
// Nil restores the standalone Sink.
func SetRecorder(target gostore.DegradedRecorder) {
	recorderMu.Lock()
	recorder = target
	recorderMu.Unlock()
}

// WithRequest installs a fresh request-local bucket and runs fn.
func WithRequest(ctx context.Context, fn func(context.Context) error) (Status, error) {
	runCtx, _, err := gostore.RunDegradedScope(ctx, fn)
	return StatusOf(runCtx), err
}

// Record appends to the current request bucket and forwards exactly once.
func Record(ctx context.Context, event Event) {
	if len(event) == 0 {
		return
	}
	recorderMu.RLock()
	target := recorder
	recorderMu.RUnlock()
	if target != nil {
		target.MarkDegraded(ctx, map[string]any(event))
		return
	}
	gostore.RecordDegraded(ctx, map[string]any(event))
	if Sink != nil {
		Sink(cloneEvent(event))
	}
}

// StatusOf returns a snapshot for ctx.
func StatusOf(ctx context.Context) Status {
	events := gostore.DegradedEvents(ctx)
	out := Status{Degraded: len(events) > 0, Events: make([]Event, 0, len(events))}
	for _, event := range events {
		out.Events = append(out.Events, Event(event))
	}
	return out
}

// EmitPlan records core plan.degraded entries. Missing type uses fallbackType.
func EmitPlan(ctx context.Context, plan map[string]any, fallbackType string) {
	if plan == nil {
		return
	}
	items, _ := plan["degraded"].([]any)
	for _, raw := range items {
		event, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		copyEvent := cloneEvent(Event(event))
		if _, exists := copyEvent["type"]; !exists {
			copyEvent["type"] = fallbackType
		}
		Record(ctx, copyEvent)
	}
}

func cloneEvent(event Event) Event {
	out := make(Event, len(event))
	for key, value := range event {
		out[key] = value
	}
	return out
}
