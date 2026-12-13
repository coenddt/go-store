package cachestatus

import (
	"context"
	"errors"
	"testing"
)

func TestResolveDefaultsValidAndFallbackEvents(t *testing.T) {
	var events []Event
	old := Feedback
	Feedback = func(event Event) { events = append(events, event) }
	defer func() { Feedback = old }()
	ctx := context.Background()
	if status, event := Resolve(ctx, nil); status != BYPASS || event != nil {
		t.Fatalf("nil provider = %s, %+v", status, event)
	}
	if status, _ := Resolve(ctx, func(context.Context) (Status, error) { return HIT, nil }); status != HIT {
		t.Fatalf("HIT not preserved: %s", status)
	}
	if status, event := Resolve(ctx, func(context.Context) (Status, error) { return "", errors.New("boom") }); status != BYPASS || event.Code != "cacheStatusFailed" {
		t.Fatalf("error fallback = %s, %+v", status, event)
	}
	if status, event := Resolve(ctx, func(context.Context) (Status, error) { return "MAYBE", nil }); status != BYPASS || event.Code != "cacheStatusInvalid" {
		t.Fatalf("invalid fallback = %s, %+v", status, event)
	}
	if len(events) != 2 {
		t.Fatalf("events=%+v", events)
	}
}
