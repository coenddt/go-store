package degraded

import (
	"context"
	"errors"
	"testing"
)

func TestRequestScopeSnapshotAndSink(t *testing.T) {
	var emitted []Event
	old := Sink
	Sink = func(event Event) { emitted = append(emitted, event) }
	defer func() { Sink = old }()
	ctx := context.Background()
	if StatusOf(ctx).Degraded {
		t.Fatal("without scope must not be degraded")
	}
	wantErr := errors.New("stop")
	status, err := WithRequest(ctx, func(runCtx context.Context) error {
		Record(runCtx, Event{"code": "a", "message": "first"})
		Record(runCtx, nil)
		if !StatusOf(runCtx).Degraded {
			t.Fatal("event must be visible before response flush")
		}
		return wantErr
	})
	if !errors.Is(err, wantErr) || !status.Degraded || len(status.Events) != 1 {
		t.Fatalf("status=%+v err=%v", status, err)
	}
	if len(emitted) != 1 {
		t.Fatalf("sink events=%d", len(emitted))
	}
	status.Events[0]["code"] = "mutated"
	if emitted[0]["code"] != "a" {
		t.Fatal("sink event aliases request event")
	}
}

func TestEmitPlanUsesFallbackTypeAndSkipsInvalidItems(t *testing.T) {
	old := Sink
	Sink = func(Event) {}
	defer func() { Sink = old }()
	status, _ := WithRequest(context.Background(), func(ctx context.Context) error {
		EmitPlan(ctx, map[string]any{"degraded": []any{
			map[string]any{"code": "x"}, "invalid", map[string]any{"type": "custom"},
		}}, "fallback")
		EmitPlan(ctx, nil, "fallback")
		return nil
	})
	if len(status.Events) != 2 || status.Events[0]["type"] != "fallback" || status.Events[1]["type"] != "custom" {
		t.Fatalf("events=%+v", status.Events)
	}
}
