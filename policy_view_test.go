package gostore

import (
	"context"
	"testing"
)

func TestText2QueryPolicyViewRequiresContextWithoutChangingBase(t *testing.T) {
	s := freshStore(t)
	if err := s.Register(map[string]any{"name": "User", "fields": map[string]any{"name": "string"}}); err != nil {
		t.Fatal(err)
	}
	view, err := s.WithPolicy(map[string]any{"profile": "text2query"})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	if _, err := view.Query(context.Background(), "User{_id}", nil, nil); err == nil {
		t.Fatal("text2query must reject nil context")
	}
	if _, err := view.Query(context.Background(), "User{_id}", nil, &Context{Internal: true}); err != nil {
		t.Fatalf("internal context should pass profile context gate: %v", err)
	}
	if _, err := s.Query(context.Background(), "User{_id}", nil, nil); err != nil {
		t.Fatalf("base profile must remain standard: %v", err)
	}
	if err := view.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ListSchemas(); err != nil {
		t.Fatalf("view close must not close base registry: %v", err)
	}
}

func TestText2QueryPipelineRejectionEmitsProfileEvent(t *testing.T) {
	s := freshStore(t)
	defn := map[string]any{"name": "User", "fields": map[string]any{"name": "string", "tags": map[string]any{"type": "array"}}}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	var events []ProfileEvent
	s.ProfileFeedback = func(event ProfileEvent) { events = append(events, event) }
	view, err := s.WithPolicy(map[string]any{"profile": "text2query"})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	_, err = view.Query(context.Background(), "User($condition:@c0){_id}", map[string]any{
		"c0": map[string]any{"tags": "python"},
	}, &Context{Internal: true})
	violation, ok := AsProfileViolation(err)
	if !ok || violation.Profile != "text2query" {
		t.Fatalf("err=%T %v", err, err)
	}
	if len(events) != 1 || events[0].Code != "profileBlocked" || events[0].Feature != "U1 数组字段条件" || events[0].Layer != "core" {
		t.Fatalf("events=%+v", events)
	}
}

func TestWithPolicyRejectsUnknownOverride(t *testing.T) {
	s := freshStore(t)
	if _, err := s.WithPolicy(map[string]any{"unknown": true}); err == nil {
		t.Fatal("unknown policy key must fail explicitly")
	}
}
