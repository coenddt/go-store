package workflow

import (
	"context"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func TestWorkflowFailureRollsBackStepsButPreservesFailedAudit(t *testing.T) {
	var events []Event
	runner := newTestRunner(t, Options{Feedback: func(event Event) { events = append(events, event) }})
	defn := map[string]any{"name": "atomicFail", "steps": []any{
		map[string]any{"op": "mutation", "model": "User", "data": map[string]any{"name": "must-rollback"}},
		map[string]any{"op": "fail", "message": "abort all"},
	}}
	if err := runner.Register(defn); err != nil {
		t.Fatal(err)
	}
	doc, err := runner.Run(context.Background(), "atomicFail", nil, RunOptions{}, &gostore.Context{Internal: true})
	if err != nil {
		t.Fatal(err)
	}
	if doc.Status != "failed" || doc.StepIndex == nil || *doc.StepIndex != 1 {
		t.Fatalf("doc=%+v", doc)
	}
	store := runner.store.(*gostore.Store)
	rows, err := store.Query(context.Background(), "User($condition:@c0){_id}", map[string]any{
		"c0": map[string]any{"name": "must-rollback"},
	}, &gostore.Context{Internal: true})
	if err != nil || len(rows) != 0 {
		t.Fatalf("business writes were not rolled back: rows=%+v err=%v", rows, err)
	}
	audits, err := store.Query(context.Background(), "__workflowRun($condition:@c0){status,error}", map[string]any{
		"c0": map[string]any{"_id": doc.ID},
	}, &gostore.Context{Internal: true})
	if err != nil || len(audits) != 1 || audits[0]["status"] != "failed" {
		t.Fatalf("failure audit missing: rows=%+v err=%v", audits, err)
	}
	for _, event := range events {
		if event.Code == "workflowNonAtomic" {
			t.Fatalf("SQL store provides transactions; unexpected non-atomic event: %+v", event)
		}
	}
}
