package workflow

import (
	"context"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func TestRunParamsTypeFailurePersistsFailedAudit(t *testing.T) {
	runner := newTestRunner(t, Options{})
	defn := map[string]any{
		"name": "badParams",
		"steps": []any{map[string]any{
			"op": "query", "as": "user", "gql": "User{_id}",
			"params": []any{"not", "an", "object"},
		}},
	}
	// Registration currently permits params arrays? If validation rejects it,
	// use a runtime placeholder that resolves to an array instead.
	if err := runner.Register(defn); err != nil {
		defn["steps"] = []any{map[string]any{
			"op": "query", "as": "user", "gql": "User{_id}",
			"params": "{{input.items}}",
		}}
		if err := runner.Register(defn); err != nil {
			t.Fatal(err)
		}
	}
	doc, err := runner.Run(context.Background(), "badParams", map[string]any{"items": []any{1}}, RunOptions{}, nil)
	if err != nil {
		t.Fatalf("step errors must be terminal docs, not escaped: %v", err)
	}
	if doc.Status != "failed" || doc.StepIndex == nil || *doc.StepIndex != 0 {
		t.Fatalf("doc=%+v raw=%+v", doc, doc.Raw)
	}
	rows, err := runner.store.Query(context.Background(), "__workflowRun($condition:@c0){status,error,stepIndex,steps}",
		map[string]any{"c0": map[string]any{"_id": doc.ID}}, &gostore.Context{Internal: true})
	if err != nil || len(rows) != 1 || rows[0]["status"] != "failed" {
		t.Fatalf("persisted audit rows=%+v err=%v", rows, err)
	}
}
