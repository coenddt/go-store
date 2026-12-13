package workflow

import (
	"context"
	"os"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func newTestRunner(t *testing.T, opts Options) *Runner {
	t.Helper()
	store, err := gostore.Open("sqlite::memory:")
	if err != nil {
		// Validation-only tests do not call this helper unless executing.
		t.Skipf("[环境依赖] go-store FFI/SQLite 不可用: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Register(map[string]any{
		"name": "User", "collection": "User", "idPrefix": "u",
		"fields": map[string]any{"name": "string", "age": "int"},
	}); err != nil {
		t.Fatal(err)
	}
	userDefn, err := store.SchemaDefinition("User")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureTables(userDefn); err != nil {
		t.Fatal(err)
	}
	if opts.Now == nil {
		opts.Now = func() int64 { return 1700000000000 }
	}
	runner, err := NewRunner(store, opts)
	if err != nil {
		t.Fatal(err)
	}
	return runner
}

func TestRunQueryMutationPlaceholderAndAudit(t *testing.T) {
	if os.Getenv("RUST_STORE_FFI") == "" {
		t.Log("using go-store FFI discovery")
	}
	runner := newTestRunner(t, Options{})
	ctx := context.Background()
	store := runner.store.(*gostore.Store)
	if _, err := store.Insert(ctx, "User", map[string]any{"name": "alice", "age": 18}, &gostore.Context{Internal: true}); err != nil {
		t.Fatal(err)
	}
	defn := map[string]any{
		"name": "load",
		"steps": []any{
			map[string]any{"op": "query", "as": "user", "gql": "User($condition:@c0){_id,name}", "params": map[string]any{"c0": map[string]any{"name": "{{input.name}}"}}},
			map[string]any{"op": "mutation", "model": "User", "data": map[string]any{"name": "{{user.name}}-copy", "age": "{{dec:{{input.age}},1}}"}},
		},
	}
	if err := runner.Register(defn); err != nil {
		t.Fatal(err)
	}
	doc, err := runner.Run(ctx, "load", map[string]any{"name": "alice", "age": 3}, RunOptions{}, nil)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if doc.Status != "succeeded" || doc.ID == "" {
		t.Fatalf("doc = %+v raw=%+v", doc, doc.Raw)
	}
	rows, err := store.Query(ctx, "User($condition:@c0){name,age}", map[string]any{"c0": map[string]any{"name": "alice-copy"}}, &gostore.Context{Internal: true})
	if err != nil || len(rows) != 1 || rows[0]["age"].(float64) != 2 {
		t.Fatalf("created rows=%+v err=%v", rows, err)
	}
	audits, err := store.Query(ctx, "__workflowRun($condition:@c0){status,steps,error,stepIndex}",
		map[string]any{"c0": map[string]any{"_id": doc.ID}}, &gostore.Context{Internal: true})
	if err != nil || len(audits) != 1 || audits[0]["status"] != "succeeded" {
		t.Fatalf("audit rows=%+v err=%v", audits, err)
	}
}

func TestWorkflowMutationPreservesRelationTree(t *testing.T) {
	store, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] go-store FFI/SQLite 不可用: %v", err)
	}
	defer store.Close()
	ctx := context.Background()
	actx := &gostore.Context{Internal: true}
	for _, defn := range workflowRelationSchemas() {
		if err := store.Register(defn); err != nil {
			t.Fatal(err)
		}
		full, err := store.SchemaDefinition(defn["name"].(string))
		if err != nil {
			t.Fatal(err)
		}
		if err := store.EnsureTables(full); err != nil {
			t.Fatal(err)
		}
	}
	runner, err := NewRunner(store, Options{Now: func() int64 { return 1700000000000 }})
	if err != nil {
		t.Fatal(err)
	}
	defn := map[string]any{"name": "tree", "steps": []any{
		map[string]any{"op": "mutation", "as": "order", "model": "WfOrder", "data": map[string]any{
			"code": "W1", "items": []any{map[string]any{"qty": 2}},
		}},
	}}
	if err := runner.Register(defn); err != nil {
		t.Fatal(err)
	}
	doc, err := runner.Run(ctx, "tree", nil, RunOptions{}, actx)
	if err != nil || doc.Status != "succeeded" {
		t.Fatalf("doc=%+v err=%v", doc, err)
	}
	rows, err := store.Query(ctx, "WfItem($condition:@c){_id,orderId,qty}", map[string]any{
		"c": map[string]any{"qty": 2},
	}, actx)
	if err != nil || len(rows) != 1 {
		t.Fatalf("child rows=%+v err=%v", rows, err)
	}
}

func TestWorkflowMutationAcceptsArrayData(t *testing.T) {
	runner := newTestRunner(t, Options{})
	defn := map[string]any{"name": "batch", "steps": []any{
		map[string]any{"op": "mutation", "as": "users", "model": "User", "data": []any{
			map[string]any{"name": "alice", "age": 20},
			map[string]any{"name": "bob", "age": 30},
		}},
	}}
	if err := runner.Register(defn); err != nil {
		t.Fatal(err)
	}
	doc, err := runner.Run(context.Background(), "batch", nil, RunOptions{}, &gostore.Context{Internal: true})
	if err != nil || doc.Status != "succeeded" {
		t.Fatalf("doc=%+v err=%v", doc, err)
	}
	store := runner.store.(*gostore.Store)
	rows, err := store.Query(context.Background(), "User{name,age}", nil, &gostore.Context{Internal: true})
	if err != nil || len(rows) != 2 {
		t.Fatalf("rows=%+v err=%v", rows, err)
	}
}

func TestWorkflowUpsertUsesCoreCommand(t *testing.T) {
	runner := newTestRunner(t, Options{})
	defn := map[string]any{"name": "upsert", "steps": []any{
		map[string]any{"op": "mutation", "model": "User", "upsert": true,
			"match": map[string]any{"_id": "u-upsert"}, "data": map[string]any{"_id": "u-upsert", "name": "alice", "age": 20}},
		map[string]any{"op": "mutation", "model": "User", "upsert": true,
			"match": map[string]any{"_id": "u-upsert"}, "data": map[string]any{"age": 21}},
	}}
	if err := runner.Register(defn); err != nil {
		t.Fatal(err)
	}
	doc, err := runner.Run(context.Background(), "upsert", nil, RunOptions{}, &gostore.Context{Internal: true})
	if err != nil || doc.Status != "succeeded" {
		t.Fatalf("doc=%+v err=%v", doc, err)
	}
	store := runner.store.(*gostore.Store)
	rows, err := store.Query(context.Background(), "User($condition:@c0){name,age}", map[string]any{
		"c0": map[string]any{"name": "alice"},
	}, &gostore.Context{Internal: true})
	if err != nil || len(rows) != 1 || rows[0]["age"].(float64) != 21 {
		t.Fatalf("upsert rows=%+v err=%v", rows, err)
	}
}

func workflowRelationSchemas() []map[string]any {
	return []map[string]any{
		{"name": "WfOrder", "collection": "wf_orders", "idPrefix": "wo", "timestamps": false,
			"fields": map[string]any{"code": "string"},
			"relations": map[string]any{"items": map[string]any{
				"model": "WfItem", "type": "many", "localField": "_id", "foreignField": "orderId",
			}}},
		{"name": "WfItem", "collection": "wf_items", "idPrefix": "wi", "timestamps": false,
			"fields": map[string]any{"orderId": "string", "qty": "int"}},
	}
}

func TestRunFailAndWhenSkippedAreTerminalState(t *testing.T) {
	runner := newTestRunner(t, Options{})
	defn := map[string]any{"name": "failwf", "steps": []any{
		map[string]any{"op": "fail", "message": "not ready", "when": map[string]any{"eq": "{{input.go}}", "than": true}},
		map[string]any{"op": "fail", "message": "never"},
	}}
	if err := runner.Register(defn); err != nil {
		t.Fatal(err)
	}
	doc, err := runner.Run(context.Background(), "failwf", map[string]any{"go": true}, RunOptions{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if doc.Status != "failed" || doc.StepIndex == nil || *doc.StepIndex != 0 || doc.Error != "not ready" {
		t.Fatalf("failed doc=%+v", doc)
	}
	skipped, err := runner.Run(context.Background(), "failwf", map[string]any{"go": false}, RunOptions{DryRun: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if skipped.Status != "drySucceeded" {
		t.Fatalf("dry status=%s raw=%+v", skipped.Status, skipped.Raw)
	}
}

func TestRequireContextRejectsBeforeDryRun(t *testing.T) {
	runner := newTestRunner(t, Options{RequireContext: true})
	defn := map[string]any{"name": "ctxwf", "steps": []any{map[string]any{"op": "fail", "message": "x"}}}
	if err := runner.Register(defn); err != nil {
		t.Fatal(err)
	}
	doc, err := runner.Run(context.Background(), "ctxwf", nil, RunOptions{DryRun: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if doc.Status != "rejected" || doc.Error == nil {
		t.Fatalf("doc = %+v", doc)
	}
}
