package metadef

import (
	"context"
	"testing"

	gostore "github.com/coenddt/go-store"
	metadefcore "github.com/coenddt/go-store/metadef"
	"github.com/coenddt/go-store/workflow"
	storegateway "github.com/coenddt/store-gateway-go"
)

func TestCombinedReloadReplacesWorkflowV2(t *testing.T) {
	store, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	defer store.Close()
	if err := metadefcore.EnsureBuiltins(store, metadefcore.KindSchema); err != nil {
		t.Fatal(err)
	}
	if err := metadefcore.EnsureBuiltins(store, metadefcore.KindWorkflow); err != nil {
		t.Fatal(err)
	}
	runner, err := workflow.NewRunner(store, workflow.Options{})
	if err != nil {
		t.Fatal(err)
	}
	workflows, err := NewService(store, runner)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	v1 := map[string]any{"name": "versioned", "steps": []any{
		map[string]any{"op": "fail", "message": "v1"},
	}}
	v2 := map[string]any{"name": "versioned", "steps": []any{
		map[string]any{"op": "fail", "message": "v2"},
	}}
	if _, err := workflows.Persist(ctx, v1, metadefcore.Options{Tenant: "t", Env: "test"}); err != nil {
		t.Fatal(err)
	}
	if err := RestoreLatest(ctx, workflows, "t", "test"); err != nil {
		t.Fatal(err)
	}
	if _, err := workflows.Persist(ctx, v2, metadefcore.Options{Tenant: "t", Env: "test"}); err != nil {
		t.Fatal(err)
	}
	schemas, err := metadefcore.NewService(store, metadefcore.KindSchema, nil)
	if err != nil {
		t.Fatal(err)
	}
	restorer := storegateway.NewCombinedRestorer(schemas, workflows)
	if err := restorer.RestoreDefs("t", "test"); err != nil {
		t.Fatal(err)
	}
	doc, err := runner.Run(ctx, "versioned", nil, workflow.RunOptions{}, &gostore.Context{Internal: true})
	if err != nil {
		t.Fatal(err)
	}
	if doc.Status != "failed" || doc.Error != "v2" {
		t.Fatalf("workflow v2 not active: status=%s error=%v", doc.Status, doc.Error)
	}
}
