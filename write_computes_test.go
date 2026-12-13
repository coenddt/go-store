package gostore

import (
	"context"
	"errors"
	"strings"
	"testing"
)

type recordingComputeRunner struct {
	root       map[string]any
	calls      int
	fail       error
	updateSeen chan struct{}
}

func (r *recordingComputeRunner) RunTriggers(_ context.Context, steps []map[string]any, scope TriggerScope) error {
	r.calls++
	r.root = scope.Root
	if r.updateSeen != nil {
		close(r.updateSeen)
	}
	return r.fail
}

func TestInsertUsesCorePlannedComputedReturnsWithoutReapplying(t *testing.T) {
	s := newWriteComputeStore(t, false)
	calls := 0
	s.RegisterSyncCompute("writeUpper", func(_ *Context, doc map[string]any) (any, error) {
		calls++
		return doc["status"].(string) + "!", nil
	})
	returns, err := s.Insert(context.Background(), "WriteCompute", map[string]any{
		"_id": "wc_1", "status": "stored",
	}, &Context{Internal: true})
	if err != nil {
		t.Fatal(err)
	}
	// Core plan_insert materializes returns once. Host finish only merges a
	// read-back autoincrement ID and must not apply computes a second time.
	if calls != 1 {
		t.Fatalf("insert compute calls=%d, want exactly one planning call", calls)
	}
	if returns["statusUpper"] != "stored!" {
		t.Fatalf("insert returns=%+v", returns)
	}
}

func TestUpdateRunsTriggerBeforeComputeAndReturnsComputedDoc(t *testing.T) {
	s := newWriteComputeStore(t, true)
	var computeDoc map[string]any
	s.RegisterSyncCompute("writeUpper", func(_ *Context, doc map[string]any) (any, error) {
		computeDoc = doc
		return doc["status"].(string) + "!", nil
	})
	runner := &recordingComputeRunner{}
	s.TriggerRunner = runner
	ctx := context.Background()
	actx := &Context{Internal: true}
	if _, err := s.Insert(ctx, "WriteCompute", map[string]any{"_id": "wc_1", "status": "old"}, actx); err != nil {
		t.Fatal(err)
	}
	updated, err := s.Update(ctx, "WriteCompute", map[string]any{"_id": "wc_1"}, map[string]any{"status": "new"}, actx)
	if err != nil {
		t.Fatal(err)
	}
	if updated["statusUpper"] != "new!" {
		t.Fatalf("updated=%+v", updated)
	}
	if runner.calls != 1 || runner.root["status"] != "new" {
		t.Fatalf("trigger calls=%d root=%+v", runner.calls, runner.root)
	}
	if _, exists := runner.root["statusUpper"]; exists {
		t.Fatalf("trigger root must precede computes: %+v", runner.root)
	}
	if computeDoc["statusUpper"] != nil {
		t.Fatalf("compute input unexpectedly already computed: %+v", computeDoc)
	}
}

func TestComputeFailureRollsBackUpdateAndTriggerChain(t *testing.T) {
	s := newWriteComputeStore(t, true)
	runner := &recordingComputeRunner{}
	s.TriggerRunner = runner
	ctx := context.Background()
	actx := &Context{Internal: true}
	computeErr := error(nil)
	s.RegisterSyncCompute("writeUpper", func(_ *Context, doc map[string]any) (any, error) {
		if computeErr != nil {
			return nil, computeErr
		}
		return doc["status"], nil
	})
	if _, err := s.Insert(ctx, "WriteCompute", map[string]any{"_id": "wc_1", "status": "old"}, actx); err != nil {
		t.Fatal(err)
	}
	computeErr = errors.New("compute failed")
	_, err := s.Update(ctx, "WriteCompute", map[string]any{"_id": "wc_1"}, map[string]any{"status": "new"}, actx)
	if err == nil || !strings.Contains(err.Error(), "compute failed") {
		t.Fatalf("compute failure must fail update, err=%v", err)
	}
	if runner.calls != 1 {
		t.Fatalf("trigger should run before failing compute, calls=%d", runner.calls)
	}
	computeErr = nil
	row, err := s.QueryOne(ctx, "WriteCompute($condition:@c){status}", map[string]any{
		"c": map[string]any{"_id": "wc_1"},
	}, actx)
	if err != nil {
		t.Fatal(err)
	}
	if row == nil || row["status"] != "old" {
		t.Fatalf("compute failure did not roll back update: %+v", row)
	}
}

func newWriteComputeStore(t *testing.T, withTrigger bool) *Store {
	t.Helper()
	s, err := Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	defn := map[string]any{
		"name": "WriteCompute", "idPrefix": "wc",
		"fields":   map[string]any{"status": "string"},
		"computes": map[string]any{"statusUpper": map[string]any{"type": "string", "fn": true, "fnRef": "writeUpper"}},
	}
	if withTrigger {
		defn["triggers"] = map[string]any{"update": []any{map[string]any{"fnRef": "record"}}}
	}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	return s
}
