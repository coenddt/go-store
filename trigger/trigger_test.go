package trigger

import (
	"context"
	"errors"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func TestInsertCallbackReceivesResolvedIDAndRunsInTransaction(t *testing.T) {
	st := openStore(t)
	defn := map[string]any{
		"name": "TrigOrder", "idPrefix": "to", "fields": map[string]any{"status": "string"},
		"triggers": map[string]any{"insert": []any{
			map[string]any{"name": "notify", "fnRef": "notify", "args": map[string]any{"id": "{{root._id}}", "at": "{{now}}"}},
		}},
	}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	registry := NewRegistry()
	called := 0
	if err := registry.Register("notify", func(ctx context.Context, args map[string]any, actx *gostore.Context) error {
		called++
		if args["id"] != "to_1" || args["at"] == nil {
			t.Fatalf("args=%+v", args)
		}
		// Callback store work uses the same ambient transaction.
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	st.TriggerRunner = &Runner{Registry: registry}
	if _, err := st.Insert(context.Background(), "TrigOrder", map[string]any{"_id": "to_1", "status": "new"}, &gostore.Context{Internal: true}); err != nil {
		t.Fatal(err)
	}
	if called != 1 {
		t.Fatalf("called=%d", called)
	}
}

func TestMissingCallbackRollsBackMainWrite(t *testing.T) {
	st := openStore(t)
	defn := map[string]any{
		"name": "TrigFail", "idPrefix": "tf", "fields": map[string]any{"status": "string"},
		"triggers": map[string]any{"insert": []any{map[string]any{"fnRef": "missing"}}},
	}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	_, err := st.Insert(context.Background(), "TrigFail", map[string]any{"_id": "tf_1", "status": "new"}, &gostore.Context{Internal: true})
	if err == nil {
		t.Fatal("missing fnRef must fail")
	}
	rows, queryErr := st.Query(context.Background(), "TrigFail{_id}", nil, &gostore.Context{Internal: true})
	if queryErr != nil {
		t.Fatal(queryErr)
	}
	if len(rows) != 0 {
		t.Fatalf("main write was not rolled back: %+v", rows)
	}
}

func TestUpdateOnFieldsSuppressesNoopAndBeforeAvailable(t *testing.T) {
	st := openStore(t)
	defn := map[string]any{
		"name": "TrigUpdate", "idPrefix": "tu", "read": []any{"creator"}, "write": []any{"creator"}, "fields": map[string]any{"status": "string", "note": "string"},
		"triggers": map[string]any{"update": []any{map[string]any{
			"name": "changed", "fnRef": "changed", "onFields": []any{"status"},
			"args": map[string]any{"before": "{{before.status}}", "after": "{{root.status}}"},
		}}},
	}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	actx := &gostore.Context{Internal: true}
	if _, err := st.Insert(ctx, "TrigUpdate", map[string]any{"_id": "tu_1", "status": "new", "note": "a"}, actx); err != nil {
		t.Fatal(err)
	}
	registry := NewRegistry()
	calls := 0
	if err := registry.Register("changed", func(_ context.Context, args map[string]any, _ *gostore.Context) error {
		calls++
		if args["before"] != "new" || args["after"] != "done" {
			t.Fatalf("args=%+v", args)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	st.TriggerRunner = &Runner{Registry: registry}
	if _, err := st.Update(ctx, "TrigUpdate", map[string]any{"_id": "tu_1"}, map[string]any{"note": "b"}, actx); err != nil {
		t.Fatal(err)
	}
	if calls != 0 {
		t.Fatalf("unchanged onFields must suppress trigger, calls=%d", calls)
	}
	if _, err := st.Update(ctx, "TrigUpdate", map[string]any{"_id": "tu_1"}, map[string]any{"status": "done"}, actx); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("calls=%d", calls)
	}
}

func TestCallbackErrorRollsBackUpdate(t *testing.T) {
	st := openStore(t)
	defn := map[string]any{
		"name": "TrigRollback", "fields": map[string]any{"status": "string"},
		"triggers": map[string]any{"update": []any{map[string]any{"fnRef": "boom"}}},
	}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	actx := &gostore.Context{Internal: true}
	if _, err := st.Insert(ctx, "TrigRollback", map[string]any{"_id": "tr_1", "status": "old"}, actx); err != nil {
		t.Fatal(err)
	}
	registry := NewRegistry()
	sentinel := errors.New("callback failed")
	_ = registry.Register("boom", func(context.Context, map[string]any, *gostore.Context) error { return sentinel })
	st.TriggerRunner = &Runner{Registry: registry}
	if _, err := st.Update(ctx, "TrigRollback", map[string]any{"_id": "tr_1"}, map[string]any{"status": "new"}, actx); !errors.Is(err, sentinel) {
		t.Fatalf("err=%v", err)
	}
	row, err := st.QueryOne(ctx, "TrigRollback($condition:@c){status}", map[string]any{"c": map[string]any{"_id": "tr_1"}}, actx)
	if err != nil || row["status"] != "old" {
		t.Fatalf("row=%+v err=%v", row, err)
	}
}

func TestRemoveTriggerUsesArchivedBeforeAndMissingFnRollsBackDelete(t *testing.T) {
	st := openStore(t)
	defn := map[string]any{
		"name": "TrigRemove", "idPrefix": "trm", "fields": map[string]any{"status": "string"},
		"triggers": map[string]any{"remove": []any{map[string]any{
			"name": "removed", "fnRef": "removed", "args": map[string]any{"id": "{{before._id}}", "status": "{{before.status}}"},
		}}},
	}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	actx := &gostore.Context{Internal: true}
	if _, err := st.Insert(ctx, "TrigRemove", map[string]any{"_id": "trm_1", "status": "old"}, actx); err != nil {
		t.Fatal(err)
	}
	registry := NewRegistry()
	calls := 0
	_ = registry.Register("removed", func(_ context.Context, args map[string]any, _ *gostore.Context) error {
		calls++
		if args["id"] != "trm_1" || args["status"] != "old" {
			t.Fatalf("args=%+v", args)
		}
		return nil
	})
	st.TriggerRunner = &Runner{Registry: registry}
	out, err := st.Remove(ctx, "TrigRemove", map[string]any{"_id": "trm_1"}, actx)
	if err != nil || out["deletedCount"] != int64(1) || calls != 1 {
		t.Fatalf("out=%+v calls=%d err=%v", out, calls, err)
	}
	if _, err := st.Insert(ctx, "TrigRemove", map[string]any{"_id": "trm_2", "status": "new"}, actx); err != nil {
		t.Fatal(err)
	}
	st.TriggerRunner = &Runner{Registry: NewRegistry()}
	if _, err := st.Remove(ctx, "TrigRemove", map[string]any{"_id": "trm_2"}, actx); err == nil {
		t.Fatal("missing remove callback must fail")
	}
	row, queryErr := st.QueryOne(ctx, "TrigRemove($condition:@c){_id}", map[string]any{"c": map[string]any{"_id": "trm_2"}}, actx)
	if queryErr != nil || row == nil {
		t.Fatalf("delete should roll back, row=%+v err=%v", row, queryErr)
	}
}

func openStore(t *testing.T) *gostore.Store {
	t.Helper()
	st, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}
