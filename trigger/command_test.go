package trigger

import (
	"context"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func TestCommandTriggerInsertUpdateRemoveAndRollback(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	actx := &gostore.Context{Internal: true}
	defs := commandTriggerSchemas()
	for _, defn := range defs {
		if err := st.Register(defn); err != nil {
			t.Fatal(err)
		}
		if err := st.EnsureTables(defn); err != nil {
			t.Fatal(err)
		}
	}
	st.TriggerRunner = NewStoreRunner(st, NewRegistry())
	if _, err := st.Insert(ctx, "CmdOrder", map[string]any{"_id": "co_1", "amount": 5}, actx); err != nil {
		t.Fatal(err)
	}
	assertAuditCount(t, st, ctx, actx, 1, "insert")
	if _, err := st.Update(ctx, "CmdOrder", map[string]any{"_id": "co_1"}, map[string]any{"amount": 8}, actx); err != nil {
		t.Fatal(err)
	}
	assertAuditCount(t, st, ctx, actx, 1, "update")
	removed, err := st.Remove(ctx, "CmdOrder", map[string]any{"_id": "co_1"}, actx)
	if err != nil || removed["deletedCount"] != int64(1) {
		t.Fatalf("removed=%+v err=%v", removed, err)
	}
	assertAuditCount(t, st, ctx, actx, 0, "remove")
}

func TestCommandTriggerFailureRollsBackOriginatingInsert(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	actx := &gostore.Context{Internal: true}
	for _, defn := range commandTriggerSchemas() {
		if err := st.Register(defn); err != nil {
			t.Fatal(err)
		}
		if err := st.EnsureTables(defn); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.Insert(ctx, "CmdAudit", map[string]any{"_id": "fixed", "kind": "seed"}, actx); err != nil {
		t.Fatal(err)
	}
	st.TriggerRunner = NewStoreRunner(st, NewRegistry())
	// Same deterministic audit _id for every insert command causes a real PK collision.
	defn := map[string]any{
		"name": "CmdCollision", "timestamps": false,
		"fields": map[string]any{"amount": "int"},
		"triggers": map[string]any{"insert": []any{map[string]any{
			"name": "audit", "into": "CmdAudit", "op": "insert",
			"data": map[string]any{"_id": "fixed", "kind": "insert"},
		}}},
	}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Insert(ctx, "CmdCollision", map[string]any{"_id": "cc_1", "amount": 1}, actx); err == nil {
		t.Fatal("colliding command trigger must fail")
	}
	row, err := st.QueryOne(ctx, "CmdCollision($condition:@c){_id}", map[string]any{"c": map[string]any{"_id": "cc_1"}}, actx)
	if err != nil {
		t.Fatal(err)
	}
	if row != nil {
		t.Fatalf("originating insert was not rolled back: %+v", row)
	}
}

func assertAuditCount(t *testing.T, st *gostore.Store, ctx context.Context, actx *gostore.Context, want int, kind string) {
	t.Helper()
	filter := map[string]any{}
	if kind == "remove" {
		filter = map[string]any{"ref": "co_1"}
	} else {
		filter = map[string]any{"kind": kind}
	}
	count, err := st.Count(ctx, "CmdAudit", filter, actx)
	if err != nil || count != int64(want) {
		t.Fatalf("kind=%s count=%d want=%d err=%v", kind, count, want, err)
	}
}

func commandTriggerSchemas() []map[string]any {
	order := map[string]any{
		"name": "CmdOrder", "idPrefix": "co", "timestamps": false,
		"fields": map[string]any{"amount": "int", "createdBy": "string"},
		"triggers": map[string]any{
			"insert": []any{map[string]any{
				"name": "aud_insert", "into": "CmdAudit", "op": "insert",
				"data": map[string]any{"_id": "{{root._id}}", "kind": "insert", "ref": "{{root._id}}", "amount": "{{root.amount}}"},
			}},
			"update": []any{map[string]any{
				"name": "aud_update", "onFields": []any{"amount"}, "into": "CmdAudit", "op": "insert",
				"data": map[string]any{"kind": "update", "ref": "{{root._id}}", "amount": "{{root.amount}}"},
			}},
			"remove": []any{map[string]any{
				"name": "aud_remove", "into": "CmdAudit", "op": "remove",
				"condition": map[string]any{"ref": "{{before._id}}"},
			}},
		},
	}
	audit := map[string]any{
		"name": "CmdAudit", "idPrefix": "ca", "timestamps": false,
		"fields": map[string]any{"kind": "string", "ref": "string", "amount": "int", "createdBy": "string"},
	}
	return []map[string]any{order, audit}
}
