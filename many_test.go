package gostore

import (
	"context"
	"testing"
)

func TestInsertManyCountExistsAndUpdateMany(t *testing.T) {
	s := freshStore(t)
	defn := map[string]any{"name": "ManyItem", "idPrefix": "mi", "fields": map[string]any{
		"status": "string", "score": "int",
	}}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	actx := &Context{Internal: true}
	empty, err := s.InsertMany(ctx, "ManyItem", nil, actx)
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty=%+v err=%v", empty, err)
	}
	docs, err := s.InsertMany(ctx, "ManyItem", []map[string]any{
		{"status": "new", "score": 1}, {"_id": "mi_fixed", "status": "new", "score": 2},
	}, actx)
	if err != nil || len(docs) != 2 {
		t.Fatalf("docs=%+v err=%v", docs, err)
	}
	count, err := s.Count(ctx, "ManyItem", map[string]any{"status": "new"}, actx)
	if err != nil || count != 2 {
		t.Fatalf("count=%d err=%v", count, err)
	}
	exists, err := s.Exists(ctx, "ManyItem", map[string]any{"_id": "mi_fixed"}, actx)
	if err != nil || !exists {
		t.Fatalf("exists=%v err=%v", exists, err)
	}
	exists, err = s.Exists(ctx, "ManyItem", map[string]any{"_id": "missing"}, actx)
	if err != nil || exists {
		t.Fatalf("missing exists=%v err=%v", exists, err)
	}
	updated, err := s.UpdateMany(ctx, "ManyItem", map[string]any{"status": "new"}, map[string]any{"status": "done"}, actx)
	if err != nil || updated["modifiedCount"] != int64(2) {
		t.Fatalf("updated=%+v err=%v", updated, err)
	}
	count, err = s.Count(ctx, "ManyItem", map[string]any{"status": "done"}, actx)
	if err != nil || count != 2 {
		t.Fatalf("done count=%d err=%v", count, err)
	}
	if _, err := s.UpdateMany(ctx, "ManyItem", nil, map[string]any{"status": "x"}, actx); err == nil {
		t.Fatal("blank-condition updateMany must be rejected")
	}
}
