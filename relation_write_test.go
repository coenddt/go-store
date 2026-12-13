package gostore

import (
	"context"
	"testing"
)

func TestRelationUpdateManyAndRemoveResolveSharedPreQueryIDs(t *testing.T) {
	s, err := Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	defer func() { _ = s.Close() }()
	ctx := context.Background()
	actx := &Context{Internal: true}
	schemas := relationWriteSchemas()
	for _, defn := range schemas {
		if err := s.Register(defn); err != nil {
			t.Fatalf("register %s: %v", defn["name"], err)
		}
	}
	for _, defn := range schemas {
		if err := s.EnsureTables(defn); err != nil {
			t.Fatalf("ensure %s: %v", defn["name"], err)
		}
	}
	for _, doc := range []map[string]any{
		{"_id": "o1", "code": "A", "status": "open"},
		{"_id": "o2", "code": "B", "status": "open"},
	} {
		if _, err := s.Insert(ctx, "RelOrder", doc, actx); err != nil {
			t.Fatal(err)
		}
	}
	for _, doc := range []map[string]any{
		{"_id": "i1", "orderId": "o1", "qty": 5},
		{"_id": "i2", "orderId": "o2", "qty": 1},
		{"_id": "i3", "orderId": "o1", "qty": 1},
		{"_id": "i4", "orderId": "o1", "qty": 1},
		{"_id": "i5", "orderId": "o1", "qty": 1},
	} {
		if _, err := s.Insert(ctx, "RelItem", doc, actx); err != nil {
			t.Fatal(err)
		}
	}
	condition := map[string]any{"items": map[string]any{"$count": map[string]any{"$gt": 3}}}
	if rows, queryErr := s.Query(ctx, "RelOrder($condition:@c){_id}", map[string]any{"c": condition}, actx); queryErr != nil || len(rows) != 1 {
		t.Fatalf("relation precheck rows=%+v err=%v", rows, queryErr)
	}
	updated, err := s.UpdateMany(ctx, "RelOrder", condition, map[string]any{"status": "done"}, actx)
	if err != nil {
		t.Fatal(err)
	}
	if updated["modifiedCount"] != int64(1) {
		t.Fatalf("updated=%+v", updated)
	}
	assertRelationOrderStatus(t, s, ctx, actx, "o1", "done")
	assertRelationOrderStatus(t, s, ctx, actx, "o2", "open")

	none := map[string]any{"items": map[string]any{"$count": map[string]any{"$gt": 99}}}
	noUpdate, err := s.UpdateMany(ctx, "RelOrder", none, map[string]any{"status": "blocked"}, actx)
	if err != nil || noUpdate["modifiedCount"] != int64(0) {
		t.Fatalf("empty preQuery update=%+v err=%v", noUpdate, err)
	}
	noRemove, err := s.Remove(ctx, "RelOrder", none, actx)
	if err != nil || noRemove["deletedCount"] != int64(0) || noRemove["archivedCount"] != int64(0) {
		t.Fatalf("empty preQuery remove=%+v err=%v", noRemove, err)
	}

	removed, err := s.Remove(ctx, "RelOrder", condition, actx)
	if err != nil {
		t.Fatal(err)
	}
	if removed["deletedCount"] != int64(1) || removed["archivedCount"] != int64(1) {
		t.Fatalf("removed=%+v", removed)
	}
	row, err := s.QueryOne(ctx, "RelOrder($condition:@c){_id}", map[string]any{
		"c": map[string]any{"_id": "o1"},
	}, actx)
	if err != nil {
		t.Fatal(err)
	}
	if row != nil {
		t.Fatalf("o1 should be deleted: %+v", row)
	}
	assertRelationOrderStatus(t, s, ctx, actx, "o2", "open")
}

func assertRelationOrderStatus(t *testing.T, s *Store, ctx context.Context, actx *Context, id, want string) {
	t.Helper()
	row, err := s.QueryOne(ctx, "RelOrder($condition:@c){status}", map[string]any{
		"c": map[string]any{"_id": id},
	}, actx)
	if err != nil {
		t.Fatal(err)
	}
	if row == nil || row["status"] != want {
		t.Fatalf("order %s row=%+v want=%s", id, row, want)
	}
}

func relationWriteSchemas() []map[string]any {
	order := map[string]any{
		"name": "RelOrder", "collection": "rel_orders", "idPrefix": "o", "timestamps": false,
		"fields": map[string]any{"code": "string", "status": "string"},
		"relations": map[string]any{
			"items": map[string]any{
				"model": "RelItem", "type": "many", "localField": "_id", "foreignField": "orderId",
			},
		},
	}
	item := map[string]any{
		"name": "RelItem", "collection": "rel_items", "idPrefix": "i", "timestamps": false,
		"fields": map[string]any{"orderId": "string", "qty": "int"},
	}
	// Registering the root schema derives RelOrderDeleted; EnsureTables(order)
	// creates rel_orders_deleted with the built-in deleted_at column.
	return []map[string]any{order, item}
}
