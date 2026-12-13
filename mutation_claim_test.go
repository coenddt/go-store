package gostore

import (
	"context"
	"testing"
)

func TestMutationRelationTreeUsesIDPoolAndAtomicInsert(t *testing.T) {
	s := newAPISchemaStore(t, []map[string]any{apiOrderSchema(), apiItemSchema()})
	ctx := context.Background()
	actx := &Context{Internal: true}
	out, err := s.Mutation(ctx, "ApiOrder", map[string]any{
		"code": "M1", "status": "new",
		"items": []any{map[string]any{"qty": 2}},
	}, actx)
	if err != nil {
		t.Fatal(err)
	}
	root, ok := out.(map[string]any)
	if !ok || root["_id"] == nil {
		t.Fatalf("root=%+v", out)
	}
	id := root["_id"].(string)
	count, err := s.Count(ctx, "ApiItem", map[string]any{"orderId": id}, actx)
	if err != nil || count != 1 {
		t.Fatalf("children count=%d err=%v", count, err)
	}
	table, err := pname("ApiItem")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("DROP TABLE " + quoteIdentSQLite(table)); err != nil {
		t.Fatal(err)
	}
	_, err = s.Mutation(ctx, "ApiOrder", map[string]any{
		"code":  "M2",
		"items": []any{map[string]any{"qty": 1}},
	}, actx)
	if err == nil {
		t.Fatal("missing child table must fail the second mutation step")
	}
	count, err = s.Count(ctx, "ApiOrder", map[string]any{"code": "M2"}, actx)
	if err != nil || count != 0 {
		t.Fatalf("failed mutation left root rows count=%d err=%v", count, err)
	}
}

func TestMutationRejectsNilAndScalarData(t *testing.T) {
	s := newAPISchemaStore(t, []map[string]any{apiTaskSchema()})
	for _, data := range []any{nil, "bad", 1} {
		if _, err := s.Mutation(context.Background(), "ApiTask", data, &Context{Internal: true}); err == nil {
			t.Fatalf("mutation data=%#v 必须显式失败", data)
		}
	}
	out, err := s.Mutation(context.Background(), "ApiTask", []any{}, &Context{Internal: true})
	if err != nil {
		t.Fatal(err)
	}
	if items, ok := out.([]map[string]any); !ok || len(items) != 0 {
		t.Fatalf("empty array out=%#v", out)
	}
}

func TestUpsertInsertsThenUpdatesByCondition(t *testing.T) {
	s := newAPISchemaStore(t, []map[string]any{apiTaskSchema()})
	ctx := context.Background()
	actx := &Context{Internal: true}
	condition := map[string]any{"code": "UP1"}
	first, err := s.Upsert(ctx, "ApiTask", condition, map[string]any{"code": "UP1", "status": "new"}, nil, actx)
	if err != nil || first == nil {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	second, err := s.Upsert(ctx, "ApiTask", condition, map[string]any{"status": "done"}, nil, actx)
	if err != nil || second == nil {
		t.Fatalf("second=%+v err=%v", second, err)
	}
	if first["_id"] != second["_id"] || second["status"] != "done" || second["code"] != "UP1" {
		t.Fatalf("first=%+v second=%+v", first, second)
	}
	count, err := s.Count(ctx, "ApiTask", condition, actx)
	if err != nil || count != 1 {
		t.Fatalf("count=%d err=%v", count, err)
	}
}

func TestClaimCompareAndSetAndRenewLease(t *testing.T) {
	s := newAPISchemaStore(t, []map[string]any{apiTaskSchema()})
	ctx := context.Background()
	actx := &Context{Internal: true}
	for i, id := range []string{"task_1", "task_2", "task_3"} {
		if _, err := s.Insert(ctx, "ApiTask", map[string]any{"_id": id, "status": "pending", "priority": i}, actx); err != nil {
			t.Fatal(err)
		}
	}
	claimed, err := s.Claim(ctx, "ApiTask", map[string]any{"status": "pending"}, map[string]any{"status": "running", "worker": "w1"}, ClaimOptions{Limit: 2}, actx)
	if err != nil || len(claimed) != 2 {
		t.Fatalf("claimed=%+v err=%v", claimed, err)
	}
	for _, doc := range claimed {
		if doc["status"] != "running" || doc["worker"] != "w1" {
			t.Fatalf("claimed doc=%+v", doc)
		}
	}
	cas, err := s.CompareAndSet(ctx, "ApiTask", map[string]any{"status": "pending"}, map[string]any{"status": "stopped"}, actx)
	if err != nil || cas["matched"] != int64(1) || cas["modified"] != int64(1) {
		t.Fatalf("cas=%+v err=%v", cas, err)
	}
	lease, err := s.RenewLease(ctx, "ApiTask", map[string]any{"_id": claimed[0]["_id"], "worker": "w1"}, map[string]any{"leaseUntil": int64(12345)}, actx)
	if err != nil || lease["matched"] != int64(1) {
		t.Fatalf("lease=%+v err=%v", lease, err)
	}
	miss, err := s.CompareAndSet(ctx, "ApiTask", map[string]any{"_id": claimed[0]["_id"], "worker": "other"}, map[string]any{"status": "x"}, actx)
	if err != nil || miss["matched"] != int64(0) {
		t.Fatalf("miss=%+v err=%v", miss, err)
	}
	if _, err := s.Claim(ctx, "ApiTask", map[string]any{}, map[string]any{"status": "x"}, ClaimOptions{Limit: -1}, actx); err == nil {
		t.Fatal("negative claim limit must fail")
	}
}

func newAPISchemaStore(t *testing.T, defs []map[string]any) *Store {
	t.Helper()
	s, err := Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	for _, defn := range defs {
		if err := s.Register(defn); err != nil {
			t.Fatal(err)
		}
		if err := s.EnsureTables(defn); err != nil {
			t.Fatal(err)
		}
		rawIndexes, _ := defn["indexes"].([]any)
		indexes := make([]map[string]any, 0, len(rawIndexes))
		for _, raw := range rawIndexes {
			if index, ok := raw.(map[string]any); ok {
				indexes = append(indexes, index)
			}
		}
		if err := s.CreateIndexes(context.Background(), defn, indexes); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func apiTaskSchema() map[string]any {
	return map[string]any{"name": "ApiTask", "idPrefix": "task_", "timestamps": false,
		"indexes": []any{map[string]any{"keys": map[string]any{"code": 1}, "unique": true}},
		"fields":  map[string]any{"code": "string", "status": "string", "worker": "string", "priority": "int", "leaseUntil": "number"}}
}

func apiOrderSchema() map[string]any {
	return map[string]any{"name": "ApiOrder", "idPrefix": "ao_", "timestamps": false,
		"fields":    map[string]any{"code": "string", "status": "string"},
		"relations": map[string]any{"items": map[string]any{"model": "ApiItem", "type": "many", "localField": "_id", "foreignField": "orderId"}}}
}

func apiItemSchema() map[string]any {
	return map[string]any{"name": "ApiItem", "idPrefix": "ai_", "timestamps": false,
		"fields": map[string]any{"orderId": "string", "qty": "int"}}
}
