package gostore

import (
	"context"
	"testing"
)

func TestSyncSchemaSQLiteOverlayBindAndRegistration(t *testing.T) {
	s, err := Open("sqlite::memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	if _, err := s.db.Exec(`CREATE TABLE "sync_users" ("_id" TEXT PRIMARY KEY, "display_name" TEXT, "age" INTEGER)`); err != nil {
		t.Fatal(err)
	}
	register := false
	defs, err := s.SyncSchema(ctx, SyncSchemaOptions{
		Database:     "main",
		Datasource:   "warehouse",
		Schema:       "ignored-for-sqlite-contract",
		RegisterDefs: &register,
		Overlay: []map[string]any{{
			"name":       "sync_users",
			"collection": "sync_users",
			"idPrefix":   "su",
			"read":       []any{"display_name"},
			"computes":   map[string]any{"label": map[string]any{"fn": true}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]map[string]any{}
	for _, candidate := range defs {
		byName[candidate["name"].(string)] = candidate
	}
	defn := byName["sync_users"]
	if defn == nil || len(defs) != 1 {
		t.Fatalf("只应映射 sync_users，defs=%+v", defs)
	}
	if defn["datasource"] != "warehouse" || defn["database"] != "main" || defn["schema"] != "ignored-for-sqlite-contract" {
		t.Fatalf("bind 未逐 def 注写: %+v", defn)
	}
	if defn["idPrefix"] != "su" {
		t.Fatalf("overlay idPrefix 未生效: %+v", defn)
	}
	if defn["computes"] == nil {
		t.Fatalf("overlay computes 未合并: %+v", defn)
	}
	fields := defn["fields"].(map[string]any)
	if fields["display_name"] == nil || fields["age"] == nil {
		t.Fatalf("物理字段映射丢失: %+v", fields)
	}
	if _, err := s.Has("sync_users"); err != nil {
		t.Fatal(err)
	} else if has, _ := s.Has("sync_users"); has {
		t.Fatal("RegisterDefs=false 不得注册")
	}

	registered, err := s.SyncSchema(ctx, SyncSchemaOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(registered) != 1 {
		t.Fatalf("registered=%+v", registered)
	}
	has, err := s.Has("sync_users")
	if err != nil || !has {
		t.Fatalf("默认应注册: has=%v err=%v", has, err)
	}
	got, err := s.Get("sync_users")
	if err != nil {
		t.Fatal(err)
	}
	if got["collection"] != "sync_users" {
		t.Fatalf("宿主缓存未更新: %+v", got)
	}
}

func TestSyncSchemaDriverAndCustomIntrospector(t *testing.T) {
	s, err := Open("sqlite::memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.db.Exec(`CREATE TABLE "driver_sync" ("_id" TEXT PRIMARY KEY, "name" TEXT)`); err != nil {
		t.Fatal(err)
	}
	register := false
	defs, err := s.SyncSchema(context.Background(), SyncSchemaOptions{DB: s.db, RegisterDefs: &register})
	if err != nil || len(defs) != 1 || defs[0]["name"] != "driver_sync" {
		t.Fatalf("DB introspection defs=%+v err=%v", defs, err)
	}

	called := false
	_, err = s.SyncSchema(context.Background(), SyncSchemaOptions{
		Backend: "postgres", Database: "db1", Schema: "public", RegisterDefs: &register,
		Introspect: func(_ context.Context, backend, database, schema string) (*IntrospectRows, error) {
			called = true
			if backend != "postgres" || database != "db1" || schema != "public" {
				t.Fatalf("introspect args=%s %s %s", backend, database, schema)
			}
			return &IntrospectRows{
				Tables:  []map[string]any{{"name": "custom_pg"}},
				Columns: []map[string]any{{"table": "custom_pg", "name": "_id", "type": "text", "pk": 1}},
			}, nil
		},
	})
	if err != nil || !called {
		t.Fatalf("custom introspect called=%v err=%v", called, err)
	}
	if _, err := s.SyncSchema(context.Background(), SyncSchemaOptions{Backend: "oracle"}); err == nil {
		t.Fatal("未知 backend 必须显式报错")
	}
}

func TestMergeSchemaEmptyBase(t *testing.T) {
	if _, err := MergeSchema(nil, []map[string]any{{"name": "Bad"}}); err != nil {
		t.Fatalf("空 base 应等价 core 空数组并保留 overlay: %v", err)
	}
}
