package metadef

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func nativeStore(t *testing.T) *gostore.Store {
	t.Helper()
	if os.Getenv("RUST_STORE_FFI") == "" {
		// go-store has its own candidate search; this explicit skip is only for
		// environments where the dynamic library has not been built.
		t.Log("RUST_STORE_FFI is empty; using go-store default library discovery")
	}
	store, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] go-store FFI/SQLite 不可用: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := EnsureSchemaAndWorkflowBuiltins(store); err != nil {
		t.Fatalf("ensure builtins: %v", err)
	}
	names, err := store.ListSchemas()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("registered after builtins: %v", names)
	if _, err := store.SchemaDefinition(SchemaTable); err != nil {
		t.Fatalf("schema definition lookup: %v", err)
	}
	return store
}

func userDefn(title string) map[string]any {
	return map[string]any{
		"name": "User", "collection": "User", "idPrefix": "u",
		"fields": map[string]any{
			"name":  map[string]any{"type": "string"},
			"title": map[string]any{"type": "string", "default": title},
		},
	}
}

func testOptions() Options { return Options{Tenant: "t1", Env: "test", Actor: "tester"} }

func TestPersistIdempotentVersionsAndList(t *testing.T) {
	store := nativeStore(t)
	svc, err := NewService(store, KindSchema, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := store.Query(ctx, SchemaTable+"{_id}", nil, &gostore.Context{Internal: true}); err != nil {
		t.Fatalf("direct empty query: %v", err)
	}
	opts := testOptions()
	first, err := svc.Persist(ctx, userDefn("a"), opts)
	if err != nil {
		t.Fatalf("persist v1: %v", err)
	}
	if first.Version != 1 || first.ID != DefID("t1", "test", "User", 1) || first.Status != "active" {
		t.Fatalf("first = %+v", first)
	}
	again, err := svc.Persist(ctx, userDefn("a"), opts)
	if err != nil {
		t.Fatalf("idempotent persist: %v", err)
	}
	if again.Version != 1 || again.ID != first.ID {
		t.Fatalf("same definition inserted a version: %+v", again)
	}
	second, err := svc.Persist(ctx, userDefn("b"), opts)
	if err != nil {
		t.Fatalf("persist v2: %v", err)
	}
	if second.Version != 2 {
		t.Fatalf("second version = %d", second.Version)
	}
	rows, err := svc.List(ctx, ListQuery{Tenant: "t1", Env: "test", Name: "User"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Version != 2 || rows[1].Version != 1 {
		t.Fatalf("rows order = %+v", rows)
	}
	if rows[0].Defn["name"] != "User" || rows[0].CreatedBy != "tester" {
		t.Fatalf("row projection mismatch: %+v", rows[0])
	}
}

func TestPersistCanonicalizesHTTPNumbersAndDropsLocationKeys(t *testing.T) {
	store := nativeStore(t)
	svc, err := NewService(store, KindSchema, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, opts := context.Background(), testOptions()
	var firstDefn map[string]any
	raw := `{"name":"User","collection":"User","database":"db1","schema":"public","fields":{"level":{"type":"int","default":1}}}`
	if err := json.Unmarshal([]byte(raw), &firstDefn); err != nil {
		t.Fatal(err)
	}
	first, err := svc.Persist(ctx, firstDefn, opts)
	if err != nil {
		t.Fatal(err)
	}
	var secondDefn map[string]any
	raw = `{"name":"User","collection":"User","database":"db2","schema":"other","fields":{"level":{"type":"int","default":1.0}}}`
	if err := json.Unmarshal([]byte(raw), &secondDefn); err != nil {
		t.Fatal(err)
	}
	again, err := svc.Persist(ctx, secondDefn, opts)
	if err != nil {
		t.Fatal(err)
	}
	if again.Version != first.Version || again.ID != first.ID {
		t.Fatalf("数字或落点差异导致重复增版: first=%+v again=%+v", first, again)
	}
	if _, exists := first.Defn["database"]; exists {
		t.Fatal("database 不应进入持久化 core defn")
	}
	if _, exists := first.Defn["schema"]; exists {
		t.Fatal("schema 不应进入持久化 core defn")
	}
	if firstDefn["database"] != "db1" || firstDefn["schema"] != "public" {
		t.Fatalf("调用方原始 map 被修改: %+v", firstDefn)
	}
}

func TestPersistRejectsCallbackBeforeIOAndNaturalKeyConflict(t *testing.T) {
	store := nativeStore(t)
	svc, err := NewService(store, KindSchema, nil)
	if err != nil {
		t.Fatal(err)
	}
	defn := userDefn("a")
	defn["compute"] = map[string]any{"fn": func() {}}
	if _, err := svc.Persist(context.Background(), defn, testOptions()); err == nil {
		t.Fatal("callback definition must be rejected")
	}
	clean := userDefn("a")
	if _, err := svc.Persist(context.Background(), clean, testOptions()); err != nil {
		t.Fatal(err)
	}
	row := Row{
		ID: DefID("t1", "test", "User", 1), Tenant: "t1", Env: "test", Name: "User",
		Version: 1, Defn: clean, Status: "active",
	}
	data, err := rowToDoc(row)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Insert(context.Background(), SchemaTable, data, &gostore.Context{Internal: true}); err == nil {
		t.Fatal("duplicate natural key must surface a storage error")
	}
}

func TestRollbackAppendsVersionAndLeavesHistoryUntouched(t *testing.T) {
	store := nativeStore(t)
	svc, err := NewService(store, KindSchema, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	opts := testOptions()
	if _, err := svc.Persist(ctx, userDefn("a"), opts); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Persist(ctx, userDefn("b"), opts); err != nil {
		t.Fatal(err)
	}
	rolled, err := svc.Rollback(ctx, RollbackQuery{
		Tenant: "t1", Env: "test", Name: "User", Version: 1, Actor: "ops",
	})
	if err != nil {
		t.Fatalf("rollback: %v", err)
	}
	if rolled.Version != 3 || rolled.Defn["fields"].(map[string]any)["title"].(map[string]any)["default"] != "a" {
		t.Fatalf("rollback row = %+v", rolled)
	}
	rows, err := svc.List(ctx, ListQuery{Tenant: "t1", Env: "test", Name: "User"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || rows[2].Version != 1 || rows[2].Defn["fields"].(map[string]any)["title"].(map[string]any)["default"] != "a" {
		t.Fatalf("history was mutated: %+v", rows)
	}
	if _, err := svc.Rollback(ctx, RollbackQuery{Tenant: "t1", Env: "test", Name: "User", Version: 99}); err == nil {
		t.Fatal("missing rollback version must fail")
	} else {
		var metaErr *MetaDefError
		if !errors.As(err, &metaErr) || metaErr.Error() != "metadef: 版本不存在 User@99" {
			t.Fatalf("unexpected error: %v", err)
		}
	}
}
