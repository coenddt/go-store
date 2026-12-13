package migrate

import (
	"context"
	"errors"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func TestMigrateAddTableThenAddColumnIdempotentAndVersioned(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	old := map[string]any{"name": "Note", "idPrefix": "n", "fields": map[string]any{"title": "string"}}
	current := cloneDef(old)
	current["fields"] = map[string]any{"title": "string", "views": "int"}
	result, err := Migrate(ctx, st, Options{
		Backend: "sqlite", Defs: map[string]map[string]any{"Note": current},
		OldDefs: map[string]map[string]any{}, Tenant: "t", Env: "test", Context: internal(),
	})
	if err != nil || len(result.Applied) != 1 || result.Applied[0].Version != 1 {
		t.Fatalf("first=%+v err=%v", result, err)
	}
	result, err = Migrate(ctx, st, Options{
		Backend: "sqlite", Defs: map[string]map[string]any{"Note": current},
		OldDefs: map[string]map[string]any{"Note": old}, Tenant: "t", Env: "test", Context: internal(),
	})
	if err != nil || len(result.Skipped) != 1 || result.Skipped[0].Reason != "unchanged" {
		t.Fatalf("second=%+v err=%v", result, err)
	}
	history, queryErr := st.Query(ctx, migrationModel+"($condition:@c){_id,version,hash}", map[string]any{"c": map[string]any{"tenant": "t", "env": "test", "backend": "sqlite", "name": "Note"}}, internal())
	if queryErr != nil {
		t.Fatal(queryErr)
	}
	t.Logf("history=%#v", history)
	changed := cloneDef(current)
	changed["fields"] = map[string]any{"title": "string", "views": "int", "score": "float"}
	result, err = Migrate(ctx, st, Options{
		Backend: "sqlite", Defs: map[string]map[string]any{"Note": changed},
		OldDefs: map[string]map[string]any{"Note": current}, Tenant: "t", Env: "test", Context: internal(),
	})
	if err != nil || result.Applied[0].From != 1 || result.Applied[0].To != 2 {
		t.Fatalf("third=%+v err=%v", result, err)
	}
	if err := st.Register(changed); err != nil {
		t.Fatal(err)
	}
	_, err = st.Insert(ctx, "Note", map[string]any{"title": "a", "views": 1, "score": 2.5}, internal())
	if err != nil {
		t.Fatalf("new columns not writable: %v", err)
	}
}

func TestMigrateAddsIndexAndCanonicalReorderingDoesNotReadd(t *testing.T) {
	st := openStore(t)
	base := map[string]any{"name": "Note", "fields": map[string]any{"title": "string", "status": "string"}}
	if err := st.Register(base); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTables(base); err != nil {
		t.Fatal(err)
	}
	withIndex := cloneDef(base)
	withIndex["indexes"] = []any{map[string]any{"keys": map[string]any{"status": 1, "title": -1}}}
	result, err := Migrate(context.Background(), st, Options{
		Backend: "sqlite", Defs: map[string]map[string]any{"Note": withIndex},
		OldDefs: map[string]map[string]any{"Note": base}, Context: internal(),
	})
	if err != nil || len(result.Applied) != 1 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	reordered := cloneDef(withIndex)
	reordered["indexes"] = []any{map[string]any{"keys": map[string]any{"title": -1, "status": 1}}}
	result, err = Migrate(context.Background(), st, Options{
		Backend: "sqlite", Defs: map[string]map[string]any{"Note": reordered},
		OldDefs: map[string]map[string]any{"Note": withIndex}, Context: internal(),
	})
	if err != nil || len(result.Skipped) != 1 {
		t.Fatalf("canonical same index result=%+v err=%v", result, err)
	}
}

func TestMigrateRejectsRemovedFieldAndRequiresOldDefs(t *testing.T) {
	st := openStore(t)
	old := map[string]any{"name": "Note", "fields": map[string]any{"title": "string", "old": "string"}}
	newer := map[string]any{"name": "Note", "fields": map[string]any{"title": "string"}}
	_, err := Migrate(context.Background(), st, Options{
		Backend: "sqlite", Defs: map[string]map[string]any{"Note": newer},
		OldDefs: map[string]map[string]any{"Note": old}, Context: internal(),
	})
	var unsupported *Unsupported
	if !errors.As(err, &unsupported) || len(unsupported.Errors) != 1 {
		t.Fatalf("err=%v", err)
	}
	// nil OldDefs now means physical introspection. An empty defs map succeeds;
	// an unregistered target is exercised in TestMigrateIntrospectsSQLite.
	if result, err := Migrate(context.Background(), st, Options{Backend: "sqlite", Defs: map[string]map[string]any{}}); err != nil || len(result.Applied) != 0 {
		t.Fatalf("empty defs result=%+v err=%v", result, err)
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

func internal() *gostore.Context { return &gostore.Context{Internal: true} }

func cloneDef(defn map[string]any) map[string]any {
	out := map[string]any{}
	for key, value := range defn {
		out[key] = value
	}
	return out
}
