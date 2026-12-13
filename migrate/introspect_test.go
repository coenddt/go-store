package migrate

import (
	"context"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func TestMigrateIntrospectsSQLiteAndAddsColumnWithoutOldDefs(t *testing.T) {
	st := openStore(t)
	ctx := context.Background()
	actx := internal()
	if err := st.ExecStatements(ctx, []string{`CREATE TABLE "probe_note" ("_id" TEXT PRIMARY KEY, "title" TEXT)`}); err != nil {
		t.Fatal(err)
	}
	defn := map[string]any{
		"name": "ProbeNote", "collection": "probe_note", "idPrefix": "pn", "timestamps": false,
		"fields": map[string]any{"title": "string", "views": "int"},
	}
	warnings := []map[string]any{}
	result, err := Migrate(ctx, st, Options{
		Backend: "sqlite", Defs: map[string]map[string]any{"ProbeNote": defn},
		Tenant: "t", Env: "test", Context: actx,
		Feedback: func(event map[string]any) { warnings = append(warnings, event) },
	})
	if err != nil || len(result.Applied) != 1 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if len(warnings) != 1 || warnings[0]["code"] != "migrationAutoAddBuiltinColumns" {
		t.Fatalf("warnings=%+v", warnings)
	}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Insert(ctx, "ProbeNote", map[string]any{"_id": "pn_1", "title": "a", "views": 3}, actx); err != nil {
		t.Fatalf("migrated column not writable: %v", err)
	}
	columns, err := st.RawQuery(ctx, `PRAGMA table_info("probe_note_deleted")`)
	if err != nil {
		t.Fatal(err)
	}
	foundDeleted := false
	for _, column := range columns {
		if column["name"] == "deleted_at" {
			foundDeleted = true
		}
	}
	if !foundDeleted {
		t.Fatalf("archive table lacks deleted_at: %+v", columns)
	}
}

func TestMigrationDialectStatementsMySQLAndPostgres(t *testing.T) {
	defn := map[string]any{
		"name": "SqlNote", "collection": "sql_note", "timestamps": false,
		"fields": map[string]any{"title": "string", "views": "long"},
	}
	for _, backend := range []string{"mysql", "postgres"} {
		statements, err := gostore.CreateTableStatementsForBackend(backend, defn, false)
		if err != nil || len(statements) < 2 {
			t.Fatalf("%s statements=%v err=%v", backend, statements, err)
		}
	}
	withScore := cloneDef(defn)
	withScore["fields"] = map[string]any{"title": "string", "views": "long", "score": "float"}
	mysqlAdd, err := gostore.AddColumnStatementsForBackend("mysql", withScore, map[string]any{"title": true, "views": true})
	if err != nil || len(mysqlAdd) != 2 {
		t.Fatalf("mysql add=%v err=%v", mysqlAdd, err)
	}
	pgWiden, err := gostore.WidenColumnStatement("postgres", defn, "views")
	if err != nil || pgWiden == "" {
		t.Fatalf("pg widen=%q err=%v", pgWiden, err)
	}
	if _, err := gostore.WidenColumnStatement("sqlite", defn, "views"); err == nil {
		t.Fatal("sqlite widen must reject")
	}
}
