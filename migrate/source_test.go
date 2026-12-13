package migrate

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	gostore "github.com/coenddt/go-store"
	_ "modernc.org/sqlite"
)

func TestMigrateNamedSourceCreatesTablesAndVersionHistoryThere(t *testing.T) {
	st := openStore(t)
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	source, err := gostore.NewSQLSource(st, "sqlite", db)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.RegisterSource("lite1", source); err != nil {
		t.Fatal(err)
	}
	defn := map[string]any{"name": "Note", "fields": map[string]any{"title": "string"}}
	opts := Options{
		Backend: "sqlite", Source: "lite1", Tenant: "t", Env: "test",
		Defs: map[string]map[string]any{"Note": defn}, OldDefs: map[string]map[string]any{},
		Context: internal(),
	}
	result, err := Migrate(context.Background(), st, opts)
	if err != nil || len(result.Applied) != 1 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	assertSQLiteTableCount(t, db, "note", 1)
	assertSQLiteTableCount(t, db, "__schemaMigration", 1)
	for _, table := range []string{"note", "__schemaMigration"} {
		rows, err := st.RawQuery(context.Background(),
			`SELECT COUNT(*) AS count FROM sqlite_master WHERE type='table' AND name=?`, table)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 1 || rows[0]["count"] != int64(0) {
			t.Fatalf("default 库不应出现 %s: %+v", table, rows)
		}
	}

	opts.OldDefs = nil
	again, err := Migrate(context.Background(), st, opts)
	if err != nil || len(again.Skipped) != 1 || again.Skipped[0].Reason != "unchanged" {
		t.Fatalf("second with source introspection=%+v err=%v", again, err)
	}
	missingSource := "missing-lite"
	missingCtx := gostore.WithRouteOverride(context.Background(), gostore.RouteOverride{Source: &missingSource})
	if _, err := st.Introspect(missingCtx, "", ""); err == nil || !strings.Contains(err.Error(), "拒绝 introspect 回落默认库") {
		t.Fatalf("missing source introspect must fail closed: %v", err)
	}
}

func TestMigrateSQLSourceWithoutDefaultSQL(t *testing.T) {
	for _, sourceName := range []string{"lite-only", gostore.DefaultSource} {
		t.Run(sourceName, func(t *testing.T) {
			st, err := gostore.NewCoreStore("mongodb")
			if err != nil {
				t.Skipf("[环境依赖] FFI unavailable: %v", err)
			}
			t.Cleanup(func() { _ = st.Close() })
			db, err := sql.Open("sqlite", ":memory:")
			if err != nil {
				t.Fatal(err)
			}
			db.SetMaxOpenConns(1)
			t.Cleanup(func() { _ = db.Close() })
			source, err := gostore.NewSQLSource(st, "sqlite", db)
			if err != nil {
				t.Fatal(err)
			}
			if err := st.RegisterSource(sourceName, source); err != nil {
				t.Fatal(err)
			}
			defn := map[string]any{
				"name": "Note", "fields": map[string]any{"title": "string"},
				"indexes": []any{map[string]any{"keys": map[string]any{"title": 1}}},
			}
			opts := Options{
				Backend: "sqlite", Source: sourceName, Tenant: "t", Env: "test",
				Defs: map[string]map[string]any{"Note": defn}, OldDefs: map[string]map[string]any{},
				Context: internal(),
			}
			result, err := Migrate(context.Background(), st, opts)
			if err != nil || len(result.Applied) != 1 {
				t.Fatalf("result=%+v err=%v", result, err)
			}
			opts.OldDefs = nil
			again, err := Migrate(context.Background(), st, opts)
			if err != nil || len(again.Skipped) != 1 || again.Skipped[0].Reason != "unchanged" {
				t.Fatalf("second=%+v err=%v", again, err)
			}
		})
	}
}

func assertSQLiteTableCount(t *testing.T, db *sql.DB, table string, want int) {
	t.Helper()
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, table).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != want {
		t.Fatalf("table %s count=%d want %d", table, count, want)
	}
}

func TestMigrateDatabaseNamespaceRealAttachedSQLite(t *testing.T) {
	st, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "tenant.db")
	t.Cleanup(func() { _ = st.Close() })
	attach := "ATTACH DATABASE '" + strings.ReplaceAll(path, "'", "''") + "' AS tenant"
	if err := st.ExecStatements(ctx, []string{attach}); err != nil {
		t.Fatal(err)
	}
	base := map[string]any{
		"name": "Note", "collection": "note", "archive": false, "timestamps": false,
		"fields":  map[string]any{"title": "string", "status": "string"},
		"indexes": []any{map[string]any{"keys": map[string]any{"status": 1}}},
	}
	opts := Options{
		Backend: "sqlite", Database: "tenant", Tenant: "t", Env: "test",
		Defs: map[string]map[string]any{"Note": base}, OldDefs: map[string]map[string]any{},
		Context: internal(),
	}
	first, err := Migrate(ctx, st, opts)
	if err != nil || len(first.Applied) != 1 {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	assertRawCount(t, st, `tenant.sqlite_master`, "note", 1)
	assertRawCount(t, st, `tenant.sqlite_master`, "__schemaMigration", 1)
	assertRawCount(t, st, `main.sqlite_master`, "note", 0)
	assertRawCount(t, st, `main.sqlite_master`, "__schemaMigration", 0)
	assertRawCount(t, st, `tenant.sqlite_master`, "idx_note_status", 1)

	// nil OldDefs exercises attached-database introspection before the hash gate.
	opts.OldDefs = nil
	second, err := Migrate(ctx, st, opts)
	if err != nil || len(second.Skipped) != 1 || second.Skipped[0].Reason != "unchanged" {
		t.Fatalf("second=%+v err=%v", second, err)
	}

	changed := cloneDef(base)
	changed["fields"] = map[string]any{"title": "string", "status": "string", "views": "int"}
	opts.Defs = map[string]map[string]any{"Note": changed}
	opts.OldDefs = nil
	third, err := Migrate(ctx, st, opts)
	if err != nil || len(third.Applied) != 1 || third.Applied[0].Version != 2 {
		t.Fatalf("third=%+v err=%v", third, err)
	}
	columns, err := st.RawQuery(ctx, `PRAGMA tenant.table_info(note)`)
	if err != nil {
		t.Fatal(err)
	}
	foundViews := false
	for _, column := range columns {
		if column["name"] == "views" {
			foundViews = true
		}
	}
	if !foundViews {
		t.Fatalf("attached note 缺少 views: %+v", columns)
	}
	introspected, err := st.Introspect(ctx, "tenant", "")
	if err != nil {
		t.Fatal(err)
	}
	foundIntrospectedViews := false
	for _, column := range introspected.Columns {
		if column["table"] == "note" && column["name"] == "views" {
			foundIntrospectedViews = true
		}
	}
	if !foundIntrospectedViews {
		t.Fatalf("Introspect 未读取 attached note.views: %+v", introspected.Columns)
	}
	history, err := st.RawQuery(ctx, `SELECT version FROM tenant.__schemaMigration ORDER BY version`)
	if err != nil || len(history) != 2 {
		t.Fatalf("history=%+v err=%v", history, err)
	}
	if _, persisted := base["database"]; persisted {
		t.Fatalf("Migrate 修改了调用方定义: %+v", base)
	}
	if err := st.Register(changed); err != nil {
		t.Fatal(err)
	}
	database := "tenant"
	routedCtx := gostore.WithRouteOverride(ctx, gostore.RouteOverride{Database: &database})
	if _, err := st.Insert(routedCtx, "Note", map[string]any{"_id": "note-1", "title": "a", "status": "new", "views": 1}, internal()); err != nil {
		t.Fatalf("insert into attached database: %v", err)
	}
	docs, err := st.Query(routedCtx, `Note($condition:@c){_id,title,views}`, map[string]any{"c": map[string]any{"title": "a"}}, internal())
	if err != nil || len(docs) != 1 || fmt.Sprint(docs[0]["views"]) != "1" {
		t.Fatalf("routed query docs=%+v err=%v", docs, err)
	}
	assertRawCount(t, st, `main.sqlite_master`, "note", 0)
}

func assertRawCount(t *testing.T, st *gostore.Store, master, name string, want int64) {
	t.Helper()
	rows, err := st.RawQuery(context.Background(),
		`SELECT COUNT(*) AS count FROM `+master+` WHERE type IN ('table','index') AND name=?`, name)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0]["count"] != want {
		t.Fatalf("%s name=%s rows=%+v want=%d", master, name, rows, want)
	}
}

func TestSQLiteIndexExistsRequiresExactPhysicalMatch(t *testing.T) {
	declared := map[string]any{"keys": map[string]any{"status": 1}}
	name, columns, directions, unique, err := gostore.PlainIndexSignature("sqlite", "note", declared)
	if err != nil {
		t.Fatal(err)
	}
	actual := map[string]any{
		"table": "note", "name": name, "columns": []any{columns[0]},
		"directions": []any{directions[0]}, "unique": 0,
	}
	existing := map[string]map[string]any{name: actual}
	if !exactIndexExists("sqlite", "note", declared, existing) || unique {
		t.Fatalf("exact index should match: name=%s unique=%v actual=%+v", name, unique, actual)
	}
	desc := cloneDefinition(actual)
	desc["directions"] = []any{"-1"}
	if exactIndexExists("sqlite", "note", declared, map[string]map[string]any{name: desc}) {
		t.Fatal("direction mismatch must not be treated as the same index")
	}
	uniq := cloneDefinition(actual)
	uniq["unique"] = 1
	if exactIndexExists("sqlite", "note", declared, map[string]map[string]any{name: uniq}) {
		t.Fatal("uniqueness mismatch must not be treated as the same index")
	}
}

func TestMariaDBIgnoredDescendingIndexMatchEmitsFeedback(t *testing.T) {
	declared := map[string]any{
		"keys":      map[string]any{"status": int64(1), "title": int64(-1)},
		"_keyOrder": []string{"status", "title"},
	}
	name, columns, _, _, err := gostore.PlainIndexSignature("mysql", "note", declared)
	if err != nil {
		t.Fatal(err)
	}
	actual := map[string]any{
		"table": "note", "name": name, "columns": []any{columns[0], columns[1]},
		"directions": []any{int64(1), int64(1)}, "unique": int64(0),
	}
	existing := map[string]map[string]any{name: actual}
	if exactIndexExists("mysql", "note", declared, existing) {
		t.Fatal("降序声明不应与升序物理索引精确匹配")
	}
	if !exactMariaDBIgnoredDirectionIndex("mysql", "note", declared, existing) {
		t.Fatal("MariaDB 升序物理索引应匹配被忽略的 DESC 声明")
	}
	plan := Plan{Changes: []Change{{Op: "addIndex", Name: name, Defn: declared}}}
	probe := &gostore.IntrospectRows{Indexes: []map[string]any{actual}}
	events := []map[string]any{}
	kept := dropExistingMatchingIndexChanges("mysql", "note", plan, probe, false, func(event map[string]any) {
		events = append(events, event)
	})
	if len(kept.Changes) != 1 || len(events) != 0 {
		t.Fatalf("未启用 MariaDB 归一化时必须保留 DDL: changes=%d events=%d", len(kept.Changes), len(events))
	}
	dropped := dropExistingMatchingIndexChanges("mysql", "note", plan, probe, true, func(event map[string]any) {
		events = append(events, event)
	})
	if len(dropped.Changes) != 0 || len(events) != 1 || events[0]["code"] != "INDEX_DIRECTION_IGNORED" {
		t.Fatalf("MariaDB 匹配后应跳过并显式反馈: changes=%d events=%+v", len(dropped.Changes), events)
	}
}

func TestCreateIndexesUsesTrustedRouteOverDefinitionSource(t *testing.T) {
	st, err := gostore.NewCoreStore("mongodb")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	source, err := gostore.NewSQLSource(st, "sqlite", db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE note (_id TEXT PRIMARY KEY, title TEXT)`); err != nil {
		t.Fatal(err)
	}
	if err := st.RegisterSource("index-target", source); err != nil {
		t.Fatal(err)
	}
	target := "index-target"
	ctx := gostore.WithRouteOverride(context.Background(), gostore.RouteOverride{Source: &target})
	defn := map[string]any{"name": "Note", "collection": "note"}
	if err := st.CreateIndexes(ctx, defn, []map[string]any{{"keys": map[string]any{"title": 1}}}); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_note_title'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("route source index count=%d err=%v", count, err)
	}
	if _, err := db.Exec(`DROP INDEX idx_note_title`); err != nil {
		t.Fatal(err)
	}
	defn["datasource"] = "index-target"
	if err := st.CreateIndexes(context.Background(), defn, []map[string]any{{"keys": map[string]any{"title": 1}}}); err != nil {
		t.Fatalf("definition datasource without route: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_note_title'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("definition source index count=%d err=%v", count, err)
	}
	missing := "missing-index-target"
	missingCtx := gostore.WithRouteOverride(context.Background(), gostore.RouteOverride{Source: &missing})
	if err := st.CreateIndexes(missingCtx, defn, []map[string]any{{"keys": map[string]any{"title": 1}}}); err == nil {
		t.Fatal("unregistered route source must not create indexes on default")
	}
}

func TestMigrationVersionTableUsesTargetBackendDialect(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			defn := withMigrationNamespace(migrationDefn, Options{Database: "tenant", Schema: "app"})
			stmts, err := gostore.CreateTableStatementsForBackend(backend, defn, true)
			if err != nil || len(stmts) == 0 {
				t.Fatalf("stmts=%+v err=%v", stmts, err)
			}
			want := map[string]string{
				"sqlite":   `CREATE TABLE IF NOT EXISTS "tenant"."__schemaMigration"`,
				"mysql":    "CREATE TABLE IF NOT EXISTS `tenant`.`__schemaMigration`",
				"postgres": `CREATE TABLE IF NOT EXISTS "app"."__schemaMigration"`,
			}[backend]
			if !strings.HasPrefix(stmts[0], want) {
				t.Fatalf("version DDL=%q want prefix %q", stmts[0], want)
			}
			if backend == "postgres" && strings.Contains(stmts[0], "AUTOINCREMENT") {
				t.Fatalf("postgres 版本表含 SQLite 方言: %s", stmts[0])
			}
		})
	}
}

func TestMigrationDDLQualifiesNamespaceByBackend(t *testing.T) {
	if _, err := gostore.PhysicalName("sqlite", "note"); err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	defn := map[string]any{
		"name": "Note", "collection": "note", "archive": false,
		"fields": map[string]any{"title": "string"},
	}
	cases := []struct {
		backend  string
		database string
		schema   string
		want     string
	}{
		{backend: "mysql", database: "tenant", schema: "ignored", want: "CREATE TABLE `tenant`.`note`"},
		{backend: "postgres", database: "ignored", schema: "app", want: `CREATE TABLE "app"."note"`},
		{backend: "sqlite", database: "attached", want: `CREATE TABLE "attached"."note"`},
	}
	for _, tc := range cases {
		t.Run(tc.backend, func(t *testing.T) {
			current := withMigrationNamespace(defn, Options{Database: tc.database, Schema: tc.schema})
			statements, err := gostore.CreateTableStatementsForBackend(tc.backend, current, false)
			if err != nil || len(statements) != 1 || !strings.HasPrefix(statements[0], tc.want) {
				t.Fatalf("statements=%+v err=%v want prefix %q", statements, err, tc.want)
			}
			added, err := gostore.AddColumnStatementsForBackend(tc.backend, current, map[string]any{}, nil)
			if err != nil || len(added) != 1 {
				t.Fatalf("added=%+v err=%v", added, err)
			}
			wantAlter := strings.Replace(tc.want, "CREATE TABLE", "ALTER TABLE", 1) + " ADD COLUMN"
			if !strings.HasPrefix(added[0], wantAlter) {
				t.Fatalf("alter=%q want prefix %q", added[0], wantAlter)
			}
			if tc.backend == "sqlite" {
				sqliteAdded, err := gostore.AddColumnStatements(current, map[string]any{})
				if err != nil || len(sqliteAdded) != 2 || !strings.HasPrefix(sqliteAdded[0], wantAlter) {
					t.Fatalf("public sqlite added=%+v err=%v want prefix %q", sqliteAdded, err, wantAlter)
				}
			}
		})
	}
}
