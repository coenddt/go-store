package gostore

import (
	"context"
	"database/sql"
	"testing"

	_ "modernc.org/sqlite"
)

func newNamedClaimStore(t *testing.T, sourceName string) (*Store, *sql.DB) {
	t.Helper()
	s := newAPISchemaStore(t, []map[string]any{apiTaskSchema()})
	otherDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	otherDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = otherDB.Close() })
	def := apiTaskSchema()
	def["datasource"] = sourceName
	if err := s.Register(def); err != nil {
		t.Fatal(err)
	}
	statements, err := CreateTableStatementsForBackend("sqlite", s.definitions["ApiTask"], false)
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range statements {
		if _, err := otherDB.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	source, err := NewSQLSource(s, "sqlite", otherDB)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterSource(sourceName, source); err != nil {
		t.Fatal(err)
	}
	return s, otherDB
}

func seedNamedTasks(t *testing.T, db *sql.DB, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if _, err := db.Exec(`INSERT INTO api_task (_id,status,priority) VALUES (?, 'pending', 0)`, id); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNamedSQLiteClaimAndCASMatched(t *testing.T) {
	s, db := newNamedClaimStore(t, "lite1")
	ctx := context.Background()
	seedNamedTasks(t, db, "task_1", "task_2", "task_3")
	claimed, err := s.Claim(ctx, "ApiTask", map[string]any{"status": "pending"},
		map[string]any{"status": "running"}, ClaimOptions{Limit: 2}, &Context{Internal: true})
	if err != nil || len(claimed) != 2 {
		t.Fatalf("claimed=%+v err=%v", claimed, err)
	}
	for _, doc := range claimed {
		if doc["status"] != "running" {
			t.Fatalf("claim 未返回更新后文档: %+v", doc)
		}
	}
	cas, err := s.CompareAndSet(ctx, "ApiTask", map[string]any{"status": "pending"},
		map[string]any{"status": "stopped"}, &Context{Internal: true})
	if err != nil {
		t.Fatal(err)
	}
	if cas["matched"] != int64(1) || cas["modified"] != int64(1) {
		t.Fatalf("cas=%+v，期望 matched/modified=1", cas)
	}
}

func TestClaimRouteOverrideBindsRoutedSource(t *testing.T) {
	s, db := newNamedClaimStore(t, "lite1")
	ctx := WithRouteOverride(context.Background(), RouteOverride{Source: stringPtr("lite1")})
	seedNamedTasks(t, db, "task_1")
	claimed, err := s.Claim(ctx, "ApiTask", map[string]any{"status": "pending"},
		map[string]any{"status": "running"}, ClaimOptions{Limit: 1}, &Context{Internal: true})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("route claim=%+v err=%v", claimed, err)
	}
	var status string
	if err := db.QueryRow(`SELECT status FROM api_task WHERE _id='task_1'`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "running" {
		t.Fatalf("命名源 status=%q", status)
	}
	var defaultCount int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM api_task`).Scan(&defaultCount); err != nil {
		t.Fatal(err)
	}
	if defaultCount != 0 {
		t.Fatalf("override 误写 default: %d", defaultCount)
	}
	cas, err := s.CompareAndSet(ctx, "ApiTask", map[string]any{"status": "running"},
		map[string]any{"status": "done"}, &Context{Internal: true})
	if err != nil || cas["matched"] != int64(1) {
		t.Fatalf("route cas=%+v err=%v", cas, err)
	}
}

func stringPtr(value string) *string { return &value }
