package gostore

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	_ "modernc.org/sqlite"
)

func TestNamedSQLiteSourceRoutesToSeparateDatabase(t *testing.T) {
	s := freshStore(t)
	otherDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	otherDB.SetMaxOpenConns(1)
	defer otherDB.Close()
	if err := otherDB.Ping(); err != nil {
		t.Fatal(err)
	}
	if err := s.Register(sourceSchema("RemoteSQL", "lite1")); err != nil {
		t.Fatal(err)
	}
	def := s.definitions["RemoteSQL"]
	statements, err := CreateTableStatementsForBackend("sqlite", def, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range statements {
		if _, err := otherDB.Exec(statement); err != nil {
			t.Fatalf("DDL %s: %v", statement, err)
		}
	}
	source, err := NewSQLSource(s, "sqlite", otherDB)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterSource("lite1", source); err != nil {
		t.Fatal(err)
	}
	doc, err := s.Upsert(context.Background(), "RemoteSQL", map[string]any{"_id": "r1"}, map[string]any{"_id": "r1", "title": "named"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if doc["title"] != "named" {
		t.Fatalf("unexpected doc: %+v", doc)
	}
	var count int
	if err := otherDB.QueryRow(`SELECT COUNT(*) FROM remote_sql`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("named database row count=%d", count)
	}
	var defaultCount int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM user`).Scan(&defaultCount); err != nil {
		t.Fatal(err)
	}
	if defaultCount != 0 {
		t.Fatalf("default database was touched: %d", defaultCount)
	}
}

func TestNamedSQLSourceSavepointRollsBackOnlyInner(t *testing.T) {
	s := freshStore(t)
	otherDB, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	otherDB.SetMaxOpenConns(1)
	defer otherDB.Close()
	if _, err := otherDB.Exec(`CREATE TABLE item (_id TEXT PRIMARY KEY, title TEXT)`); err != nil {
		t.Fatal(err)
	}
	source, err := NewSQLSource(s, "sqlite", otherDB)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterSource("lite1", source); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	sentinel := errors.New("rollback inner")
	err = s.RunAtomicSource(ctx, "lite1", func(txCtx context.Context) error {
		tx := txSQLFromSource(txCtx)
		if _, err := tx.ExecContext(txCtx, `INSERT INTO item VALUES ('outer','ok')`); err != nil {
			return err
		}
		if err := s.RunAtomicSource(txCtx, "lite1", func(inner context.Context) error {
			innerTx := txSQLFromSource(inner)
			if _, err := innerTx.ExecContext(inner, `INSERT INTO item VALUES ('inner','bad')`); err != nil {
				return err
			}
			return sentinel
		}); !errors.Is(err, sentinel) {
			t.Fatalf("inner error=%v", err)
		}
		_, err := tx.ExecContext(txCtx, `INSERT INTO item VALUES ('after','ok')`)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := otherDB.Query(`SELECT _id FROM item ORDER BY _id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if len(ids) != 2 || ids[0] != "after" || ids[1] != "outer" {
		t.Fatalf("savepoint result ids=%v", ids)
	}
}

func txSQLFromSource(ctx context.Context) *sql.Tx {
	state := sourceTxFrom(ctx)
	if state == nil {
		return nil
	}
	active, _ := state.tx.(*sqlSourceTx)
	if active == nil {
		return nil
	}
	return active.tx
}
