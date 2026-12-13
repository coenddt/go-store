package gostore

import (
	"context"
	"testing"

	_ "modernc.org/sqlite"
)

func TestExecAtomicZeroIDsSkipsUpdateAndKeepsMatched(t *testing.T) {
	s := freshStore(t)
	conn, err := s.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	translated := &translated{Stmts: []translatedStmt{
		{Text: `SELECT _id FROM user WHERE 1=0`},
		{Text: `UPDATE user SET name='x' WHERE _id IN (___claimed_ids___)`},
	}}
	out, err := s.execAtomicCommandTranslatedForTest(context.Background(), conn, translated)
	if err != nil {
		t.Fatal(err)
	}
	if !out.HasMatched || out.Matched != 0 || out.Changes != 0 {
		t.Fatalf("zero ids outcome=%+v", out)
	}
}

func TestExecAtomicIDsUseLockRowsAsMatched(t *testing.T) {
	s := freshStore(t)
	ctx := context.Background()
	if _, err := s.Insert(ctx, "user", map[string]any{"_id": "u1", "name": "a"}, nil); err != nil {
		t.Fatal(err)
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	translated := &translated{Stmts: []translatedStmt{
		{Text: `SELECT _id FROM user`},
		{Text: `UPDATE user SET name='b' WHERE _id IN (___claimed_ids___)`},
	}}
	out, err := s.execAtomicCommandTranslatedForTest(ctx, conn, translated)
	if err != nil {
		t.Fatal(err)
	}
	if out.Matched != 1 || !out.HasMatched {
		t.Fatalf("matched must come from locked IDs: %+v", out)
	}
}

// execAtomicCommand always translates raw JSON. This test hook keeps the SQL
// placeholder contract independently testable without claiming MySQL parity.
func (s *Store) execAtomicCommandTranslatedForTest(ctx context.Context, conn sqlExecutor, t *translated) (*execOutcome, error) {
	return s.execAtomicTranslated(ctx, conn, t)
}
