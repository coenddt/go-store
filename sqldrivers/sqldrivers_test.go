package sqldrivers

import (
	"context"
	"testing"
	"time"
)

func TestGroupIndexesKeepsPhysicalOrderAndDirections(t *testing.T) {
	rows := []map[string]any{
		{"table": "note", "name": "idx_note_status_title", "unique": int64(0), "column": "status", "direction": "A"},
		{"table": "note", "name": "idx_note_status_title", "unique": int64(0), "column": "title", "direction": "D"},
		{"table": "note", "name": "idx_note_status_title", "unique": int64(0), "column": "views", "direction": int64(1)},
	}
	got := groupIndexes(rows, "unique", false)
	if len(got) != 1 {
		t.Fatalf("groups=%d want 1", len(got))
	}
	columns := got[0]["columns"].([]any)
	directions := got[0]["directions"].([]any)
	if len(columns) != 3 || columns[0] != "status" || columns[1] != "title" || columns[2] != "views" {
		t.Fatalf("ordered columns=%v", columns)
	}
	want := []any{int64(1), int64(-1), int64(-1)}
	if len(directions) != len(want) {
		t.Fatalf("directions=%v", directions)
	}
	for i := range want {
		if directions[i] != want[i] {
			t.Fatalf("directions=%v want=%v", directions, want)
		}
	}
}

func TestNormalizeIndexDirectionRejectsUnknown(t *testing.T) {
	cases := []struct {
		raw  any
		want any
	}{
		{"A", int64(1)}, {"ASC", int64(1)}, {"D", int64(-1)}, {"DESC", int64(-1)},
		{int64(0), int64(1)}, {int64(1), int64(-1)}, {int(1), int64(-1)},
		{"UNKNOWN", nil}, {nil, nil},
	}
	for _, tc := range cases {
		if got := normalizeIndexDirection(tc.raw); got != tc.want {
			t.Fatalf("normalizeIndexDirection(%v)=%v want %v", tc.raw, got, tc.want)
		}
	}
}

func TestOpenRejectsUnknownAndMissingDSN(t *testing.T) {
	if _, err := Open(context.Background(), Options{Backend: "mongo", DSN: "x"}); err == nil {
		t.Fatal("mongo must not be silently treated as SQL")
	}
	if _, err := Open(context.Background(), Options{Backend: "mysql"}); err == nil {
		t.Fatal("empty DSN must fail")
	}
}

func TestOpenUnreachableFailsWithinTimeout(t *testing.T) {
	if testing.Short() {
		t.Skip("[环境依赖] network timeout test: 本机不可达 PG 端口连接超时验证，-short 下跳过")
	}
	_, err := Open(context.Background(), Options{
		Backend: "postgres", DSN: "postgres://127.0.0.1:1/never?sslmode=disable&connect_timeout=1",
		PingTimeout: 1500 * time.Millisecond,
	})
	if err == nil {
		t.Fatal("unreachable backend must return connection error")
	}
}
