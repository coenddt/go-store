package gostore

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestUpdateNamedSourceUsesSourceTransaction(t *testing.T) {
	s := freshStore(t)
	defer s.Close()
	if err := s.Register(sourceSchema("RemoteUpdate", "mongo1")); err != nil {
		t.Fatal(err)
	}
	remote := &fakeSource{results: map[string]*SourceResult{
		"findOneAndUpdate": {Docs: []map[string]any{{"_id": "r1", "title": "updated"}}},
	}}
	if err := s.RegisterSource("mongo1", remote); err != nil {
		t.Fatal(err)
	}
	updated, err := s.Update(context.Background(), "RemoteUpdate", map[string]any{"_id": "r1"}, map[string]any{"title": "updated"}, nil)
	if err != nil {
		t.Fatalf("命名源 Update 不得进入 default SQL 事务: %v", err)
	}
	if updated == nil || updated["_id"] != "r1" {
		t.Fatalf("updated=%+v", updated)
	}
	if remote.begin != 1 || remote.tx.commits != 1 || remote.tx.releases != 1 {
		t.Fatalf("命名源事务生命周期错误 begin=%d tx=%+v", remote.begin, remote.tx)
	}
}

func TestRegisterDoesNotAnnotateCallerDefinition(t *testing.T) {
	s := freshStore(t)
	defer s.Close()
	defn := map[string]any{
		"name": "CallerClean", "collection": "caller_clean", "timestamps": "s",
		"fields": map[string]any{"title": "string"},
	}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	if _, exists := defn["timestampUnit"]; exists {
		t.Fatalf("Register modified caller map: %+v", defn)
	}
	if got := s.nowFor("CallerClean"); got > 10_000_000_000 {
		t.Fatalf("cached clock unit was not normalized to seconds: %d", got)
	}
}

func TestTimestampSecondsAndArchiveOptOut(t *testing.T) {
	s, err := Open("sqlite::memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	defn := map[string]any{
		"name": "SecNote", "collection": "sec_note", "idPrefix": "sec",
		"timestamps": "s", "archive": true,
		"fields": map[string]any{
			"title": map[string]any{"type": "string"},
		},
		"read": []any{"__all__"}, "write": []any{"__all__"},
	}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	ddl, err := s.GenerateDDL("sqlite", []string{"SecNote", "SecNoteDeleted"})
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range splitSQLStatements(ddl) {
		if _, err := s.db.Exec(statement); err != nil {
			t.Fatalf("DDL %q: %v", statement, err)
		}
	}
	now := time.Now().Unix()
	inserted, err := s.Insert(context.Background(), "SecNote", map[string]any{"_id": "sec1", "title": "a"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	createdAt, ok := numericTimestamp(inserted["createdAt"])
	if !ok || createdAt < float64(now-2) || createdAt > float64(now+2) {
		t.Fatalf("createdAt 应为秒级，got %T %v", inserted["createdAt"], inserted["createdAt"])
	}
	stored, err := s.QueryOne(context.Background(), "SecNote($condition:@c){_id createdAt updatedAt}", map[string]any{"c": map[string]any{"_id": "sec1"}}, nil)
	if err != nil || stored == nil {
		t.Fatalf("query stored=%+v err=%v", stored, err)
	}
	assertSecondTimestamp(t, stored["createdAt"])

	skip := false
	removed, err := s.RemoveWithOptions(context.Background(), "SecNote", map[string]any{"_id": "sec1"}, nil, RemoveOptions{Archive: &skip})
	if err != nil {
		t.Fatal(err)
	}
	if removed["deletedCount"] != int64(1) || removed["archivedCount"] != int64(0) {
		t.Fatalf("archive:false 返回 %+v", removed)
	}
	var archiveCount int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM "sec_note_deleted"`).Scan(&archiveCount); err != nil {
		t.Fatal(err)
	}
	if archiveCount != 0 {
		t.Fatalf("archive:false 后归档表有 %d 条记录", archiveCount)
	}

	if _, err := s.Insert(context.Background(), "SecNote", map[string]any{"_id": "sec2", "title": "b"}, nil); err != nil {
		t.Fatal(err)
	}
	removed, err = s.Remove(context.Background(), "SecNote", map[string]any{"_id": "sec2"}, nil)
	if err != nil || removed["archivedCount"] != int64(1) {
		t.Fatalf("archive default removed=%+v err=%v", removed, err)
	}
	var deletedAt any
	var storageType, createSQL string
	if err := s.db.QueryRow(`SELECT deleted_at, typeof(deleted_at) FROM "sec_note_deleted" WHERE "_id" = 'sec2'`).Scan(&deletedAt, &storageType); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow(`SELECT sql FROM sqlite_master WHERE name = 'sec_note_deleted'`).Scan(&createSQL); err != nil {
		t.Fatal(err)
	}
	t.Logf("archive DDL=%s deletedAt=(%T)%v storage=%s", createSQL, deletedAt, deletedAt, storageType)
	if text, ok := deletedAt.(string); ok {
		if _, err := strconv.ParseInt(text, 10, 64); err != nil {
			t.Fatalf("deletedAt 非数值字符串 %q: %v", text, err)
		}
	}
	assertSecondTimestamp(t, deletedAt)
}

func splitSQLStatements(ddl string) []string {
	parts := strings.Split(ddl, ";\n\n")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func assertSecondTimestamp(t *testing.T, raw any) {
	t.Helper()
	value, ok := numericTimestamp(raw)
	if !ok {
		t.Fatalf("timestamp type %T", raw)
	}
	if value > 10_000_000_000 {
		t.Fatalf("timestamp %v 仍是毫秒", value)
	}
}

func numericTimestamp(raw any) (float64, bool) {
	switch value := raw.(type) {
	case int64:
		return float64(value), true
	case float64:
		return value, true
	case int:
		return float64(value), true
	case json.Number:
		parsed, err := value.Float64()
		return parsed, err == nil
	case string:
		parsed, err := strconv.ParseFloat(value, 64)
		return parsed, err == nil
	default:
		return 0, false
	}
}
