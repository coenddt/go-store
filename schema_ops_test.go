package gostore

import (
	"strings"
	"testing"
)

func TestSchemaGetHasAndReplicaBatchDoesNotOverwritePrimary(t *testing.T) {
	s := freshStore(t)
	exists, err := s.Has("user")
	if err != nil || !exists {
		t.Fatalf("Has(user)=%v err=%v", exists, err)
	}
	exists, err = s.Has("userDeleted")
	if err != nil || !exists {
		t.Fatalf("core 派生归档应可 Has: %v err=%v", exists, err)
	}
	if _, err := s.Get("userDeleted"); err != nil {
		t.Fatalf("归档宿主镜像应存在: %v", err)
	}
	if _, err := s.Get("ghost"); err == nil {
		t.Fatal("Get 未知 schema 必须报错")
	}
	exists, err = s.Has("ghost")
	if err != nil || exists {
		t.Fatalf("Has(ghost)=%v err=%v", exists, err)
	}

	primary := map[string]any{
		"name": "LinkUser", "collection": "link_primary",
		"fields": map[string]any{"name": map[string]any{"type": "string"}},
	}
	replica := map[string]any{
		"name": "LinkUser", "collection": "link_replica", "replica": true,
		"fields": map[string]any{"name": map[string]any{"type": "string"}},
	}
	if err := s.RegisterBatch([]RegisterItem{{Defn: primary}, {Defn: replica}}); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get("LinkUser")
	if err != nil {
		t.Fatal(err)
	}
	if got["collection"] != "link_primary" {
		t.Fatalf("replica 不得覆盖主镜像: %v", got["collection"])
	}
}

func TestGenerateDDLIncludesArchiveIndexesAndDoesNotMutateDefinition(t *testing.T) {
	s := freshStore(t)
	defn := map[string]any{
		"name": "DdlUser", "collection": "ddl_user",
		"fields": map[string]any{"displayName": map[string]any{"type": "string"}},
		"indexes": []any{map[string]any{
			"keys": map[string]any{"displayName": 1}, "unique": true,
		}},
	}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	ddl, err := s.GenerateDDL("sqlite", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, fragment := range []string{
		`CREATE TABLE "ddl_user"`, `CREATE TABLE "ddl_user_deleted"`,
		`CREATE UNIQUE INDEX "idx_ddl_user_display_name" ON "ddl_user" ("display_name" ASC)`,
	} {
		if !strings.Contains(ddl, fragment) {
			t.Fatalf("DDL 缺少 %s:\n%s", fragment, ddl)
		}
	}
	fields := defn["fields"].(map[string]any)
	if _, exists := fields["_id"]; exists {
		t.Fatal("DDL 临时补 _id 不得回写调用方定义")
	}
	if _, err := s.GenerateDDL("mysql", []string{"DdlUser"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GenerateDDL("unknown", nil); err == nil {
		t.Fatal("未知后端必须拒绝")
	}
}

func TestGenerateDDLVectorIndexContract(t *testing.T) {
	s := freshStore(t)
	defn := map[string]any{
		"name": "VectorDdl", "collection": "vector_ddl",
		"fields": map[string]any{"embedding": map[string]any{"type": "vector", "dim": 3, "metric": "l2"}},
		"indexes": []any{map[string]any{
			"keys":    map[string]any{"embedding": "vector"},
			"options": map[string]any{"m": 24, "efConstruction": 80},
		}},
	}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	ddl, err := s.GenerateDDL("postgres", []string{"VectorDdl"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ddl, `USING hnsw ("embedding" vector_l2_ops) WITH (m = 24, ef_construction = 80)`) {
		t.Fatalf("PG vector DDL 错误:\n%s", ddl)
	}
	var events []DDLEvent
	s.DDLFeedback = func(event DDLEvent) { events = append(events, event) }
	sqliteDDL, err := s.GenerateDDL("sqlite", []string{"VectorDdl"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sqliteDDL, "CREATE INDEX") || len(events) != 1 || events[0].Code != "vectorIndexUnsupported" {
		t.Fatalf("SQLite 向量索引应反馈后跳过: ddl=%s events=%+v", sqliteDDL, events)
	}

	flat := map[string]any{
		"name": "FlatVector", "collection": "flat_vector",
		"fields": map[string]any{"embedding": map[string]any{"type": "vector", "dim": 3}},
		"indexes": []any{map[string]any{
			"keys": map[string]any{"embedding": "vector"}, "options": map[string]any{"method": "flat"},
		}},
	}
	statements, err := indexStatementsWithEvents("postgres", flat, definitionIndexes(flat), func(event DDLEvent) {
		events = append(events, event)
	})
	if err != nil || len(statements) != 0 {
		t.Fatalf("flat 不应建索引: %v %v", statements, err)
	}
	if len(events) != 2 || events[1].Code != "vectorIndexFlatNoIndex" {
		t.Fatalf("flat 必须反馈: %+v", events)
	}
}
