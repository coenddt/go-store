package gostore

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func TestCreateIndexesUsesDefinitionSQLiteDialect(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "indexes.db")
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	defn := map[string]any{
		"name": "IndexedUser", "collection": "indexed_user",
		"fields": map[string]any{"displayName": map[string]any{"type": "string"}},
	}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	stmts, err := CreateTableStatements(defn)
	if err != nil {
		t.Fatal(err)
	}
	conn, release, err := s.executor(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range stmts {
		if _, err := conn.ExecContext(context.Background(), stmt); err != nil {
			release()
			t.Fatal(err)
		}
	}
	release()
	indexes := []map[string]any{{"keys": map[string]any{"displayName": float64(-1)}, "unique": true}}
	if err := s.CreateIndexes(context.Background(), defn, indexes); err != nil {
		t.Fatal(err)
	}
	rows, err := s.db.Query(`PRAGMA index_list('indexed_user')`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	found := false
	for rows.Next() {
		var seq int
		var name string
		var unique int
		var origin, partial any
		if err := rows.Scan(&seq, &name, &unique, &origin, &partial); err != nil {
			t.Fatal(err)
		}
		if name == "idx_indexed_user_display_name" && unique == 1 {
			found = true
		}
	}
	if !found {
		t.Fatal("唯一 DESC 索引未创建")
	}
}

func TestCreateIndexesNamedSourceMustBeRegistered(t *testing.T) {
	s := freshStore(t)
	defn := map[string]any{"name": "External", "datasource": "missing", "collection": "external"}
	err := s.CreateIndexes(context.Background(), defn, []map[string]any{{"keys": map[string]any{"name": 1}}})
	if err == nil || !strings.Contains(err.Error(), "ERR_DATASOURCE_NOT_REGISTERED") {
		t.Fatalf("未注册源必须 fail-closed: %v", err)
	}
}

type fakeIndexSource struct {
	existing []string
	created  []fakeIndex
	listErr  error
	failName string
}

type fakeIndex struct {
	collection string
	database   string
	keys       []IndexKey
	options    map[string]any
}

func (f *fakeIndexSource) Kind() string { return "mongodb" }
func (f *fakeIndexSource) ExecuteCommand(context.Context, json.RawMessage) (*SourceResult, error) {
	return &SourceResult{}, nil
}
func (f *fakeIndexSource) BeginTransaction(context.Context, string) (SourceTransaction, error) {
	return nil, nil
}
func (f *fakeIndexSource) ListIndexNames(context.Context, string, string) ([]string, error) {
	return f.existing, f.listErr
}
func (f *fakeIndexSource) CreateIndex(_ context.Context, collection, database string, keys []IndexKey, options map[string]any) error {
	name := mongoIndexName(keys)
	if name == f.failName {
		return errors.New("create rejected")
	}
	f.created = append(f.created, fakeIndex{collection, database, keys, options})
	return nil
}

func TestEnsureIndexesIdempotentAndContinuesAfterCreateFailure(t *testing.T) {
	s := freshStore(t)
	source := &fakeIndexSource{existing: []string{"userId_1"}}
	if err := s.RegisterSource("mongo", source); err != nil {
		t.Fatal(err)
	}
	defn := map[string]any{
		"name": "MongoIndexed", "datasource": "mongo", "collection": "mongo_indexed", "database": "tenant",
		"fields": map[string]any{"userId": map[string]any{"type": "string"}, "tenantId": map[string]any{"type": "string"}},
		"indexes": []any{
			map[string]any{"keys": map[string]any{"userId": 1}},
			map[string]any{"keys": map[string]any{"tenantId": 1}},
		},
	}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	var events []IndexEvent
	s.IndexFeedback = func(event IndexEvent) { events = append(events, event) }
	if err := s.EnsureIndexes(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(source.created) != 1 || source.created[0].keys[0].Field != "tenantId" {
		t.Fatalf("已有同名 key pattern 应跳过，只创建 tenantId: %+v", source.created)
	}
	if source.created[0].database != "tenant" {
		t.Fatalf("database 必须透传: %+v", source.created[0])
	}
	source.existing = append(source.existing, mongoIndexName(source.created[0].keys))
	if err := s.EnsureIndexes(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(source.created) != 1 {
		t.Fatalf("第二次保障不应重复创建: %+v", source.created)
	}

	s2 := freshStore(t)
	s2Source := &fakeIndexSource{failName: "bad_1"}
	if err := s2.RegisterSource("mongo", s2Source); err != nil {
		t.Fatal(err)
	}
	bad := map[string]any{"name": "BadIndex", "datasource": "mongo", "collection": "bad", "fields": map[string]any{"bad": map[string]any{"type": "string"}}, "indexes": []any{map[string]any{"keys": map[string]any{"bad": 1}}}}
	good := map[string]any{"name": "GoodIndex", "datasource": "mongo", "collection": "good", "fields": map[string]any{"good": map[string]any{"type": "string"}}, "indexes": []any{map[string]any{"keys": map[string]any{"good": 1}}}}
	if err := s2.RegisterBatch([]RegisterItem{{Defn: bad}, {Defn: good}}); err != nil {
		t.Fatal(err)
	}
	var failures []IndexEvent
	s2.IndexFeedback = func(event IndexEvent) { failures = append(failures, event) }
	if err := s2.EnsureIndexes(context.Background()); err != nil {
		t.Fatalf("单项创建失败不应阻断其他 schema: %v", err)
	}
	if len(failures) != 1 || failures[0].Type != "index_create_failed" {
		t.Fatalf("失败必须反馈: %+v", failures)
	}
	if len(s2Source.created) != 1 || s2Source.created[0].collection != "good" {
		t.Fatalf("失败后应继续 good: %+v", s2Source.created)
	}
}

func TestRegisterStripsIndexKeyOrderWithoutMutatingHostDefinition(t *testing.T) {
	s := freshStore(t)
	index := map[string]any{
		"keys":      map[string]any{"tenantId": 1, "displayName": 1},
		"_keyOrder": []string{"tenantId", "displayName"},
	}
	defn := map[string]any{
		"name": "OrderedIndex", "collection": "ordered_index",
		"fields": map[string]any{
			"tenantId":    map[string]any{"type": "string"},
			"displayName": map[string]any{"type": "string"},
		},
		"indexes": []any{index},
	}
	if err := s.Register(defn); err != nil {
		t.Fatalf("宿主扩展 _keyOrder 不得进入 core: %v", err)
	}
	coreDefn := coreRegistrationDefn(defn)
	rawIndexes := coreDefn["indexes"].([]any)
	if _, exists := rawIndexes[0].(map[string]any)["_keyOrder"]; exists {
		t.Fatal("发给 core 的索引仍包含 _keyOrder")
	}
	if _, exists := index["_keyOrder"]; !exists {
		t.Fatal("剥离 core 入参时不得修改宿主缓存中的原始定义")
	}
	order := indexKeyOrder(index, index["keys"].(map[string]any))
	if len(order) != 2 || order[0] != "tenantId" || order[1] != "displayName" {
		t.Fatalf("宿主索引顺序丢失: %v", order)
	}

	typed := coreRegistrationIndexes([]map[string]any{index}).([]map[string]any)
	if _, exists := typed[0]["_keyOrder"]; exists {
		t.Fatal("[]map 形式的索引也必须剥离 _keyOrder")
	}
}

func TestEnsureIndexesListFailureFailsFast(t *testing.T) {
	s := freshStore(t)
	listErr := errors.New("connection lost")
	source := &fakeIndexSource{listErr: listErr}
	_ = s.RegisterSource("mongo", source)
	defn := map[string]any{"name": "ListFail", "datasource": "mongo", "collection": "list_fail", "fields": map[string]any{"name": map[string]any{"type": "string"}}, "indexes": []any{map[string]any{"keys": map[string]any{"name": 1}}}}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureIndexes(context.Background()); !errors.Is(err, listErr) {
		t.Fatalf("列出索引的连接/程序错误必须上抛: %v", err)
	}
}
