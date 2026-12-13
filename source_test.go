package gostore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
)

type fakeSource struct {
	mu       sync.Mutex
	commands []map[string]any
	results  map[string]*SourceResult
	tx       *fakeSourceTx
	begin    int
}

type fakeSourceTx struct {
	commits   int
	rollbacks int
	releases  int
}

func (f *fakeSource) ExecuteCommand(_ context.Context, raw json.RawMessage) (*SourceResult, error) {
	var cmd map[string]any
	if err := json.Unmarshal(raw, &cmd); err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.commands = append(f.commands, cmd)
	f.mu.Unlock()
	kind, _ := cmd["kind"].(string)
	if result := f.results[kind]; result != nil {
		return result, nil
	}
	switch kind {
	case "find", "aggregate":
		return &SourceResult{Docs: []map[string]any{}}, nil
	case "findOne", "findOneAndUpdate":
		return &SourceResult{}, nil
	case "countDocuments":
		return &SourceResult{Scalar: int64(0)}, nil
	case "insertOne":
		doc, _ := cmd["doc"].(map[string]any)
		return &SourceResult{Docs: []map[string]any{doc}}, nil
	case "insertMany":
		docs, _ := cmd["docs"].([]any)
		return &SourceResult{InsertedCount: int64(len(docs))}, nil
	case "updateMany":
		return &SourceResult{ModifiedCount: 1}, nil
	case "deleteMany":
		return &SourceResult{DeletedCount: 1}, nil
	default:
		return nil, errors.New("unexpected kind " + kind)
	}
}

func (f *fakeSource) Kind() string { return "mongodb" }

func (f *fakeSource) BeginTransaction(context.Context, string) (SourceTransaction, error) {
	f.begin++
	f.tx = &fakeSourceTx{}
	return f.tx, nil
}

func (t *fakeSourceTx) Commit(context.Context) error   { t.commits++; return nil }
func (t *fakeSourceTx) Rollback(context.Context) error { t.rollbacks++; return nil }
func (t *fakeSourceTx) Release()                       { t.releases++ }

func sourceSchema(name, source string) map[string]any {
	return map[string]any{
		"name": name, "collection": name, "datasource": source, "idPrefix": "r",
		"fields": map[string]any{"title": map[string]any{"type": "string"}},
		"write":  []any{"__all__"}, "read": []any{"__all__"},
	}
}

func TestShapeSourceResultNeverReturnsNilDocs(t *testing.T) {
	for _, raw := range []string{
		`{"kind":"insertMany"}`,
		`{"kind":"updateMany"}`,
		`{"kind":"deleteMany"}`,
	} {
		out, err := shapeSourceResult(json.RawMessage(raw), &SourceResult{})
		if err != nil {
			t.Fatalf("%s: %v", raw, err)
		}
		if out.Docs == nil {
			t.Fatalf("%s: Docs 必须编码为 [] 而非 null", raw)
		}
	}
}

func TestEnsureSingleAtomicSourceRejectsMixedPlanBeforeExecution(t *testing.T) {
	s := freshStore(t)
	defer s.Close()
	commands := []json.RawMessage{
		json.RawMessage(`{"source":"mongo1","kind":"findOneAndUpdate","schema":"A"}`),
		json.RawMessage(`{"source":"mongo2","kind":"find","schema":"A"}`),
	}
	if _, err := s.ensureSingleAtomicSource(context.Background(), commands); err == nil ||
		!strings.Contains(err.Error(), "PushdownUnsupportedError") ||
		!strings.Contains(err.Error(), "mongo1, mongo2") {
		t.Fatalf("mixed sources err=%v", err)
	}
	if name, err := s.ensureSingleAtomicSource(context.Background(), commands[:1]); err != nil || name != "mongo1" {
		t.Fatalf("single source name=%q err=%v", name, err)
	}
}

func TestExternalSourceRoutingAndFailClosed(t *testing.T) {
	s := freshStore(t)
	defer s.Close()
	if err := s.Register(sourceSchema("RemoteItem", "mongo1")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Query(context.Background(), "RemoteItem { _id title }", nil, nil); err == nil || !strings.Contains(err.Error(), "未在 Go 宿主注册") {
		t.Fatalf("未注册 source 必须显式失败，got %v", err)
	}
	remote := &fakeSource{results: map[string]*SourceResult{
		"find":      {Docs: []map[string]any{{"_id": "r1", "title": "remote"}}},
		"aggregate": {Docs: []map[string]any{{"_id": "r1", "title": "remote"}}},
	}}
	if err := s.RegisterSource("mongo1", remote); err != nil {
		t.Fatal(err)
	}
	rows, err := s.Query(context.Background(), "RemoteItem { _id title }", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0]["title"] != "remote" {
		t.Fatalf("远程查询结果错误: %+v; commands=%+v", rows, remote.commands)
	}
	remote.mu.Lock()
	defer remote.mu.Unlock()
	if len(remote.commands) == 0 || remote.commands[0]["source"] != "mongo1" {
		t.Fatalf("命令未按 source 路由: %+v", remote.commands)
	}
}

func TestRunAtomicSourceCommitsAndReleases(t *testing.T) {
	s := freshStore(t)
	defer s.Close()
	if err := s.Register(sourceSchema("RemoteWrite", "mongo1")); err != nil {
		t.Fatal(err)
	}
	remote := &fakeSource{results: map[string]*SourceResult{
		"findOneAndUpdate": {Docs: []map[string]any{{"_id": "fixed", "title": "x"}}},
	}}
	if err := s.RegisterSource("mongo1", remote); err != nil {
		t.Fatal(err)
	}
	err := s.RunAtomicSource(context.Background(), "mongo1", func(context.Context) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if remote.begin != 1 || remote.tx.commits != 1 || remote.tx.releases != 1 || remote.tx.rollbacks != 0 {
		t.Fatalf("外部事务生命周期错误: begin=%d tx=%+v", remote.begin, remote.tx)
	}
}

func crossSourceMutationStore(t *testing.T) (*Store, *fakeSource, *fakeSource, *[]map[string]any) {
	t.Helper()
	s := freshStore(t)
	def := sourceSchema("CrossRoot", "mongo1")
	def["relations"] = map[string]any{
		"child": map[string]any{"type": "one", "model": "CrossChild", "foreignField": "rootId"},
	}
	if err := s.Register(def); err != nil {
		t.Fatal(err)
	}
	if err := s.Register(sourceSchema("CrossChild", "mongo2")); err != nil {
		t.Fatal(err)
	}
	first, second := &fakeSource{}, &fakeSource{}
	if err := s.RegisterSource("mongo1", first); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterSource("mongo2", second); err != nil {
		t.Fatal(err)
	}
	events := &[]map[string]any{}
	s.FeedbackSink = func(_ context.Context, event map[string]any) {
		*events = append(*events, event)
	}
	return s, first, second, events
}

func TestCrossSourceMutationRunsSequentiallyWithFeedback(t *testing.T) {
	s, first, second, events := crossSourceMutationStore(t)
	defer s.Close()
	root, err := s.Mutation(context.Background(), "CrossRoot", map[string]any{
		"title": "root", "child": map[string]any{"title": "child"},
	}, nil)
	rootDoc, rootOK := root.(map[string]any)
	if err != nil || !rootOK || rootDoc["_id"] == nil {
		t.Fatalf("root=%+v err=%v", root, err)
	}
	if len(first.commands) != 1 || len(second.commands) != 1 {
		t.Fatalf("跨源步骤应顺序执行: first=%d second=%d", len(first.commands), len(second.commands))
	}
	found := false
	for _, event := range *events {
		if event["type"] == "non_atomic_write" && event["code"] == "nonAtomic" {
			found = true
		}
	}
	if !found {
		t.Fatalf("跨源 mutation 必须发出 non_atomic_write: %+v", *events)
	}
}

func TestCrossSourceMutationSessionRollsBackAndFailsClosed(t *testing.T) {
	s, first, second, _ := crossSourceMutationStore(t)
	defer s.Close()
	err := s.Session(context.Background(), func(ctx context.Context) error {
		_, err := s.Mutation(ctx, "CrossRoot", map[string]any{
			"title": "root", "child": map[string]any{"title": "child"},
		}, nil)
		return err
	})
	if err == nil {
		t.Fatal("显式 Session 写入多个数据源必须失败")
	}
	if first.tx == nil || first.tx.rollbacks != 1 || second.tx == nil || second.tx.rollbacks != 1 {
		t.Fatalf("两个已开事务都应回滚: first=%+v second=%+v", first.tx, second.tx)
	}
}

func TestMongoNestedAtomicFailureRollsBackWholeTransaction(t *testing.T) {
	s := freshStore(t)
	defer s.Close()
	remote := &fakeSource{}
	if err := s.RegisterSource("mongo1", remote); err != nil {
		t.Fatal(err)
	}
	var events []TransactionEvent
	s.TransactionFeedback = func(event TransactionEvent) { events = append(events, event) }
	sentinel := errors.New("inner failed")
	err := s.RunAtomicSource(context.Background(), "mongo1", func(ctx context.Context) error {
		return s.RunAtomicSource(ctx, "mongo1", func(context.Context) error { return sentinel })
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("原始错误被掩盖: %v", err)
	}
	if remote.tx.rollbacks != 1 || remote.tx.commits != 0 || remote.tx.releases != 1 {
		t.Fatalf("嵌套失败必须回滚整个外层事务: %+v", remote.tx)
	}
	if len(events) != 1 || events[0].Code != "nestedSavepointUnsupported" {
		t.Fatalf("嵌套降级必须显式反馈: %+v", events)
	}
}
