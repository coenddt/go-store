package gostore

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestQueryFederatedSingleSourceCoreMerge(t *testing.T) {
	s := freshStore(t)
	ctx := context.Background()
	if _, err := s.Insert(ctx, "user", map[string]any{"_id": "u1", "name": "Alice"}, nil); err != nil {
		t.Fatal(err)
	}
	rows, err := s.QueryFederated(ctx, "user { _id name }", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0]["name"] != "Alice" {
		t.Fatalf("federated rows=%+v", rows)
	}
}

func TestQueryFederatedFailsWhenSourceKindUnknown(t *testing.T) {
	s := freshStore(t)
	s.sources = map[string]CommandSource{"mystery": &kindlessSource{}}
	if _, err := s.QueryFederated(context.Background(), "user { _id }", nil, nil); err == nil {
		t.Fatal("未声明 kind 的 source 必须在规划前失败")
	}
}

type federatedFakeSource struct {
	name    string
	delay   time.Duration
	err     error
	mu      sync.Mutex
	batches [][]map[string]any
}

func (f *federatedFakeSource) Kind() string { return "mongodb" }

func (f *federatedFakeSource) ExecuteCommand(ctx context.Context, raw json.RawMessage) (*SourceResult, error) {
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if f.err != nil {
		return nil, f.err
	}
	var cmd map[string]any
	if err := json.Unmarshal(raw, &cmd); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	index := len(f.batches)
	ids := []any{"a1", "a2"}
	if filter, ok := cmd["filter"].(map[string]any); ok {
		if idFilter, ok := filter["_id"].(map[string]any); ok {
			if values, ok := idFilter["$in"].([]any); ok {
				ids = values
			}
		}
	}
	docs := make([]map[string]any, 0, len(ids))
	for _, id := range ids {
		docs = append(docs, map[string]any{"_id": id, "source": f.name, "batch": index})
	}
	f.batches = append(f.batches, docs)
	return &SourceResult{Docs: docs}, nil
}

func (f *federatedFakeSource) BeginTransaction(context.Context, string) (SourceTransaction, error) {
	return nil, errors.New("federated fake does not support transactions")
}

func TestExecuteFederatedUnitsPreservesOrderAndRunsConcurrently(t *testing.T) {
	s := freshStore(t)
	first := &federatedFakeSource{name: "one", delay: 40 * time.Millisecond}
	second := &federatedFakeSource{name: "two"}
	units := []FederatedUnit{
		{Source: "one", Mode: "single", Commands: []json.RawMessage{json.RawMessage(`{"kind":"find","source":"one","collection":"one"}`)}},
		{Source: "two", Mode: "single", Commands: []json.RawMessage{json.RawMessage(`{"kind":"find","source":"two","collection":"two"}`)}},
	}
	for name, source := range map[string]CommandSource{"one": first, "two": second} {
		if err := s.RegisterSource(name, source); err != nil {
			t.Fatal(err)
		}
	}
	results := make([][]map[string]any, 2)
	started := time.Now()
	if err := s.executeFederatedUnits(context.Background(), units, results); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed >= 70*time.Millisecond {
		t.Fatalf("两个独立 unit 应并发执行，耗时 %s", elapsed)
	}
	if len(results[0]) != 2 || results[0][0]["source"] != "one" || results[1][0]["source"] != "two" {
		t.Fatalf("结果必须按 plan.sources 同序: %+v", results)
	}
}

func TestExecuteFederatedUnitsFailsWholeBatch(t *testing.T) {
	s := freshStore(t)
	sentinel := errors.New("source exploded")
	bad := &federatedFakeSource{name: "bad", err: sentinel}
	good := &federatedFakeSource{name: "good", delay: 20 * time.Millisecond}
	for name, source := range map[string]CommandSource{"bad": bad, "good": good} {
		if err := s.RegisterSource(name, source); err != nil {
			t.Fatal(err)
		}
	}
	units := []FederatedUnit{
		{Source: "bad", Mode: "single", Commands: []json.RawMessage{json.RawMessage(`{"kind":"find","source":"bad","collection":"bad"}`)}},
		{Source: "good", Mode: "single", Commands: []json.RawMessage{json.RawMessage(`{"kind":"find","source":"good","collection":"good"}`)}},
	}
	results := make([][]map[string]any, 2)
	err := s.executeFederatedUnits(context.Background(), units, results)
	if !errors.Is(err, sentinel) {
		t.Fatalf("必须保留 source 错误，got %v", err)
	}
}

func TestExecuteFederatedUnitTwoPhaseAndEmptyIDs(t *testing.T) {
	s := freshStore(t)
	source := &federatedFakeSource{name: "child"}
	if err := s.RegisterSource("children", source); err != nil {
		t.Fatal(err)
	}
	second := `{"kind":"find","source":"children","collection":"child","filter":{"_id":{"$in":"{{phase1.ids}}"}}}`
	unit := FederatedUnit{
		Source: "children", Mode: "two_phase",
		Commands: []json.RawMessage{
			json.RawMessage(`{"kind":"find","source":"children","collection":"root"}`),
			json.RawMessage(second),
		},
		Sort: json.RawMessage(`null`),
	}
	docs, err := s.executeFederatedUnit(context.Background(), unit)
	if err != nil {
		t.Fatal(err)
	}
	if len(docs) != 2 || docs[0]["batch"] != float64(1) {
		t.Fatalf("第二阶段结果错误: %+v", docs)
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	if len(source.batches) != 2 {
		t.Fatalf("应执行两条命令，实际 %d", len(source.batches))
	}
	empty := &emptyFederatedSource{}
	if err := s.RegisterSource("empty", empty); err != nil {
		t.Fatal(err)
	}
	emptyUnit := FederatedUnit{Source: "empty", Mode: "two_phase", Commands: []json.RawMessage{
		json.RawMessage(`{"kind":"find","source":"empty","collection":"root"}`),
		json.RawMessage(second),
	}}
	docs, err = s.executeFederatedUnit(context.Background(), emptyUnit)
	if err != nil || len(docs) != 0 || empty.calls != 1 {
		t.Fatalf("空 IDs 必须直接返回且不执行第二条: docs=%v calls=%d err=%v", docs, empty.calls, err)
	}
}

type emptyFederatedSource struct{ calls int }

func (f *emptyFederatedSource) Kind() string { return "mongodb" }
func (f *emptyFederatedSource) ExecuteCommand(context.Context, json.RawMessage) (*SourceResult, error) {
	f.calls++
	return &SourceResult{Docs: []map[string]any{}}, nil
}
func (f *emptyFederatedSource) BeginTransaction(context.Context, string) (SourceTransaction, error) {
	return nil, nil
}

type kindlessSource struct{}

func (*kindlessSource) ExecuteCommand(context.Context, json.RawMessage) (*SourceResult, error) {
	return nil, nil
}
func (*kindlessSource) BeginTransaction(context.Context, string) (SourceTransaction, error) {
	return nil, nil
}
