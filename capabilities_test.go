package gostore

import (
	"context"
	"encoding/json"
	"testing"
)

func TestVectorCapabilityCoreMatrix(t *testing.T) {
	s := freshStore(t)
	cases := []struct {
		backend       string
		native, atlas bool
		wantBackend   string
		supported     bool
		nativeFlag    bool
		maxDim        int
	}{
		{"sqlite", false, false, "sqlite", true, false, 16000},
		{"mysql", false, false, "mysql", true, false, 16000},
		{"postgres", true, false, "pgvector", true, true, 2000},
		{"postgres", false, false, "pgvector", false, false, 0},
		{"mongodb", false, false, "mongo", true, false, 16000},
		{"mongodb", false, true, "atlas", true, true, 4096},
		{"unknown", false, false, "unknown", false, false, 0},
	}
	for _, tc := range cases {
		got, err := s.vectorCapability(tc.backend, tc.native, tc.atlas)
		if err != nil {
			t.Fatalf("%s: %v", tc.backend, err)
		}
		if got.Backend != tc.wantBackend || got.Supported != tc.supported || got.Native != tc.nativeFlag || got.MaxDim != tc.maxDim {
			t.Fatalf("%s got=%+v", tc.backend, got)
		}
	}
}

func TestCapabilitiesUnknownSourceFeedback(t *testing.T) {
	s := freshStore(t)
	var events []CapabilityEvent
	s.CapabilityFeedback = func(event CapabilityEvent) { events = append(events, event) }
	got, err := s.Capabilities(context.Background(), "missing")
	if err != nil {
		t.Fatal(err)
	}
	if got.Vector.Supported || got.Vector.Backend != "unknown" {
		t.Fatalf("unknown source 不得猜测能力: %+v", got)
	}
	if len(events) != 1 || events[0].Code != "capabilityUnknownSource" {
		t.Fatalf("unknown source 必须反馈: %+v", events)
	}
}

func TestCapabilitiesMongoAtlasDeclaration(t *testing.T) {
	s := freshStore(t)
	source := &capabilityMongoSource{}
	if err := s.RegisterSource("mongo", source); err != nil {
		t.Fatal(err)
	}
	defn := map[string]any{
		"name": "VectorDoc", "datasource": "mongo", "collection": "vector_doc", "fields": map[string]any{"embedding": map[string]any{"type": "vector", "dim": 3}},
		"indexes": []any{map[string]any{"keys": map[string]any{"embedding": "vector"}, "options": map[string]any{"indexName": "vector_index"}}},
	}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	got, err := s.Capabilities(context.Background(), "mongo")
	if err != nil {
		t.Fatal(err)
	}
	if got.Vector.Backend != "atlas" || !got.Vector.Native || got.Vector.MaxDim != 4096 {
		t.Fatalf("Atlas 声明探测错误: %+v", got)
	}
}

type capabilityMongoSource struct{}

func (*capabilityMongoSource) Kind() string { return "mongodb" }
func (*capabilityMongoSource) ExecuteCommand(context.Context, json.RawMessage) (*SourceResult, error) {
	return &SourceResult{}, nil
}
func (*capabilityMongoSource) BeginTransaction(context.Context, string) (SourceTransaction, error) {
	return nil, nil
}
