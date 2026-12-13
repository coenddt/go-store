package vector

import (
	"context"
	"errors"
	"testing"
)

func TestScanCoreExactScoreFilterAndTopK(t *testing.T) {
	rows := []map[string]any{
		{"_id": "a", "status": "published", "embedding": []any{1.0, 0.0, 0.0, 0.0}},
		{"_id": "b", "status": "published", "embedding": []any{0.8, 0.6, 0.0, 0.0}},
		{"_id": "c", "status": "published", "embedding": []any{0.0, 1.0, 0.0, 0.0}},
		{"_id": "d", "status": "archived", "embedding": []any{1.0, 0.0, 0.0, 0.0}},
	}
	command := vectorCommand("docs", 3)
	calls := 0
	exec := func(_ context.Context, candidate map[string]any) ([]map[string]any, error) {
		calls++
		pipeline := candidate["pipeline"].([]any)
		if len(pipeline) != 1 {
			t.Fatalf("candidate must only contain match: %#v", pipeline)
		}
		return []map[string]any{rows[0], rows[1], rows[2]}, nil
	}
	out, err := Scan(context.Background(), command, exec, LocalEval, 0)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || len(out) != 3 || out[0]["_id"] != "a" || out[1]["_id"] != "b" || out[2]["_id"] != "c" {
		t.Fatalf("calls=%d out=%+v", calls, out)
	}
	if _, ok := out[0]["_score"]; !ok {
		t.Fatalf("missing score: %+v", out[0])
	}
	if command["pipeline"].([]any)[0].(map[string]any)["$vectorSearch"].(map[string]any)["metric"] != "cosine" {
		t.Fatal("original command mutated")
	}
}

func TestScanOverflowAndMissingPath(t *testing.T) {
	command := vectorCommand("docs", 3)
	exec := func(context.Context, map[string]any) ([]map[string]any, error) {
		return []map[string]any{{"_id": "a"}, {"_id": "b"}}, nil
	}
	_, err := Scan(context.Background(), command, exec, LocalEval, 1)
	var overflow *ScanOverflow
	if !errors.As(err, &overflow) || overflow.CandidateRows != 2 || overflow.MaxRows != 1 {
		t.Fatalf("err=%v", err)
	}
	bad := vectorCommand("docs", 3)
	delete(bad["pipeline"].([]any)[0].(map[string]any)["$vectorSearch"].(map[string]any), "path")
	if _, err := Scan(context.Background(), bad, exec, LocalEval, 0); err == nil {
		t.Fatal("missing path must fail")
	}
}

func vectorCommand(collection string, limit int) map[string]any {
	return map[string]any{
		"kind": "aggregate", "collection": collection,
		"pipeline": []any{
			map[string]any{"$vectorSearch": map[string]any{
				"index": "vector_index", "path": "embedding", "queryVector": []any{1.0, 0.0, 0.0, 0.0},
				"numCandidates": 30, "limit": limit, "metric": "cosine", "filter": map[string]any{"status": "published"},
			}},
			map[string]any{"$addFields": map[string]any{"_score": map[string]any{"$meta": "vectorSearchScore"}}},
		},
	}
}
