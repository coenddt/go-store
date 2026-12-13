package vector

import (
	"context"
	"testing"

	gostore "github.com/coenddt/go-store"
	"github.com/coenddt/go-store/degraded"
)

func TestGQLNearSQLiteEndToEnd(t *testing.T) {
	st, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	defer st.Close()
	defn := map[string]any{
		"name": "VsDoc", "idPrefix": "vs",
		"fields": map[string]any{
			"title": "string", "status": "string",
			"embedding": map[string]any{"type": "vector", "dim": 4, "metric": "cosine"},
		},
	}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, row := range []map[string]any{
		{"_id": "vs_a", "title": "Alpha", "status": "published", "embedding": []any{1.0, 0.0, 0.0, 0.0}},
		{"_id": "vs_b", "title": "Beta", "status": "published", "embedding": []any{0.8, 0.6, 0.0, 0.0}},
		{"_id": "vs_c", "title": "Gamma", "status": "published", "embedding": []any{0.0, 1.0, 0.0, 0.0}},
		{"_id": "vs_d", "title": "Archived", "status": "archived", "embedding": []any{1.0, 0.0, 0.0, 0.0}},
	} {
		if _, err := st.Insert(ctx, "VsDoc", row, &gostore.Context{Internal: true}); err != nil {
			t.Fatal(err)
		}
	}
	status, err := degraded.WithRequest(ctx, func(requestCtx context.Context) error {
		rows, queryErr := st.Query(requestCtx, "VsDoc($condition:@c0){_id,title,_score}", map[string]any{
			"c0": map[string]any{"status": "published", "embedding": map[string]any{
				"$near": map[string]any{"$vector": []any{1.0, 0.0, 0.0, 0.0}, "$limit": 3},
			}},
		}, &gostore.Context{Internal: true})
		if queryErr != nil {
			return queryErr
		}
		if len(rows) != 3 || rows[0]["_id"] != "vs_a" || rows[1]["_id"] != "vs_b" || rows[2]["_id"] != "vs_c" {
			t.Fatalf("rows=%+v", rows)
		}
		if _, ok := rows[0]["_score"]; !ok {
			t.Fatalf("score missing: %+v", rows[0])
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !status.Degraded || len(status.Events) != 1 || status.Events[0]["code"] != "vectorDegraded" {
		t.Fatalf("degraded status=%+v", status)
	}
}
