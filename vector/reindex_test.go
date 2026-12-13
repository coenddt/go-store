package vector

import (
	"context"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func TestReindexRealSQLiteHashSkipAndForce(t *testing.T) {
	st, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	defer st.Close()
	defn := map[string]any{"name": "Doc", "idPrefix": "doc", "fields": map[string]any{
		"title": "string", "summary": "string", "sourceHash": "string",
		"embedding": map[string]any{"type": "vector", "dim": 2},
	}}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, title := range []string{"a", "b", "c"} {
		if _, err := st.Insert(ctx, "Doc", map[string]any{"title": title}, &gostore.Context{Internal: true}); err != nil {
			t.Fatal(err)
		}
	}
	calls := 0
	embed := func(_ context.Context, texts []string) ([][]float64, error) {
		calls++
		vectors := make([][]float64, len(texts))
		for i := range texts {
			vectors[i] = []float64{1, 0}
		}
		return vectors, nil
	}
	opts := Options{Field: "embedding", HashField: "sourceHash", SourceFields: []string{"title"}, Embed: embed, Context: &gostore.Context{Internal: true}}
	result, err := ReindexVectors(ctx, st, "Doc", opts)
	if err != nil || result.Scanned != 3 || result.Embedded != 3 || result.Pending != 3 || result.Skipped != 0 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	second, err := ReindexVectors(ctx, st, "Doc", opts)
	if err != nil || second.Embedded != 0 || second.Skipped != 3 || calls != 1 {
		t.Fatalf("second=%+v err=%v calls=%d", second, err, calls)
	}
	opts.Force = true
	opts.DryRun = true
	third, err := ReindexVectors(ctx, st, "Doc", opts)
	if err != nil || third.Embedded != 0 || third.Pending != 3 || !third.DryRun {
		t.Fatalf("dry=%+v err=%v", third, err)
	}
}

func TestReindexRejectsDimensionMismatch(t *testing.T) {
	st, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skip(err)
	}
	defer st.Close()
	defn := map[string]any{"name": "Doc", "idPrefix": "doc", "fields": map[string]any{
		"title": "string", "sourceHash": "string", "embedding": map[string]any{"type": "vector", "dim": 2},
	}}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	_, err = st.Insert(context.Background(), "Doc", map[string]any{"title": "a"}, &gostore.Context{Internal: true})
	if err != nil {
		t.Fatal(err)
	}
	_, err = ReindexVectors(context.Background(), st, "Doc", Options{
		Field: "embedding", HashField: "sourceHash", SourceFields: []string{"title"},
		Embed: func(context.Context, []string) ([][]float64, error) { return [][]float64{{1}}, nil },
	})
	if err == nil {
		t.Fatal("dimension mismatch must fail")
	}
}
