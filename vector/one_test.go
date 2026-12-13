package vector

import (
	"context"
	"errors"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func TestReindexOneSkipForceMissingAndTrigger(t *testing.T) {
	st := newOneStore(t)
	ctx := context.Background()
	actx := &gostore.Context{Internal: true}
	inserted, err := st.Insert(ctx, "OneDoc", map[string]any{"_id": "od_1", "title": "hello"}, actx)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := inserted["_id"].(string)
	calls := 0
	opts := Options{
		Field: "embedding", HashField: "sourceHash", SourceFields: []string{"title"},
		Context: actx,
		Embed: func(_ context.Context, texts []string) ([][]float64, error) {
			calls++
			if len(texts) != 1 {
				t.Fatalf("texts=%d", len(texts))
			}
			return [][]float64{{1, 0}}, nil
		},
	}
	first, err := ReindexOne(ctx, st, "OneDoc", id, opts)
	if err != nil || first.Embedded != 1 || first.Skipped != 0 {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	second, err := ReindexOne(ctx, st, "OneDoc", id, opts)
	if err != nil || second.Embedded != 0 || second.Skipped != 1 || calls != 1 {
		t.Fatalf("second=%+v err=%v calls=%d", second, err, calls)
	}
	opts.Force = true
	third, err := ReindexOne(ctx, st, "OneDoc", id, opts)
	if err != nil || third.Embedded != 1 || calls != 2 {
		t.Fatalf("third=%+v err=%v calls=%d", third, err, calls)
	}
	if _, err := ReindexOne(ctx, st, "OneDoc", "missing", opts); err == nil {
		t.Fatal("missing document must fail explicitly")
	}
	trigger := Trigger(st, "OneDoc", opts)
	result, err := trigger(ctx, map[string]any{"_id": id})
	if err != nil {
		t.Fatal(err)
	}
	if one, _ := result.(*OneResult); one == nil || one.Embedded != 1 {
		t.Fatalf("trigger result=%+v", result)
	}
	if _, err := trigger(ctx, map[string]any{}); err == nil {
		t.Fatal("trigger without _id must fail")
	}
}

func TestReindexOneEmbedFailureLeavesVectorAndHashUnchanged(t *testing.T) {
	st := newOneStore(t)
	ctx := context.Background()
	actx := &gostore.Context{Internal: true}
	if _, err := st.Insert(ctx, "OneDoc", map[string]any{"_id": "od_1", "title": "hello"}, actx); err != nil {
		t.Fatal(err)
	}
	sentinel := errors.New("embed unavailable")
	opts := Options{
		Field: "embedding", HashField: "sourceHash", SourceFields: []string{"title"}, Context: actx,
		Embed: func(context.Context, []string) ([][]float64, error) { return nil, sentinel },
	}
	if _, err := ReindexOne(ctx, st, "OneDoc", "od_1", opts); !errors.Is(err, sentinel) {
		t.Fatalf("err=%v", err)
	}
	row, err := st.QueryOne(ctx, "OneDoc($condition:@c){sourceHash,embedding}", map[string]any{
		"c": map[string]any{"_id": "od_1"},
	}, actx)
	if err != nil {
		t.Fatal(err)
	}
	if row["sourceHash"] != nil || row["embedding"] != nil {
		t.Fatalf("failed embed partially wrote row: %+v", row)
	}
}

type triggerRegistryStub struct {
	refs map[string]func(context.Context, map[string]any, *gostore.Context) error
}

func (r *triggerRegistryStub) Register(ref string, cb func(context.Context, map[string]any, *gostore.Context) error) error {
	r.refs[ref] = cb
	return nil
}

func TestRegisterTriggerUsesStableFnRef(t *testing.T) {
	st := newOneStore(t)
	registry := &triggerRegistryStub{refs: map[string]func(context.Context, map[string]any, *gostore.Context) error{}}
	opts := Options{Field: "embedding", HashField: "sourceHash", SourceFields: []string{"title"},
		Embed: func(context.Context, []string) ([][]float64, error) { return [][]float64{{1, 2}}, nil }}
	if err := RegisterTrigger(registry, st, "OneDoc", opts); err != nil {
		t.Fatal(err)
	}
	callback := registry.refs[TriggerFnRef("OneDoc")]
	if callback == nil {
		t.Fatalf("missing fnRef %s: %+v", TriggerFnRef("OneDoc"), registry.refs)
	}
	if err := callback(context.Background(), map[string]any{}, nil); err == nil {
		t.Fatal("missing _id must fail")
	}
}

func newOneStore(t *testing.T) *gostore.Store {
	t.Helper()
	st, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	defn := map[string]any{"name": "OneDoc", "idPrefix": "od", "timestamps": false, "fields": map[string]any{
		"title": "string", "sourceHash": "string",
		"embedding": map[string]any{"type": "vector", "dim": 2},
	}}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	return st
}
