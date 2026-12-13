package scope

import (
	"context"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func TestContextStoreUsesScopedPolicyViewAndRestoresBase(t *testing.T) {
	st, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	defer st.Close()
	defn := map[string]any{"name": "User", "fields": map[string]any{"name": "string"}}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	view, err := st.WithPolicy(map[string]any{"profile": "text2query"})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	store, err := NewContextStore(st)
	if err != nil {
		t.Fatal(err)
	}
	ctx := WithScope(context.Background(), Scope{View: view})
	if _, err := store.Query(ctx, "User{_id}", nil, nil); err == nil {
		t.Fatal("scoped text2query view must reject nil context")
	}
	rows, err := store.Query(ctx, "User{_id}", nil, &gostore.Context{Internal: true})
	if err != nil || rows == nil {
		t.Fatalf("internal query failed: rows=%v err=%v", rows, err)
	}
	if _, err := store.Query(context.Background(), "User{_id}", nil, nil); err != nil {
		t.Fatalf("base query should be unchanged: %v", err)
	}
}

func TestEmitNearestSinkAndRejectUnknownShape(t *testing.T) {
	var got []any
	ctx := WithScope(context.Background(), Scope{Sink: func(event any) { got = append(got, event) }})
	if err := Emit(ctx, "event"); err != nil || len(got) != 1 {
		t.Fatalf("got=%v err=%v", got, err)
	}
	if err := Emit(context.Background(), "ignored"); err != nil {
		t.Fatal(err)
	}
	bad := WithScope(context.Background(), Scope{Sink: 42})
	if err := Emit(bad, "event"); err == nil {
		t.Fatal("unknown sink must not be silently dropped")
	}
}
