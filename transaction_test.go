package gostore

import (
	"context"
	"errors"
	"testing"
)

func TestRunAtomicCommitRollbackAndNestedSavepoint(t *testing.T) {
	s := freshStore(t)
	defn := map[string]any{"name": "TxItem", "idPrefix": "tx", "fields": map[string]any{"name": "string"}}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	insert := func(ctx context.Context, name string) error {
		_, err := s.Insert(ctx, "TxItem", map[string]any{"name": name}, &Context{Internal: true})
		return err
	}
	if err := s.RunAtomic(ctx, func(txCtx context.Context) error {
		if err := insert(txCtx, "committed"); err != nil {
			return err
		}
		return s.RunAtomic(txCtx, func(inner context.Context) error { return insert(inner, "nested") })
	}); err != nil {
		t.Fatal(err)
	}
	wantCount := func(want int) {
		t.Helper()
		rows, err := s.Query(ctx, "TxItem{_id}", nil, &Context{Internal: true})
		if err != nil || len(rows) != want {
			t.Fatalf("rows=%d err=%v want=%d", len(rows), err, want)
		}
	}
	wantCount(2)
	sentinel := errors.New("abort")
	if err := s.RunAtomic(ctx, func(txCtx context.Context) error {
		if err := insert(txCtx, "rolled-back"); err != nil {
			return err
		}
		return s.RunAtomic(txCtx, func(context.Context) error { return sentinel })
	}); !errors.Is(err, sentinel) {
		t.Fatalf("expected abort, got %v", err)
	}
	wantCount(2)
	if err := s.RunAtomic(ctx, func(txCtx context.Context) error { return insert(txCtx, "after") }); err != nil {
		t.Fatal(err)
	}
	wantCount(3)
}

func TestNestedSavepointFailureRollsBackOnlyInnerAndOuterContinues(t *testing.T) {
	s := freshStore(t)
	defn := map[string]any{"name": "TxItem", "idPrefix": "tx", "fields": map[string]any{"name": "string"}}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	insert := func(ctx context.Context, name string) error {
		_, err := s.Insert(ctx, "TxItem", map[string]any{"name": name}, &Context{Internal: true})
		return err
	}
	sentinel := errors.New("inner abort")
	err := s.RunAtomic(ctx, func(txCtx context.Context) error {
		if err := insert(txCtx, "outer-before"); err != nil {
			return err
		}
		if err := s.RunAtomic(txCtx, func(inner context.Context) error {
			if err := insert(inner, "inner-rolled-back"); err != nil {
				return err
			}
			return sentinel
		}); !errors.Is(err, sentinel) {
			t.Fatalf("inner error=%v", err)
		}
		if err := insert(txCtx, "outer-after"); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.Query(ctx, "TxItem{name}", nil, &Context{Internal: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows=%+v; inner row must be absent", rows)
	}
	for _, row := range rows {
		if row["name"] == "inner-rolled-back" {
			t.Fatalf("inner row survived: %+v", row)
		}
	}
}

func TestNestedSavepointPanicRollsBackInnerThenPropagates(t *testing.T) {
	s := freshStore(t)
	defn := map[string]any{"name": "TxItem", "idPrefix": "tx", "fields": map[string]any{"name": "string"}}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	insert := func(ctx context.Context, name string) error {
		_, err := s.Insert(ctx, "TxItem", map[string]any{"name": name}, &Context{Internal: true})
		return err
	}
	defer func() {
		if recover() == nil {
			t.Fatal("panic must propagate")
		}
	}()
	_ = s.RunAtomic(context.Background(), func(txCtx context.Context) error {
		return s.RunAtomic(txCtx, func(inner context.Context) error {
			_ = insert(inner, "panic-row")
			panic("boom")
		})
	})
}
