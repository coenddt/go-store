package gostore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
)

func queryByID(ctx context.Context, s *Store, id string) (map[string]any, error) {
	return s.QueryOne(ctx, "user($condition:@c0){_id name}", map[string]any{
		"c0": map[string]any{"_id": id},
	}, nil)
}

func TestStoreNestedSessionRollsBackOnlyInnerSavepoint(t *testing.T) {
	s := freshStore(t)
	ctx := context.Background()
	err := s.Session(ctx, func(outer context.Context) error {
		if _, err := s.Insert(outer, "user", map[string]any{"_id": "outer", "name": "outer"}, nil); err != nil {
			return err
		}
		sentinel := errors.New("inner abort")
		innerErr := s.Session(outer, func(inner context.Context) error {
			if _, err := s.Insert(inner, "user", map[string]any{"_id": "inner", "name": "inner"}, nil); err != nil {
				return err
			}
			return sentinel
		})
		if !errors.Is(innerErr, sentinel) {
			return fmt.Errorf("inner error = %w", innerErr)
		}
		_, err := s.Insert(outer, "user", map[string]any{"_id": "after", "name": "after"}, nil)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"outer", "after"} {
		doc, err := queryByID(ctx, s, id)
		if err != nil || doc == nil {
			t.Fatalf("外层提交后 %s 应存在: doc=%v err=%v", id, doc, err)
		}
	}
	doc, err := queryByID(ctx, s, "inner")
	if err != nil {
		t.Fatal(err)
	}
	if doc != nil {
		t.Fatalf("内层保存点回滚后 inner 不应存在: %+v", doc)
	}
}

func TestStoreSessionPanicRollsBackAndRepanics(t *testing.T) {
	s := freshStore(t)
	expected := "panic-sentinel"
	func() {
		defer func() {
			if recovered := recover(); recovered != expected {
				t.Fatalf("panic = %v, want %q", recovered, expected)
			}
		}()
		_ = s.Session(context.Background(), func(ctx context.Context) error {
			if _, err := s.Insert(ctx, "user", map[string]any{"_id": "panic", "name": "x"}, nil); err != nil {
				t.Fatal(err)
			}
			panic(expected)
		})
	}()
	count, err := s.Count(context.Background(), "user", nil, nil)
	if err != nil || count != 0 {
		t.Fatalf("panic 后应全部回滚: count=%d err=%v", count, err)
	}
}

type lifecycleSource struct {
	tx *lifecycleTx
}

type lifecycleTx struct {
	commits     int
	rollbacks   int
	releases    int
	commitErr   error
	rollbackErr error
}

func (s *lifecycleSource) Kind() string { return "mongodb" }
func (s *lifecycleSource) ExecuteCommand(context.Context, json.RawMessage) (*SourceResult, error) {
	return &SourceResult{}, nil
}
func (s *lifecycleSource) BeginTransaction(context.Context, string) (SourceTransaction, error) {
	s.tx = &lifecycleTx{}
	return s.tx, nil
}
func (t *lifecycleTx) Commit(context.Context) error {
	t.commits++
	return t.commitErr
}
func (t *lifecycleTx) Rollback(context.Context) error {
	t.rollbacks++
	return t.rollbackErr
}
func (t *lifecycleTx) Release() { t.releases++ }

func TestSessionCommitFailureRollsBackOtherSourceAndReleases(t *testing.T) {
	s := freshStore(t)
	commitErr := errors.New("commit failed")
	first := &lifecycleSource{tx: &lifecycleTx{}}
	second := &lifecycleSource{}
	if err := s.RegisterSource("mongo1", first); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterSource("mongo2", second); err != nil {
		t.Fatal(err)
	}
	session := &Session{store: s, txs: map[string]SourceTransaction{}, wrote: map[string]bool{}, nonAtomic: map[string]bool{}, warned: map[string]bool{}}
	session.txs["mongo1"] = first.tx
	session.txs["mongo2"] = second.tx
	if second.tx == nil {
		second.tx = &lifecycleTx{}
		session.txs["mongo2"] = second.tx
	}
	first.tx.commitErr = commitErr
	session.order = []string{"mongo1", "mongo2"}
	err := session.commitAll(context.Background())
	if !errors.Is(err, commitErr) {
		t.Fatalf("提交错误被掩盖: %v", err)
	}
	if first.tx.rollbacks != 0 || second.tx.rollbacks != 1 {
		t.Fatalf("已提交失败源不回滚，其他源必须回滚: first=%+v second=%+v", first.tx, second.tx)
	}
	if first.tx.releases != 1 || second.tx.releases != 1 {
		t.Fatalf("所有事务必须 Release: first=%+v second=%+v", first.tx, second.tx)
	}
}
