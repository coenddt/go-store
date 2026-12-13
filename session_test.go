package gostore

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestStoreSessionCommitsAllWrites(t *testing.T) {
	s := freshStore(t)
	ctx := context.Background()
	err := s.Session(ctx, func(txCtx context.Context) error {
		if _, err := s.Insert(txCtx, "user", map[string]any{"_id": "s1", "name": "one"}, nil); err != nil {
			return err
		}
		_, err := s.Insert(txCtx, "user", map[string]any{"_id": "s2", "name": "two"}, nil)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	count, err := s.Count(ctx, "user", map[string]any{}, nil)
	if err != nil || count != 2 {
		t.Fatalf("count=%d err=%v", count, err)
	}
}

func TestStoreSessionErrorRollsBackAllWrites(t *testing.T) {
	s := freshStore(t)
	sentinel := errors.New("abort session")
	err := s.Session(context.Background(), func(txCtx context.Context) error {
		if _, err := s.Insert(txCtx, "user", map[string]any{"_id": "aborted", "name": "x"}, nil); err != nil {
			return err
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("err=%v", err)
	}
	count, countErr := s.Count(context.Background(), "user", map[string]any{}, nil)
	if countErr != nil || count != 0 {
		t.Fatalf("rollback count=%d err=%v", count, countErr)
	}
}

func TestStoreSessionRejectsMultipleWrittenSources(t *testing.T) {
	s := freshStore(t)
	if err := s.Register(sourceSchema("RemoteWrite", "mongo1")); err != nil {
		t.Fatal(err)
	}
	remote := &fakeSource{}
	if err := s.RegisterSource("mongo1", remote); err != nil {
		t.Fatal(err)
	}
	err := s.Session(context.Background(), func(txCtx context.Context) error {
		if _, err := s.Insert(txCtx, "user", map[string]any{"_id": "default", "name": "x"}, nil); err != nil {
			return err
		}
		_, err := s.Upsert(txCtx, "RemoteWrite", map[string]any{"_id": "r1"}, map[string]any{"title": "x"}, nil, nil)
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "ERR_NON_ATOMIC_WRITE") {
		t.Fatalf("expected non-atomic rejection, got %v", err)
	}
	if remote.tx == nil || remote.tx.rollbacks != 1 || remote.tx.commits != 0 {
		t.Fatalf("remote tx not rolled back: %+v", remote.tx)
	}
	count, countErr := s.Count(context.Background(), "user", map[string]any{}, nil)
	if countErr != nil || count != 0 {
		t.Fatalf("default tx not rolled back: count=%d err=%v", count, countErr)
	}
}
