package scheduler

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func testEntries() []Entry {
	return []Entry{
		{Schema: "SOrder", Name: "sch_cb", Cron: "* * * * *", Step: map[string]any{"fnRef": "a"}},
		{Schema: "SOrder", Name: "sch_late", Cron: "0 2 * * *", Step: map[string]any{"fnRef": "b"}},
	}
}

func TestTickOnceOnlyMatchingAndIndependentRounds(t *testing.T) {
	calls := []int64{}
	s, err := New(func(context.Context) ([]Entry, error) { return testEntries(), nil },
		func(_ context.Context, entry Entry, now int64) error {
			calls = append(calls, now)
			if entry.Name != "sch_cb" {
				t.Fatalf("unexpected %s", entry.Name)
			}
			return nil
		}, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 1, 1, 12, 34, 0, 0, time.Local)
	fired, err := s.TickOnce(context.Background(), at)
	if err != nil || len(fired) != 1 || fired[0].Name != "sch_cb" {
		t.Fatalf("fired=%+v err=%v", fired, err)
	}
	if _, err := s.TickOnce(context.Background(), at.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 2 || calls[0] != at.UnixMilli() {
		t.Fatalf("calls=%v", calls)
	}
}

func TestTickOnceFailureAbortsAndReturnsError(t *testing.T) {
	calls := 0
	boom := errors.New("boom-err")
	s, _ := New(func(context.Context) ([]Entry, error) { return testEntries(), nil },
		func(context.Context, Entry, int64) error { calls++; return boom }, nil)
	at := time.Date(2026, 12, 31, 23, 59, 0, 0, time.Local)
	_, err := s.TickOnce(context.Background(), at)
	if !errors.Is(err, boom) || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestStartStopIdempotentAndContextCancel(t *testing.T) {
	s, _ := New(func(context.Context) ([]Entry, error) { return nil, nil },
		func(context.Context, Entry, int64) error { return nil }, nil)
	ctx, cancel := context.WithCancel(context.Background())
	s.Start(ctx)
	s.Start(ctx)
	if !s.Running() {
		t.Fatal("not running")
	}
	s.Stop()
	s.Stop()
	if s.Running() {
		t.Fatal("still running")
	}
	s.Start(ctx)
	cancel()
	deadline := time.Now().Add(time.Second)
	for s.Running() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if s.Running() {
		t.Fatal("context cancel did not stop loop")
	}
}

func TestFiredShape(t *testing.T) {
	fired := []Fired{{Schema: "S", Name: "n"}}
	if !reflect.DeepEqual(fired[0].Schema, "S") {
		t.Fatal("shape")
	}
}
