package scheduler

import (
	"context"
	"testing"
	"time"

	gostore "github.com/coenddt/go-store"
)

func TestCoreExpandedScheduleToRunnerRealRegistry(t *testing.T) {
	st, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	defer st.Close()
	defn := map[string]any{
		"name": "SOrder", "fields": map[string]any{"amount": "number"},
		"triggers": map[string]any{"schedule": []any{
			map[string]any{"name": "sch_cb", "cron": "* * * * *", "fnRef": "recorder", "args": map[string]any{"at": "{{now}}"}},
			map[string]any{"name": "sch_late", "cron": "0 2 * * *", "fnRef": "late"},
		}},
	}
	if err := st.Register(defn); err != nil {
		t.Fatal(err)
	}
	source := StoreSource{Store: st, Context: &gostore.Context{Internal: true}}
	s, err := New(source.Entries, func(_ context.Context, entry Entry, now int64) error {
		if entry.Name != "SOrder.schedule.sch_cb" || entry.Step["name"] != entry.Name {
			t.Fatalf("entry=%+v", entry)
		}
		callback, _ := entry.Step["callback"].(map[string]any)
		if callback["fnRef"] != "recorder" {
			t.Fatalf("callback=%+v", callback)
		}
		if now == 0 {
			t.Fatal("missing now")
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 1, 1, 12, 34, 0, 0, time.Local)
	fired, err := s.TickOnce(context.Background(), at)
	if err != nil || len(fired) != 1 || fired[0].Name != "SOrder.schedule.sch_cb" {
		t.Fatalf("fired=%+v err=%v", fired, err)
	}
}
