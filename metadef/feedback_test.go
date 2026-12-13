package metadef

import (
	"bytes"
	"context"
	"log"
	"strings"
	"testing"
	"time"

	gostore "github.com/coenddt/go-store"
	"github.com/coenddt/go-store/degraded"
)

func TestFeedbackRecorderPersistsEventsAndRestoresSink(t *testing.T) {
	store := nativeStore(t)
	recorder, err := EnableFeedbackTable(store, FeedbackMeta{Tenant: "t1", Env: "test"})
	if err != nil {
		t.Fatal(err)
	}
	store.EmitFeedback(context.Background(), map[string]any{
		"type": "test_degraded", "code": "testFallback", "layer": "test", "message": "fallback",
	})
	degraded.Record(context.Background(), degraded.Event{
		"type": "vector_degraded", "code": "vectorDegraded", "layer": "datasource",
		"message": "exact scan",
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := recorder.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if failures := recorder.FailCount(); failures != 0 {
		t.Fatalf("unexpected failures: %d", failures)
	}
	rows, err := store.Query(ctx, FeedbackTable+"{_id type code layer message hint tenant env now}", nil, &gostore.Context{Internal: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("root 与 degraded 事件都应落库且不得重复，rows=%+v", rows)
	}
	byCode := map[string]map[string]any{}
	for _, row := range rows {
		byCode[row["code"].(string)] = row
		if row["tenant"] != "t1" || row["env"] != "test" {
			t.Fatalf("反馈 ns 标签错误: %+v", row)
		}
		if _, ok := row["now"]; !ok {
			t.Fatalf("now 未持久化: %+v", row)
		}
	}
	if byCode["testFallback"] == nil || byCode["vectorDegraded"] == nil {
		t.Fatalf("事件 code 缺失: %+v", rows)
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer closeCancel()
	if err := recorder.Close(closeCtx); err != nil {
		t.Fatal(err)
	}
	if store.FeedbackSink == nil {
		// previous sink was nil; this is the expected restored state
	} else {
		t.Fatal("sink not restored")
	}
}

func TestFeedbackRecorderCountsPersistenceFailureAndRejectsAfterClose(t *testing.T) {
	store := nativeStore(t)
	recorder, err := EnableFeedbackTable(store, FeedbackMeta{Tenant: "t1", Env: "test"})
	if err != nil {
		t.Fatal(err)
	}
	// Closing the underlying store makes the asynchronous internal insert fail
	// deterministically without introducing a test-only production hook.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store.EmitFeedback(context.Background(), map[string]any{"code": "persistFailure"})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := recorder.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if recorder.FailCount() != 1 {
		t.Fatalf("落库失败必须计数，实际 %d", recorder.FailCount())
	}
	if err := recorder.Close(ctx); err != nil {
		t.Fatal(err)
	}

	var logs bytes.Buffer
	oldWriter := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(oldWriter)
	recorder.Record(context.Background(), map[string]any{"code": "afterClose"})
	if !strings.Contains(logs.String(), "recorder closed") || !strings.Contains(logs.String(), "afterClose") {
		t.Fatalf("Close 后丢弃事件必须显式日志反馈，实际 %q", logs.String())
	}
}

func TestDefinitionModelFeedbackUsesEventTable(t *testing.T) {
	defn, err := DefinitionModel(KindFeedback)
	if err != nil {
		t.Fatal(err)
	}
	if defn["name"] != FeedbackTable || defn["idPrefix"] != "fdbk" {
		t.Fatalf("KindFeedback 必须返回事件表模型: %+v", defn)
	}
	fields := defn["fields"].(map[string]any)
	if _, exists := fields["defn"]; exists {
		t.Fatal("反馈表误用了定义版本表字段")
	}
}

func TestFeedbackModelMatchesNodeFields(t *testing.T) {
	defn := FeedbackModel()
	fields := defn["fields"].(map[string]any)
	for _, name := range []string{"_id", "type", "code", "layer", "message", "hint", "tenant", "env", "now"} {
		if _, ok := fields[name]; !ok {
			t.Fatalf("缺少字段 %s", name)
		}
	}
	if defn["idPrefix"] != "fdbk" {
		t.Fatalf("idPrefix=%v", defn["idPrefix"])
	}
}
