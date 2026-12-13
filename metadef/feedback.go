package metadef

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"sync/atomic"
	"time"

	gostore "github.com/coenddt/go-store"
	"github.com/coenddt/go-store/cachestatus"
	"github.com/coenddt/go-store/degraded"
)

// FeedbackMeta labels persisted events.
type FeedbackMeta struct {
	Tenant string
	Env    string
}

// FeedbackRecorder is an asynchronous, waitable sink. Every accepted event
// gets its own goroutine so a slow database cannot block the main request and
// no bounded queue silently drops events.
type FeedbackRecorder struct {
	store            Host
	meta             FeedbackMeta
	previous         func(context.Context, map[string]any)
	previousDegraded func(degraded.Event)
	previousCache    func(cachestatus.Event)
	ctx              context.Context
	cancel           context.CancelFunc

	mu       sync.Mutex
	closed   bool
	nextID   uint64
	pending  map[uint64]chan struct{}
	failures atomic.Int64
}

// EnableFeedbackTable registers/creates __feedback and installs the recorder
// as Store.FeedbackSink. Close restores the previous sink and waits for writes.
func EnableFeedbackTable(store Host, meta FeedbackMeta) (*FeedbackRecorder, error) {
	defn := FeedbackModel()
	if err := store.Register(defn); err != nil {
		return nil, err
	}
	if err := store.EnsureTables(defn); err != nil {
		return nil, err
	}
	base, ok := store.(*gostore.Store)
	if !ok {
		return nil, metaErrorf("metadef: feedback recorder 需要 *gostore.Store 以安装统一 sink，实际 %T", store)
	}
	ctx, cancel := context.WithCancel(context.Background())
	recorder := &FeedbackRecorder{
		store: store, meta: meta, previous: base.FeedbackSink,
		previousDegraded: degraded.Sink, previousCache: cachestatus.Feedback,
		ctx: ctx, cancel: cancel, pending: map[uint64]chan struct{}{},
	}
	base.FeedbackSink = recorder.Record
	// degraded is a separate module and must not be imported by the root store.
	// The composition layer bridges its process-wide sink here, matching Node's
	// degraded.record -> feedback.emit path without duplicating root events.
	degraded.Sink = func(event degraded.Event) {
		recorder.Record(context.Background(), map[string]any(event))
	}
	cachestatus.SetFeedback(func(event cachestatus.Event) {
		data, err := json.Marshal(event)
		if err != nil {
			recorder.Record(context.Background(), map[string]any{
				"type": "feedback_encode_failed", "code": "feedbackEncodeFailed", "message": err.Error(),
			})
			return
		}
		var mapped map[string]any
		if err := json.Unmarshal(data, &mapped); err != nil {
			recorder.Record(context.Background(), map[string]any{
				"type": "feedback_encode_failed", "code": "feedbackEncodeFailed", "message": err.Error(),
			})
			return
		}
		recorder.Record(context.Background(), mapped)
	})
	return recorder, nil
}

// Record implements the Store feedback sink. Failures are counted/logged and
// never propagated into the operation that produced the event.
func (r *FeedbackRecorder) Record(_ context.Context, event map[string]any) {
	row := make(map[string]any, len(event)+3)
	for key, value := range event {
		row[key] = value
	}
	row["tenant"] = r.meta.Tenant
	row["env"] = r.meta.Env
	row["now"] = time.Now().UnixMilli()

	done := make(chan struct{})
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		log.Printf("[go-store][feedback] recorder closed; event not persisted: %v", event)
		return
	}
	r.nextID++
	id := r.nextID
	r.pending[id] = done
	r.mu.Unlock()
	go func() {
		defer func() {
			close(done)
			r.mu.Lock()
			delete(r.pending, id)
			r.mu.Unlock()
		}()
		writeCtx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
		defer cancel()
		if _, err := r.store.Insert(writeCtx, FeedbackTable, row, &gostore.Context{Internal: true}); err != nil {
			r.failures.Add(1)
			log.Printf("[go-store][feedback] __feedback 落库失败: %v", err)
		}
	}()
}

// FailCount reports cumulative persistence failures.
func (r *FeedbackRecorder) FailCount() int64 { return r.failures.Load() }

// Flush waits for writes that were pending at the instant of the call. New
// events registered after the snapshot belong to the next Flush.
func (r *FeedbackRecorder) Flush(ctx context.Context) error {
	r.mu.Lock()
	channels := make([]chan struct{}, 0, len(r.pending))
	for _, done := range r.pending {
		channels = append(channels, done)
	}
	r.mu.Unlock()
	for _, done := range channels {
		select {
		case <-done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// Close restores the previous sink, rejects new events, and waits for writes
// that were accepted before closure.
func (r *FeedbackRecorder) Close(ctx context.Context) error {
	r.mu.Lock()
	if !r.closed {
		r.closed = true
		if base, ok := r.store.(*gostore.Store); ok {
			base.FeedbackSink = r.previous
		}
		degraded.Sink = r.previousDegraded
		cachestatus.SetFeedback(r.previousCache)
	}
	r.mu.Unlock()
	err := r.Flush(ctx)
	r.cancel()
	return err
}
