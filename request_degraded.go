package gostore

import (
	"context"
	"sync"
)

// DegradedEvent is a fallback fact associated with one request.
type DegradedEvent map[string]any

// DegradedRecorder forwards a fallback event to an owning Store.
type DegradedRecorder interface {
	MarkDegraded(ctx context.Context, event map[string]any)
}

type degradedBucket struct {
	mu     sync.Mutex
	events []DegradedEvent
}

type degradedContextKey struct{}
type identityContextKey struct{}
type feedbackSinkContextKey struct{}

// WithFeedbackSink installs a request-scoped feedback sink. It takes precedence
// over Store.FeedbackSink, matching Node feedback.emit scope precedence; it
// never mutates the Store and therefore cannot leak between concurrent calls.
func WithFeedbackSink(ctx context.Context, sink func(context.Context, map[string]any)) context.Context {
	return context.WithValue(ctx, feedbackSinkContextKey{}, sink)
}

func feedbackSinkFrom(ctx context.Context) (func(context.Context, map[string]any), bool) {
	if ctx == nil {
		return nil, false
	}
	sink, ok := ctx.Value(feedbackSinkContextKey{}).(func(context.Context, map[string]any))
	return sink, ok && sink != nil
}

// WithContext stores the trusted request identity for host hooks. CRUD methods
// keep taking actx explicitly; this value is for HTTP providers and callbacks.
func WithContext(ctx context.Context, actx *Context) context.Context {
	// A typed nil pointer is a non-nil interface value for context and safely
	// shadows an outer identity: nil means "clear" for this request.
	return context.WithValue(ctx, identityContextKey{}, actx)
}

// ContextFromContext returns the trusted request identity, if installed.
func ContextFromContext(ctx context.Context) (*Context, bool) {
	actx, ok := ctx.Value(identityContextKey{}).(*Context)
	return actx, ok && actx != nil
}

// WithDegradedScope installs a fresh request-local fallback bucket. Nested
// scopes create independent snapshots, matching Node ALS behaviour.
func WithDegradedScope(ctx context.Context, fn func(context.Context) error) (bool, error) {
	_, degraded, err := RunDegradedScope(ctx, fn)
	return degraded, err
}

// RunDegradedScope returns the child context and final request snapshot. The
// child context remains safe to inspect after fn returns because its bucket is
// immutable once no further writers remain.
func RunDegradedScope(ctx context.Context, fn func(context.Context) error) (context.Context, bool, error) {
	bucket := &degradedBucket{}
	runCtx := context.WithValue(ctx, degradedContextKey{}, bucket)
	err := fn(runCtx)
	return runCtx, bucket.snapshot(), err
}

// RecordDegraded appends to the request bucket without a Store sink.
func RecordDegraded(ctx context.Context, event map[string]any) {
	if len(event) == 0 {
		return
	}
	if bucket, ok := ctx.Value(degradedContextKey{}).(*degradedBucket); ok && bucket != nil {
		bucket.mu.Lock()
		bucket.events = append(bucket.events, cloneFeedbackEvent(event))
		bucket.mu.Unlock()
	}
}

// MarkDegraded appends a fallback event and forwards it to the store sink.
func (s *Store) MarkDegraded(ctx context.Context, event map[string]any) {
	RecordDegraded(ctx, event)
	s.EmitFeedback(ctx, event)
}

// Degraded reports whether ctx contains at least one request fallback event.
func Degraded(ctx context.Context) bool {
	bucket, ok := ctx.Value(degradedContextKey{}).(*degradedBucket)
	return ok && bucket != nil && bucket.snapshot()
}

// DegradedEvents returns detached event copies for the current scope.
func DegradedEvents(ctx context.Context) []map[string]any {
	bucket, ok := ctx.Value(degradedContextKey{}).(*degradedBucket)
	if !ok || bucket == nil {
		return []map[string]any{}
	}
	bucket.mu.Lock()
	defer bucket.mu.Unlock()
	out := make([]map[string]any, 0, len(bucket.events))
	for _, event := range bucket.events {
		out = append(out, cloneFeedbackEvent(event))
	}
	return out
}

func (b *degradedBucket) snapshot() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.events) > 0
}

func (s *Store) emitPlanDegraded(ctx context.Context, raw []any, fallbackType string) {
	for _, item := range raw {
		event, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if _, exists := event["type"]; !exists {
			event["type"] = fallbackType
		}
		s.MarkDegraded(ctx, event)
	}
}
