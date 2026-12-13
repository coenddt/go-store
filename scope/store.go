package scope

import (
	"context"
	"fmt"

	gostore "github.com/coenddt/go-store"
)

// View is the read surface selected by ContextStore. *gostore.PolicyView and
// *gostore.Store both satisfy it; the latter is useful for explicit tests.
type View interface {
	Query(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) ([]map[string]any, error)
	QueryOne(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) (map[string]any, error)
	QueryWithCount(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) (map[string]any, error)
	DescribeForAI(actx *gostore.Context) ([]gostore.AISchema, error)
}

// ContextStore selects a scoped read view for every call. It never closes a
// view: ownership belongs to the code that created the scope.
type ContextStore struct{ Base View }

func NewContextStore(base View) (*ContextStore, error) {
	if base == nil {
		return nil, fmt.Errorf("scope: base view 必填")
	}
	return &ContextStore{Base: base}, nil
}

func (s *ContextStore) view(ctx context.Context) View {
	if scoped, ok := FromContext(ctx); ok {
		if view, ok := scoped.View.(View); ok && view != nil {
			return view
		}
	}
	return s.Base
}

func (s *ContextStore) Query(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) ([]map[string]any, error) {
	return s.view(ctx).Query(ctx, gql, params, actx)
}

func (s *ContextStore) QueryOne(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) (map[string]any, error) {
	return s.view(ctx).QueryOne(ctx, gql, params, actx)
}

func (s *ContextStore) QueryWithCount(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) (map[string]any, error) {
	return s.view(ctx).QueryWithCount(ctx, gql, params, actx)
}

func (s *ContextStore) DescribeForAI(ctx context.Context, actx *gostore.Context) ([]gostore.AISchema, error) {
	return s.view(ctx).DescribeForAI(actx)
}

// Emit sends a feedback event to the nearest scope sink. Sink may be a func(any)
// or an interface{ Emit(any) }; unknown sink shapes fail explicitly rather than
// silently dropping feedback.
func Emit(ctx context.Context, event any) error {
	scoped, ok := FromContext(ctx)
	if !ok || scoped.Sink == nil {
		return nil
	}
	switch sink := scoped.Sink.(type) {
	case func(any):
		sink(event)
		return nil
	case interface{ Emit(any) }:
		sink.Emit(event)
		return nil
	default:
		return fmt.Errorf("scope: 不支持的 sink 类型 %T", scoped.Sink)
	}
}
