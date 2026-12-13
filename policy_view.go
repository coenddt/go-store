package gostore

import (
	"context"
	"fmt"
)

// PolicyView is a read-query facade over a core derived registry. It shares
// schema definitions and RBAC policy with the base store but owns independent
// query-profile/context policy. Close releases only the view handle.
type PolicyView struct {
	query  *Store
	handle uint64
}

// WithPolicy creates a core with_policy view. overrides follows the core JSON
// contract, e.g. {"profile":"text2query"}. The returned view must be closed.
func (s *Store) WithPolicy(overrides map[string]any) (*PolicyView, error) {
	if err := load(); err != nil {
		return nil, err
	}
	baseHandle := s.currentHandle()
	arg, err := cArgFor(overrides)
	if err != nil {
		return nil, err
	}
	defer freeCArg(arg)
	var handle uint64
	if err := callFFIInto(rcoreRegistryWithPolicy(baseHandle, arg), &handle); err != nil {
		return nil, err
	}
	if handle == 0 {
		return nil, fmt.Errorf("core 返回空策略视图句柄")
	}
	// Query planning/finalization uses the derived handle; SQL execution and
	// host mirrors remain shared with the base store.
	s.mu.RLock()
	sources := make(map[string]CommandSource, len(s.sources))
	for name, source := range s.sources {
		sources[name] = source
	}
	s.mu.RUnlock()
	query := &Store{
		handle: handle, db: s.db, backend: s.backend,
		prefixes: s.prefixes, fields: s.fields, fieldsDef: s.fieldsDef, definitions: s.definitions,
		sources: sources, TriggerRunner: s.TriggerRunner,
		computes: s.computes, FeedbackSink: s.FeedbackSink, ProfileFeedback: s.ProfileFeedback,
		MutationFeedback: s.MutationFeedback, FederationFeedback: s.FederationFeedback,
		TransactionFeedback: s.TransactionFeedback, IndexFeedback: s.IndexFeedback,
		CapabilityFeedback:   s.CapabilityFeedback,
		DDLFeedback:          s.DDLFeedback,
		allowNativeAggregate: s.allowNativeAggregate, secure: s.secure,
		duplicateSchemasSeen: s.duplicateSchemasSeen,
		IntrospectFunc:       s.IntrospectFunc,
	}
	return &PolicyView{query: query, handle: handle}, nil
}

// Query executes a read-only GQL query through the derived policy registry.
func (v *PolicyView) Query(ctx context.Context, gql string, params map[string]any, actx *Context) ([]map[string]any, error) {
	return v.query.Query(ctx, gql, params, actx)
}

// QueryOne executes a query with an injected limit of one.
func (v *PolicyView) QueryOne(ctx context.Context, gql string, params map[string]any, actx *Context) (map[string]any, error) {
	return v.query.QueryOne(ctx, gql, params, actx)
}

// QueryWithCount executes a count query through the derived policy registry.
func (v *PolicyView) QueryWithCount(ctx context.Context, gql string, params map[string]any, actx *Context) (map[string]any, error) {
	return v.query.QueryWithCount(ctx, gql, params, actx)
}

// DescribeForAI projects the derived registry schema for the supplied actor.
func (v *PolicyView) DescribeForAI(actx *Context) ([]AISchema, error) {
	return v.query.DescribeForAI(actx)
}

// Close drops the derived registry without closing the shared DB.
func (v *PolicyView) Close() error {
	if v == nil || v.handle == 0 {
		return nil
	}
	handle := v.handle
	v.handle = 0
	v.query.mu.Lock()
	v.query.handle = 0
	v.query.mu.Unlock()
	rcoreRegistryDrop(handle)
	return nil
}
