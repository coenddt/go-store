package gostore

import (
	"context"
	"fmt"
)

// SecureOptions controls the definition-registration role allowlist.
type SecureOptions struct {
	AdminRoles []string
}

// SecureResult is returned by SecureMode/RelaxMode.
type SecureResult struct {
	Secure bool `json:"secure"`
}

// SetMetaPolicy configures the core definition gate. Registration entry points
// must use RegisterContext/RegisterBatchContext to supply the actor.
func (s *Store) SetMetaPolicy(closed bool, roles []string) error {
	if roles == nil {
		roles = []string{}
	}
	arg, err := cArgFor(roles)
	if err != nil {
		return err
	}
	defer freeCArg(arg)
	return callFFIInto(rcoreRegistrySetMetaPolicy(s.currentHandle(), boolInt(closed), arg), nil)
}

func boolInt(value bool) int32 {
	if value {
		return 1
	}
	return 0
}

// SecureMode flips requireContext, unconfigured=closed and meta closed together.
func (s *Store) SecureMode(opts SecureOptions) (SecureResult, error) {
	if err := s.SetRequireContext(true); err != nil {
		return SecureResult{}, err
	}
	if err := s.SetUnconfiguredPolicy("closed"); err != nil {
		return SecureResult{}, err
	}
	if err := s.SetMetaPolicy(true, opts.AdminRoles); err != nil {
		return SecureResult{}, err
	}
	s.mu.Lock()
	s.secure = true
	s.mu.Unlock()
	return SecureResult{Secure: true}, nil
}

// RelaxMode restores the base fail-open posture for local scripts/tests. It
// does not remove read/write declarations belonging to individual schemas.
func (s *Store) RelaxMode() (SecureResult, error) {
	if err := s.SetRequireContext(false); err != nil {
		return SecureResult{}, err
	}
	if err := s.SetUnconfiguredPolicy("open"); err != nil {
		return SecureResult{}, err
	}
	if err := s.SetMetaPolicy(false, nil); err != nil {
		return SecureResult{}, err
	}
	s.mu.Lock()
	s.secure = false
	s.mu.Unlock()
	return SecureResult{Secure: false}, nil
}

func (s *Store) IsSecure() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.secure
}

// SetAllowNativeAggregate toggles the process-local Go host opt-in. It is off
// by default, matching Node init options.
func (s *Store) SetAllowNativeAggregate(allow bool) {
	s.mu.Lock()
	s.allowNativeAggregate = allow
	s.mu.Unlock()
}

// Aggregate resolves a schema's source and physical collection and executes a
// native pipeline. Callers are trusted and must handle authorization themselves.
func (s *Store) Aggregate(ctx context.Context, schema string, pipeline []any, options map[string]any) (*NativeResult, error) {
	s.mu.RLock()
	allowed := s.allowNativeAggregate
	defn := s.definitions[schema]
	s.mu.RUnlock()
	if !allowed {
		return nil, fmt.Errorf("ERR_NATIVE_AGGREGATE_DISABLED:原生聚合别名未开启；显式调用 SetAllowNativeAggregate(true)，或改用 GQL 归一聚合/ExecuteNative")
	}
	if defn == nil {
		return nil, fmt.Errorf("ERR_AGGREGATE_SCHEMA:未知 schema %s", schema)
	}
	source := definitionSource(defn)
	collection, _ := defn["collection"].(string)
	if collection == "" {
		collection = schema
	}
	physical, err := mongoPhysical(collection)
	if err != nil {
		return nil, err
	}
	return s.ExecuteNative(ctx, source, physical, pipeline, options)
}
