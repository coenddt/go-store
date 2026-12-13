// Package scope carries tenant/environment and derived views through a request
// context. It replaces Node AsyncLocalStorage without global mutable state.
package scope

import "context"

// Meta identifies the tenant and environment of a scope.
type Meta struct {
	Tenant string `json:"tenant"`
	Env    string `json:"env"`
}

// Scope is an immutable request snapshot. View and Sink are host-owned handles;
// they must be safe for the request lifetime and closed by their owner.
type Scope struct {
	View   any  `json:"-"`
	Sink   any  `json:"-"`
	Meta   Meta `json:"meta"`
	Secure bool `json:"secure"`
}

type key struct{}

// WithScope returns a child context carrying scope.
func WithScope(ctx context.Context, value Scope) context.Context {
	return context.WithValue(ctx, key{}, value)
}

// FromContext returns the nearest scope, if any.
func FromContext(ctx context.Context) (Scope, bool) {
	if ctx == nil {
		return Scope{}, false
	}
	value, ok := ctx.Value(key{}).(Scope)
	return value, ok
}

// ViewFrom returns the nearest view or nil when no scope exists.
func ViewFrom(ctx context.Context) any {
	value, _ := FromContext(ctx)
	return value.View
}
