// Package endpoint adapts request-scoped degradation to store-endpoint.
package endpoint

import (
	"context"

	"github.com/coenddt/go-store/degraded"
	storeendpoint "github.com/coenddt/store-endpoint-go"
)

// Scope implements storeendpoint.DegradedScope using context-local events.
type Scope struct{}

// WithDegradedScope runs fn and returns the request snapshot.
func (Scope) WithDegradedScope(ctx context.Context, fn func(context.Context) error) (storeendpoint.DegradedStatus, error) {
	status, err := degraded.WithRequest(ctx, fn)
	return storeendpoint.DegradedStatus{Degraded: status.Degraded}, err
}

var _ storeendpoint.DegradedScope = Scope{}
