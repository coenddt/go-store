// Package endpoint adapts cachestatus to store-endpoint's annotation port.
package endpoint

import (
	"context"

	"github.com/coenddt/go-store/cachestatus"
)

// Provider resolves and validates cache status per HTTP request.
type Provider struct{ Provider cachestatus.Provider }

// CacheStatus implements storeendpoint.CacheStatusProvider. Provider errors
// and invalid values are reported by cachestatus and become BYPASS.
func (p Provider) CacheStatus(ctx context.Context) string {
	status, _ := cachestatus.Resolve(ctx, p.Provider)
	return string(status)
}
