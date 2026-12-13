package resource

import (
	"context"

	gostore "github.com/coenddt/go-store"
)

type identityContextKey struct{}

// WithIdentity binds a trusted request identity to resource metadata IO. It
// takes precedence over Service.WithContext and avoids shared mutable identity
// across concurrent HTTP requests.
func WithIdentity(ctx context.Context, actx *gostore.Context) context.Context {
	return context.WithValue(ctx, identityContextKey{}, actx)
}

func (s *Service) actxFor(ctx context.Context) *gostore.Context {
	if actx, ok := ctx.Value(identityContextKey{}).(*gostore.Context); ok && actx != nil {
		return actx
	}
	if actx, ok := gostore.ContextFromContext(ctx); ok {
		return actx
	}
	return s.actx()
}
