package migrate

import (
	"context"

	gostore "github.com/coenddt/go-store"
)

func withMigrationRoute(ctx context.Context, opts Options) context.Context {
	route := gostore.RouteOverride{}
	if opts.Source != "" && opts.Source != gostore.DefaultSource {
		route.Source = stringPointer(opts.Source)
	}
	if opts.Database != "" {
		route.Database = stringPointer(opts.Database)
	}
	if opts.Schema != "" {
		route.Schema = stringPointer(opts.Schema)
	}
	if route.Source == nil && route.Database == nil && route.Schema == nil {
		return ctx
	}
	return gostore.WithRouteOverride(ctx, route)
}

func withMigrationNamespace(defn map[string]any, opts Options) map[string]any {
	if opts.Database == "" && opts.Schema == "" {
		return defn
	}
	out := cloneDefinition(defn)
	if opts.Database != "" {
		out["database"] = opts.Database
	}
	if opts.Schema != "" {
		out["schema"] = opts.Schema
	}
	return out
}

func stringPointer(value string) *string { return &value }
