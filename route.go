package gostore

import (
	"context"
	"encoding/json"
)

type routeOverrideKey struct{}

// RouteOverride is a trusted server-side datasource location override. Never
// populate it directly from end-user or LLM input (CWE-639).
type RouteOverride struct {
	Source   *string `json:"source,omitempty"`
	Database *string `json:"database,omitempty"`
	Schema   *string `json:"schema,omitempty"`
}

// withDefinitionSource preserves explicit request routing and otherwise lets
// schema-declared source select SQL DDL execution.
func withDefinitionSource(ctx context.Context, defn map[string]any) context.Context {
	if route, present := routeFrom(ctx); present && route.Source != nil && *route.Source != "" {
		return ctx
	}
	name := definitionSource(defn)
	if name == "" || name == DefaultSource {
		return ctx
	}
	return WithRouteOverride(ctx, RouteOverride{Source: &name})
}

// WithRouteOverride attaches a trusted route to one operation context.
func WithRouteOverride(ctx context.Context, route RouteOverride) context.Context {
	return context.WithValue(ctx, routeOverrideKey{}, route)
}

func routeFrom(ctx context.Context) (RouteOverride, bool) {
	if ctx == nil {
		return RouteOverride{}, false
	}
	route, ok := ctx.Value(routeOverrideKey{}).(RouteOverride)
	return route, ok
}

// PipelineDebug is the Node-compatible buildPipeline result.
type PipelineDebug struct {
	Tokens     []map[string]any `json:"tokens"`
	AST        map[string]any   `json:"ast"`
	Pipeline   []any            `json:"pipeline"`
	Projection map[string]any   `json:"projection"`
}

// BuildPipeline parses GQL and returns its planned MongoDB pipeline without
// executing it. RBAC and owner injection follow plan_query semantics.
func (s *Store) BuildPipeline(gql string, params map[string]any, actx *Context) (*PipelineDebug, error) {
	gqlP, err := rawCFor(gql)
	if err != nil {
		return nil, err
	}
	defer freeCArg(gqlP)
	paramsP, err := cArgFor(orEmptyParams(params))
	if err != nil {
		return nil, err
	}
	defer freeCArg(paramsP)
	ctxP, err := cArgFor(actx)
	if err != nil {
		return nil, err
	}
	defer freeCArg(ctxP)
	var out PipelineDebug
	if err := callFFIInto(rcoreBuildPipeline(s.currentHandle(), gqlP, paramsP, ctxP), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// SetProfile changes the query profile of this registry handle.
func (s *Store) SetProfile(profile string) error {
	arg, err := rawCFor(profile)
	if err != nil {
		return err
	}
	defer freeCArg(arg)
	return callFFIInto(rcoreRegistrySetProfile(s.currentHandle(), arg), nil)
}

// GetProfile returns the current query profile.
func (s *Store) GetProfile() (string, error) {
	var profile string
	if err := callFFIInto(rcoreRegistryGetProfile(s.currentHandle()), &profile); err != nil {
		return "", err
	}
	return profile, nil
}

func (s *Store) applyRouteOverride(ctx context.Context, planJSON []byte) (json.RawMessage, error) {
	route, present := routeFrom(ctx)
	if !present {
		return planJSON, nil
	}
	planP, err := cArgFor(json.RawMessage(planJSON))
	if err != nil {
		return nil, err
	}
	defer freeCArg(planP)
	routeP, err := cArgFor(route)
	if err != nil {
		return nil, err
	}
	defer freeCArg(routeP)
	ret := rcoreApplyRouteOverride(s.currentHandle(), planP, routeP)
	var out json.RawMessage
	if err := callFFIInto(ret, &out); err != nil {
		return nil, err
	}
	return out, nil
}
