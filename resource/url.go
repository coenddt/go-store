package resource

import (
	"context"
	"fmt"

	gostore "github.com/coenddt/go-store"
)

// URL composes a resource URL through core. Signing is optional and merges
// returned query parameters before composition.
func (s *Service) URL(ctx context.Context, reference string, opts URLOptions) (string, error) {
	if len(s.providers) == 0 {
		return "", fmt.Errorf("resource: 未配置 provider")
	}
	cfg := cloneMap(s.cfg.URL)
	if len(opts.Vars) > 0 {
		vars, _ := cfg["vars"].(map[string]any)
		vars = cloneMap(vars)
		for key, value := range opts.Vars {
			vars[key] = value
		}
		cfg["vars"] = vars
	}
	if s.cfg.Sign != nil {
		signed, err := s.cfg.Sign(ctx, reference, opts)
		if err != nil {
			return "", err
		}
		if len(signed) > 0 {
			query, _ := cfg["query"].(map[string]any)
			query = cloneMap(query)
			for key, value := range signed {
				query[key] = value
			}
			cfg["query"] = query
		}
	}
	return gostore.ResourceComposeURL(reference, cfg)
}

func cloneMap(input map[string]any) map[string]any {
	out := make(map[string]any, len(input)+1)
	for key, value := range input {
		out[key] = value
	}
	return out
}
