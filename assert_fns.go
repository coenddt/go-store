package gostore

import (
	"fmt"
	"sort"
	"strings"
)

// AssertFnsCovered verifies every declared fn/asyncFn compute has a registered
// Go implementation. Relation aggregates are framework-provided and skipped.
func (s *Store) AssertFnsCovered() error {
	s.mu.RLock()
	definitions := make([]map[string]any, 0, len(s.definitions))
	for _, def := range s.definitions {
		definitions = append(definitions, def)
	}
	s.mu.RUnlock()
	var missing []string
	for _, def := range definitions {
		name, _ := def["name"].(string)
		computes, _ := def["computes"].(map[string]any)
		for field, raw := range computes {
			compute, ok := raw.(map[string]any)
			if !ok || compute["agg"] != nil {
				continue
			}
			fn, _ := compute["fn"].(bool)
			async, _ := compute["asyncFn"].(bool)
			if !fn && !async {
				continue
			}
			ref, _ := compute["fnRef"].(string)
			if ref == "" {
				ref = name + "." + field
			}
			if fn {
				if _, ok := getFromTable(s.computes, s.computes.syncF, ref); !ok {
					missing = append(missing, ref)
				}
			}
			if async {
				if _, ok := getFromTable(s.computes, s.computes.async, ref); !ok {
					missing = append(missing, ref)
				}
			}
		}
	}
	if len(missing) == 0 {
		return nil
	}
	sort.Strings(missing)
	return fmt.Errorf("ERR_FN_MISSING:未注入回调实现 %s", strings.Join(missing, ", "))
}

// TriggerCoveredChecker is optionally implemented by trigger registries.
type TriggerCoveredChecker interface {
	HasTriggerFn(string) bool
}

// AssertTriggerFnsCovered checks declared trigger refs when the configured
// runner exposes a registry. Custom runners without a checker are skipped for
// that ref rather than falsely reported as missing.
func (s *Store) AssertTriggerFnsCovered() error {
	if s.TriggerRunner == nil {
		return nil
	}
	checker, ok := s.TriggerRunner.(TriggerCoveredChecker)
	if !ok {
		return nil
	}
	s.mu.RLock()
	definitions := make([]map[string]any, 0, len(s.definitions))
	for _, def := range s.definitions {
		definitions = append(definitions, def)
	}
	s.mu.RUnlock()
	var missing []string
	for _, def := range definitions {
		triggers, _ := def["triggers"].(map[string]any)
		for _, rawEvents := range triggers {
			collectTriggerRefs(rawEvents, checker, &missing)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	sort.Strings(missing)
	return fmt.Errorf("ERR_TRIGGER_FN_MISSING:%s", strings.Join(missing, ", "))
}

func collectTriggerRefs(value any, checker TriggerCoveredChecker, missing *[]string) {
	switch node := value.(type) {
	case map[string]any:
		for key, child := range node {
			if key == "fn" || key == "fnRef" {
				if ref, ok := child.(string); ok && ref != "" && !checker.HasTriggerFn(ref) {
					*missing = append(*missing, ref)
				}
			} else {
				collectTriggerRefs(child, checker, missing)
			}
		}
	case []any:
		for _, child := range node {
			collectTriggerRefs(child, checker, missing)
		}
	}
}
