package gostore

import "fmt"

// MutationIDPool walks the same relation tree as Node _newIdPool and supplies
// one fresh ID for every node that needs one. Relationship definitions come
// from core's canonical schema export, not from request data.
func (s *Store) mutationIDPool(schema string, data map[string]any) ([]string, error) {
	s.mu.RLock()
	defn := s.definitions[schema]
	s.mu.RUnlock()
	if defn == nil {
		return nil, fmt.Errorf("schema %s 未注册", schema)
	}
	pool := []string{}
	if err := s.collectMutationIDs(defn, data, &pool); err != nil {
		return nil, err
	}
	return pool, nil
}

func (s *Store) collectMutationIDs(defn map[string]any, node any, pool *[]string) error {
	obj, ok := node.(map[string]any)
	if !ok || obj == nil {
		return nil
	}
	prefix, _ := defn["idPrefix"].(string)
	if !isTruthyID(obj["_id"]) && prefix != "" {
		*pool = append(*pool, s.rng.generateID(prefix))
	}
	relations, _ := defn["relations"].(map[string]any)
	for name, rawRel := range relations {
		value, exists := obj[name]
		if !exists || value == nil {
			continue
		}
		rel, _ := rawRel.(map[string]any)
		model, _ := rel["model"].(string)
		if model == "" {
			return fmt.Errorf("mutation 关系 %s 缺少 model", name)
		}
		s.mu.RLock()
		childDef := s.definitions[model]
		s.mu.RUnlock()
		if childDef == nil {
			return fmt.Errorf("关系 %s 指向的 schema %s 未注册", name, model)
		}
		switch children := value.(type) {
		case []any:
			for _, child := range children {
				if err := s.collectMutationIDs(childDef, child, pool); err != nil {
					return err
				}
			}
		case []map[string]any:
			for _, child := range children {
				if err := s.collectMutationIDs(childDef, child, pool); err != nil {
					return err
				}
			}
		default:
			if err := s.collectMutationIDs(childDef, value, pool); err != nil {
				return err
			}
		}
	}
	return nil
}

func isTruthyID(v any) bool {
	switch t := v.(type) {
	case nil:
		return false
	case string:
		return t != ""
	case bool:
		return t
	case float64:
		return t != 0
	case int64:
		return t != 0
	case int:
		return t != 0
	default:
		return true
	}
}
