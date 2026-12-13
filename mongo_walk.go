package gostore

import "strings"

// collectMongoLookupAliases mirrors naming.collectRels: relation declarations
// and every pipeline $lookup.as are opaque relation aliases.
func collectMongoLookupAliases(value any, relations map[string]string) {
	switch node := value.(type) {
	case []any:
		for _, item := range node {
			collectMongoLookupAliases(item, relations)
		}
	case map[string]any:
		if lookup, ok := node["$lookup"].(map[string]any); ok {
			if as, ok := lookup["as"].(string); ok && as != "" {
				relations[as] = ""
			}
		}
		for _, child := range node {
			collectMongoLookupAliases(child, relations)
		}
	}
}

func walkMongoValue(value any, relations map[string]string, refs bool) (any, error) {
	switch node := value.(type) {
	case []any:
		out := make([]any, len(node))
		for i, item := range node {
			translated, err := walkMongoValue(item, relations, refs)
			if err != nil {
				return nil, err
			}
			out[i] = translated
		}
		return out, nil
	case map[string]any:
		out := make(map[string]any, len(node))
		for key, child := range node {
			if key == "$literal" {
				out[key] = child
				continue
			}
			if key == "$lookup" {
				lookup, err := mongoLookup(child, relations)
				if err != nil {
					return nil, err
				}
				out[key] = lookup
				continue
			}
			translatedKey, err := mongoKey(key, relations)
			if err != nil {
				return nil, err
			}
			childRefs := refs || key == "$expr"
			translated, err := walkMongoValue(child, relations, childRefs)
			if err != nil {
				return nil, err
			}
			out[translatedKey] = translated
		}
		return out, nil
	case string:
		if refs && strings.HasPrefix(node, "$") && !strings.HasPrefix(node, "$$") {
			key, err := mongoKey(strings.TrimPrefix(node, "$"), relations)
			if err != nil {
				return nil, err
			}
			return "$" + key, nil
		}
		return node, nil
	default:
		return value, nil
	}
}

func mongoLookup(value any, relations map[string]string) (any, error) {
	obj, ok := value.(map[string]any)
	if !ok {
		return value, nil
	}
	out := map[string]any{}
	for key, child := range obj {
		switch key {
		case "as":
			out[key] = child
		case "from", "localField", "foreignField":
			text, ok := child.(string)
			if !ok {
				out[key] = child
				continue
			}
			physical, err := mongoKey(text, map[string]string{})
			if err != nil {
				return nil, err
			}
			out[key] = physical
		case "let":
			translated, err := walkMongoValue(child, relations, true)
			if err != nil {
				return nil, err
			}
			out[key] = translated
		default:
			translated, err := walkMongoValue(child, relations, true)
			if err != nil {
				return nil, err
			}
			out[key] = translated
		}
	}
	return out, nil
}
