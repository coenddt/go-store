package gostore

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// mongoIndexKeys returns physical keys in deterministic declaration order.
// _keyOrder is a host-only []string metadata extension for JSON maps whose
// original object order was lost. It is stripped before core registration.
func mongoIndexKeys(index map[string]any) ([]IndexKey, error) {
	raw, ok := index["keys"].(map[string]any)
	if !ok || len(raw) == 0 {
		return nil, nil
	}
	order := indexKeyOrder(index, raw)
	keys := make([]IndexKey, 0, len(order))
	for _, logical := range order {
		physical, err := mongoPhysicalPath(logical)
		if err != nil {
			return nil, err
		}
		keys = append(keys, IndexKey{Field: physical, Value: raw[logical]})
	}
	return keys, nil
}

func indexKeyOrder(index map[string]any, keys map[string]any) []string {
	out := make([]string, 0, len(keys))
	seen := map[string]bool{}
	if ordered, ok := index["_keyOrder"].([]string); ok {
		for _, field := range ordered {
			if _, exists := keys[field]; exists && !seen[field] {
				out = append(out, field)
				seen[field] = true
			}
		}
	}
	remaining := make([]string, 0, len(keys)-len(out))
	for field := range keys {
		if !seen[field] {
			remaining = append(remaining, field)
		}
	}
	sort.Strings(remaining)
	return append(out, remaining...)
}

func mongoPhysicalPath(path string) (string, error) {
	parts := strings.Split(path, ".")
	for i, part := range parts {
		physical, err := mongoPhysical(part)
		if err != nil {
			return "", err
		}
		parts[i] = physical
	}
	return strings.Join(parts, "."), nil
}

func mongoIndexName(keys []IndexKey) string {
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, key.Field+"_"+fmt.Sprint(key.Value))
	}
	return strings.Join(parts, "_")
}

func mongoIndexOptions(index map[string]any) map[string]any {
	options := map[string]any{}
	for key, value := range index {
		if key != "keys" && key != "options" && key != "_keyOrder" {
			options[key] = value
		}
	}
	if explicit, ok := index["options"].(map[string]any); ok {
		for key, value := range explicit {
			options[key] = value
		}
	}
	return options
}

func indexDirection(value any) (int, bool) {
	number, ok := indexInt64(value)
	if !ok || (number != 1 && number != -1) {
		return 0, false
	}
	return int(number), true
}

func indexInt64(value any) (int64, bool) {
	switch v := value.(type) {
	case int:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case float64:
		return int64(v), v == float64(int64(v))
	case float32:
		return int64(v), v == float32(int64(v))
	case json.Number:
		i, err := v.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

func indexInteger(value any) (int32, bool) {
	i, ok := indexInt64(value)
	return int32(i), ok && i == int64(int32(i))
}

func indexBool(value any) (bool, bool) {
	v, ok := value.(bool)
	return v, ok
}

func indexString(value any) (string, bool) {
	v, ok := value.(string)
	return v, ok
}
