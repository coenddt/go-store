package mongodrivers

// explicitNulls aligns MongoDB with the store's three-state null contract:
// {field:null} means an explicit null, not "missing or null".
func explicitNulls(cmd map[string]any) map[string]any {
	if filter, ok := cmd["filter"].(map[string]any); ok {
		cmd["filter"] = normalizeFilter(filter, false)
	}
	if pipeline, ok := cmd["pipeline"].([]any); ok {
		for _, stage := range pipeline {
			if object, ok := stage.(map[string]any); ok {
				if match, ok := object["$match"].(map[string]any); ok {
					object["$match"] = normalizeFilter(match, false)
				}
			}
		}
	}
	return cmd
}

func normalizeFilter(value any, operatorContext bool) any {
	switch node := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(node))
		for key, child := range node {
			isOperator := len(key) > 0 && key[0] == '$'
			if child == nil && !operatorContext && !isOperator {
				out[key] = map[string]any{"$eq": nil, "$exists": true}
				continue
			}
			childOperatorContext := isOperator
			if isOperator && (key == "$or" || key == "$and" || key == "$nor") {
				childOperatorContext = false
			}
			out[key] = normalizeFilter(child, childOperatorContext)
		}
		return out
	case []any:
		out := make([]any, len(node))
		for i, child := range node {
			out[i] = normalizeFilter(child, operatorContext)
		}
		return out
	default:
		return value
	}
}
