package workflow

import (
	"fmt"
	"reflect"
)

func evalWhen(when map[string]any, state *evalState) (bool, error) {
	op, paramKey := splitWhen(when)
	left, err := resolveTree(when[op], state, false)
	if err != nil {
		return false, err
	}
	var right any
	if raw, exists := when[paramKey]; exists {
		right, err = resolveTree(raw, state, false)
		if err != nil {
			return false, err
		}
	}
	switch op {
	case "exists":
		present := left != nil
		want := true
		if raw, exists := when[paramKey]; exists {
			want = right != nil && right != false
			_ = raw
		}
		return present == want, nil
	case "is", "eq":
		return jsonEqual(left, right), nil
	case "ne":
		return !jsonEqual(left, right), nil
	case "lt", "lte", "gt", "gte":
		leftNumber, leftOK := asFloat(left)
		rightNumber, rightOK := asFloat(right)
		if !leftOK || !rightOK {
			return false, stepError(fmt.Sprintf("when 算子 %s 的操作数类型不可比: %s vs %s", op, typeName(left), typeName(right)))
		}
		switch op {
		case "lt":
			return leftNumber < rightNumber, nil
		case "lte":
			return leftNumber <= rightNumber, nil
		case "gt":
			return leftNumber > rightNumber, nil
		default:
			return leftNumber >= rightNumber, nil
		}
	default:
		return false, stepError(fmt.Sprintf("when 算子 %q 未注册", op))
	}
}

func splitWhen(when map[string]any) (op, paramKey string) {
	if _, exists := when["exists"]; exists {
		return "exists", "is"
	}
	for _, candidate := range sortedWhenOps() {
		if _, exists := when[candidate]; exists {
			return candidate, whenParams[candidate]
		}
	}
	return "", ""
}

func jsonEqual(left, right any) bool {
	lf, lok := asFloat(left)
	rf, rok := asFloat(right)
	if lok && rok {
		return lf == rf
	}
	// JavaScript strict equality does not coerce numbers and booleans.
	if lok != rok {
		return false
	}
	lb, lok := left.(bool)
	rb, rok := right.(bool)
	if lok || rok {
		return lok && rok && lb == rb
	}
	return reflect.DeepEqual(left, right)
}
