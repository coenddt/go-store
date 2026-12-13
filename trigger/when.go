package trigger

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"

	gostore "github.com/coenddt/go-store"
)

var (
	rootPlaceholder   = regexp.MustCompile(`^\{\{root\.([A-Za-z0-9_.]+)\}\}$`)
	beforePlaceholder = regexp.MustCompile(`^\{\{before\.([A-Za-z0-9_.]+)\}\}$`)
)

func resolveValue(value any, scope gostore.TriggerScope) (any, error) {
	switch node := value.(type) {
	case string:
		if node == "{{now}}" {
			return scope.NowMS, nil
		}
		if match := rootPlaceholder.FindStringSubmatch(node); match != nil {
			return dig(scope.Root, match[1]), nil
		}
		if match := beforePlaceholder.FindStringSubmatch(node); match != nil {
			return dig(scope.Before, match[1]), nil
		}
		if strings.Contains(node, "{{root.") || strings.Contains(node, "{{before.") || strings.Contains(node, "{{now}}") {
			return nil, fmt.Errorf("ERR_TRIGGER_PLACEHOLDER:占位符必须独占字符串值（不支持内嵌拼接）：%s", node)
		}
		return node, nil
	case []any:
		out := make([]any, len(node))
		for i, item := range node {
			resolved, err := resolveValue(item, scope)
			if err != nil {
				return nil, err
			}
			out[i] = resolved
		}
		return out, nil
	case map[string]any:
		out := map[string]any{}
		for key, item := range node {
			resolved, err := resolveValue(item, scope)
			if err != nil {
				return nil, err
			}
			out[key] = resolved
		}
		return out, nil
	default:
		return value, nil
	}
}

func evalWhen(when map[string]any, scope gostore.TriggerScope) (bool, error) {
	if len(when) == 0 {
		return true, nil
	}
	if len(when) != 1 {
		return false, fmt.Errorf("ERR_TRIGGER_WHEN:when 必须且只能有一个算子键")
	}
	for op, raw := range when {
		args, _ := raw.([]any)
		switch op {
		case "and":
			for _, item := range args {
				condition, _ := item.(map[string]any)
				ok, err := evalWhen(condition, scope)
				if err != nil || !ok {
					return ok, err
				}
			}
			return true, nil
		case "or":
			for _, item := range args {
				condition, _ := item.(map[string]any)
				ok, err := evalWhen(condition, scope)
				if err != nil {
					return false, err
				}
				if ok {
					return true, nil
				}
			}
			return false, nil
		case "not":
			condition, _ := raw.(map[string]any)
			ok, err := evalWhen(condition, scope)
			return !ok, err
		case "in":
			if len(args) != 2 {
				return false, fmt.Errorf("ERR_TRIGGER_WHEN:in 需要两个参数")
			}
			left, err := resolveValue(args[0], scope)
			if err != nil {
				return false, err
			}
			right, err := resolveValue(args[1], scope)
			if err != nil {
				return false, err
			}
			return contains(right, left), nil
		case "eq", "ne", "gt", "gte", "lt", "lte":
			if len(args) != 2 {
				return false, fmt.Errorf("ERR_TRIGGER_WHEN:%s 需要两个参数", op)
			}
			left, err := resolveValue(args[0], scope)
			if err != nil {
				return false, err
			}
			right, err := resolveValue(args[1], scope)
			if err != nil {
				return false, err
			}
			return compare(op, left, right), nil
		default:
			return false, fmt.Errorf("ERR_TRIGGER_WHEN:未知算子 %s", op)
		}
	}
	return true, nil
}

func compare(op string, left, right any) bool {
	switch op {
	case "eq":
		return reflect.DeepEqual(left, right)
	case "ne":
		return !reflect.DeepEqual(left, right)
	}
	a, aOK := asFloat(left)
	b, bOK := asFloat(right)
	if !aOK || !bOK {
		return false
	}
	switch op {
	case "gt":
		return a > b
	case "gte":
		return a >= b
	case "lt":
		return a < b
	case "lte":
		return a <= b
	}
	return false
}

func asFloat(value any) (float64, bool) {
	switch number := value.(type) {
	case int:
		return float64(number), true
	case int64:
		return float64(number), true
	case float64:
		return number, true
	case jsonNumber:
		f, err := number.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

type jsonNumber interface{ Float64() (float64, error) }

func contains(haystack, needle any) bool {
	values := reflect.ValueOf(haystack)
	if !values.IsValid() || values.Kind() != reflect.Slice && values.Kind() != reflect.Array {
		return false
	}
	for i := 0; i < values.Len(); i++ {
		if reflect.DeepEqual(values.Index(i).Interface(), needle) {
			return true
		}
	}
	return false
}
