package workflow

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var (
	fullPH  = regexp.MustCompile(`^\{\{(?:[^{}]|\{\{[^{}]*\}\})*\}\}$`)
	innerPH = regexp.MustCompile(`\{\{([^{}]*)\}\}`)
)

type evalState struct {
	input map[string]any
	ctx   map[string]any
}

func resolveTree(value any, state *evalState, strict bool) (any, error) {
	switch typed := value.(type) {
	case string:
		return resolveString(typed, state, strict)
	case []any:
		out := make([]any, len(typed))
		for i, item := range typed {
			resolved, err := resolveTree(item, state, strict)
			if err != nil {
				return nil, err
			}
			out[i] = resolved
		}
		return out, nil
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			resolved, err := resolveTree(item, state, strict)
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

func resolveString(text string, state *evalState, strict bool) (any, error) {
	if fullPH.MatchString(text) {
		inner := strings.TrimSpace(text[2 : len(text)-2])
		return resolveExpression(inner, state, strict, text)
	}
	if strings.Contains(text, "{{") {
		var resolveErr error
		out := innerPH.ReplaceAllStringFunc(text, func(match string) string {
			if resolveErr != nil {
				return match
			}
			inner := match[2 : len(match)-2]
			value, err := resolveExpression(inner, state, strict, match)
			if err != nil {
				resolveErr = err
				return match
			}
			rendered, err := scalarString(value)
			if err != nil {
				resolveErr = fmt.Errorf("内嵌占位符仅支持标量值，收到 %s", typeName(value))
				return match
			}
			return rendered
		})
		if resolveErr != nil {
			return nil, resolveErr
		}
		return out, nil
	}
	return text, nil
}

func resolveExpression(inner string, state *evalState, strict bool, whole string) (any, error) {
	if strings.HasPrefix(inner, "input.") {
		return dig(state.input, strings.TrimPrefix(inner, "input."), strict, whole)
	}
	if strings.HasPrefix(inner, "dec:") {
		parts := strings.Split(strings.TrimPrefix(inner, "dec:"), ",")
		values := make([]float64, 2)
		for i, raw := range parts {
			part := strings.TrimSpace(raw)
			var value any
			if strings.HasPrefix(part, "{{") && strings.HasSuffix(part, "}}") {
				resolved, err := resolveExpression(part[2:len(part)-2], state, strict, part)
				if err != nil {
					return nil, err
				}
				value = resolved
			} else {
				number, err := strconv.ParseFloat(part, 64)
				if err != nil {
					return nil, stepError(fmt.Sprintf("占位符 %s dec 操作数须为数值", whole))
				}
				value = number
			}
			number, ok := asFloat(value)
			if !ok {
				return nil, stepError(fmt.Sprintf("占位符 %s dec 操作数 %s 须为数值，收到 %s", whole, []string{"a", "b"}[i], typeName(value)))
			}
			values[i] = number
		}
		return values[0] - values[1], nil
	}
	segments := strings.Split(inner, ".")
	asName := segments[0]
	value, exists := state.ctx[asName]
	if !exists {
		if strict {
			return nil, stepError(fmt.Sprintf("占位符 %s 引用的 as %q 无可用结果（该步骤可能被 when 跳过或尚未执行）", whole, asName))
		}
		return nil, nil
	}
	if len(segments) == 1 {
		return value, nil
	}
	return dig(value, strings.Join(segments[1:], "."), strict, whole)
}

func dig(root any, path string, strict bool, whole string) (any, error) {
	current := root
	for _, segment := range strings.Split(path, ".") {
		object, ok := current.(map[string]any)
		if !ok {
			if strict {
				return nil, stepError(fmt.Sprintf("占位符 %s 解析失败: 路径 %q 不存在", whole, path))
			}
			return nil, nil
		}
		next, exists := object[segment]
		if !exists {
			if strict {
				return nil, stepError(fmt.Sprintf("占位符 %s 解析失败: 路径 %q 不存在", whole, path))
			}
			return nil, nil
		}
		current = next
	}
	return current, nil
}

func scalarString(value any) (string, error) {
	switch typed := value.(type) {
	case string:
		return typed, nil
	case bool:
		return strconv.FormatBool(typed), nil
	case int:
		return strconv.Itoa(typed), nil
	case int64:
		return strconv.FormatInt(typed, 10), nil
	case float64:
		return strconv.FormatFloat(typed, 'g', -1, 64), nil
	case jsonNumber:
		return typed.String(), nil
	default:
		return "", fmt.Errorf("not scalar")
	}
}

type jsonNumber interface{ String() string }

func asFloat(value any) (float64, bool) {
	switch typed := value.(type) {
	case int:
		return float64(typed), true
	case int64:
		return float64(typed), true
	case float64:
		return typed, true
	case float32:
		return float64(typed), true
	default:
		return 0, false
	}
}

func typeName(value any) string {
	if value == nil {
		return "NoneType"
	}
	switch value.(type) {
	case bool:
		return "bool"
	case int, int64:
		return "int"
	case float32, float64:
		return "float"
	case string:
		return "str"
	case []any:
		return "list"
	case map[string]any:
		return "dict"
	default:
		return fmt.Sprintf("%T", value)
	}
}

func stepError(message string) error { return &StepFailure{Message: message} }
