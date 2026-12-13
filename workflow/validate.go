package workflow

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

var (
	ops        = []string{"query", "mutation", "fail"}
	whenParams = map[string]string{"exists": "is", "is": "than", "eq": "than", "ne": "than", "lt": "than", "lte": "than", "gt": "than", "gte": "than"}
	topFields  = stringSet("name", "steps", "read", "write", "run", "denyRead", "description")
	stepFields = map[string]map[string]bool{
		"query":    stringSet("op", "as", "gql", "params", "when"),
		"mutation": stringSet("op", "as", "model", "data", "match", "upsert", "when"),
		"fail":     stringSet("op", "message", "when"),
	}
	required  = map[string][]string{"query": {"as", "gql"}, "mutation": {"model", "data"}, "fail": {"message"}}
	outerPH   = regexp.MustCompile(`\{\{(?:[^{}]|\{\{[^{}]*\}\})*\}\}`)
	numberSeg = regexp.MustCompile(`^\d+$`)
	numberLit = regexp.MustCompile(`^-?\d+(\.\d+)?$`)
)

// Validate returns all definition errors; an empty slice means valid.
func Validate(defn map[string]any, feedback Feedback) []string {
	errs := []string{}
	if defn == nil {
		return []string{"defn 须为 JSON 对象"}
	}
	name, _ := defn["name"].(string)
	if name == "" {
		errs = append(errs, "name 必填（非空字符串）")
	} else if strings.HasPrefix(name, "__") {
		errs = append(errs, fmt.Sprintf("name %q 以 __ 开头（前缀保留给内建 schema，禁止用于工作流）", name))
	}
	for key := range defn {
		if !topFields[key] {
			errs = append(errs, fmt.Sprintf("未知顶层字段 %q（白名单: %s）", key, jsonList(topFields)))
		}
	}
	for _, key := range []string{"read", "write", "run"} {
		value, exists := defn[key]
		if !exists || value == nil {
			continue
		}
		list, ok := stringSlice(value)
		if !ok {
			errs = append(errs, key+" 白名单须为字符串数组")
		} else if len(list) == 0 && feedback != nil {
			feedback(Event{Type: "warning", Code: "workflowWhitelistEmptyAsUnconfigured", Layer: "workflow",
				Message: fmt.Sprintf("workflow %q 的 %s 是空名单，按「未配置」放行（旧语义，避免升级即 403）", name, key),
				Hint:    "如需显式拒绝读，请改用顶层 denyRead"})
		}
	}
	if deny, exists := defn["denyRead"]; exists && deny != nil {
		if _, ok := deny.(bool); !ok {
			errs = append(errs, "denyRead 须为布尔值（显式拒绝读开关，口径以 core 为准）")
		}
	}
	steps, ok := defn["steps"].([]any)
	if !ok || len(steps) == 0 {
		errs = append(errs, "steps 必填（非空数组，线性步骤序列）")
		return errs
	}
	defined := map[string]bool{}
	for i, raw := range steps {
		step, ok := raw.(map[string]any)
		if !ok {
			errs = append(errs, fmt.Sprintf("steps[%d]: 步骤须为 JSON 对象", i))
			continue
		}
		where := fmt.Sprintf("steps[%d]", i)
		op, _ := step["op"].(string)
		if !contains(ops, op) {
			errs = append(errs, fmt.Sprintf("%s: WORKFLOW_UNSUPPORTED 未知步骤类型 %s（首批白名单: %s；循环/并行/子工作流/审批节点均不支持）", where, compactJSON(op), jsonText(ops)))
			continue
		}
		for key := range step {
			if !stepFields[op][key] {
				errs = append(errs, fmt.Sprintf("%s: 未知步骤字段 %q（%s 白名单: %s）", where, key, op, jsonList(stepFields[op])))
			}
		}
		for _, key := range required[op] {
			value, exists := step[key]
			if !exists || value == nil || value == "" {
				errs = append(errs, fmt.Sprintf("%s: %s 步骤缺少必填字段 %q", where, op, key))
			}
		}
		asName, _ := step["as"].(string)
		if (op == "query" || op == "mutation") && asName != "" && defined[asName] {
			errs = append(errs, fmt.Sprintf("%s: as %q 重复（引用歧义，禁止覆盖）", where, asName))
		}
		if op == "mutation" && truthy(step["upsert"]) && step["match"] == nil {
			errs = append(errs, fmt.Sprintf("%s: upsert: true 须提供 match 条件", where))
		}
		if when, exists := step["when"]; exists && when != nil {
			errs = validateWhen(when, errs, where+".when")
		}
		if op == "query" {
			if gql, _ := step["gql"].(string); strings.Contains(gql, "{{") {
				errs = append(errs, where+": gql 内嵌占位符不支持（注入面）；动态参数请走 params 绑定")
			}
		}
		for key, value := range step {
			if key == "op" || key == "gql" {
				continue
			}
			for _, expression := range scanPlaceholders(value) {
				errs = checkExpression(expression, defined, errs, where)
			}
		}
		if (op == "query" || op == "mutation") && asName != "" {
			defined[asName] = true
		}
	}
	return errs
}

func validateWhen(raw any, errs []string, where string) []string {
	when, ok := raw.(map[string]any)
	if !ok {
		return append(errs, where+": 须为 JSON 对象")
	}
	op := ""
	paramKey := ""
	if _, exists := when["exists"]; exists {
		op, paramKey = "exists", "is"
	} else {
		for _, candidate := range sortedWhenOps() {
			if _, exists := when[candidate]; exists {
				op, paramKey = candidate, whenParams[candidate]
				break
			}
		}
	}
	if op == "" {
		return append(errs, fmt.Sprintf("%s: 须恰一个白名单算子 %s", where, jsonText(sortedWhenOps())))
	}
	for key := range when {
		if key != op && key != paramKey {
			errs = append(errs, fmt.Sprintf("%s: 未知参数键 %q（%s 算子右值键为 %q）", where, key, op, paramKey))
		}
	}
	if op != "exists" {
		if _, exists := when[paramKey]; !exists {
			errs = append(errs, fmt.Sprintf("%s: %s 算子缺少右值键 %q", where, op, paramKey))
		}
	}
	return errs
}

func checkExpression(inner string, defined map[string]bool, errs []string, where string) []string {
	if strings.HasPrefix(inner, "input.") {
		path := strings.TrimPrefix(inner, "input.")
		if path == "" || hasNumericSegment(path) {
			errs = append(errs, fmt.Sprintf("%s: 占位符 {{%s}} 路径非法（首批不支持数组下标段）", where, inner))
		}
		return errs
	}
	if strings.HasPrefix(inner, "dec:") {
		parts := strings.Split(strings.TrimPrefix(inner, "dec:"), ",")
		if len(parts) != 2 {
			return append(errs, fmt.Sprintf("%s: 占位符 {{%s}} dec 须恰两个操作数 dec:<a>,<b>", where, inner))
		}
		for _, raw := range parts {
			part := strings.TrimSpace(raw)
			if strings.HasPrefix(part, "{{") && strings.HasSuffix(part, "}}") {
				errs = checkExpression(part[2:len(part)-2], defined, errs, where)
			} else if !numberLit.MatchString(part) {
				errs = append(errs, fmt.Sprintf("%s: 占位符 {{%s}} 操作数 %q 须为占位符或数字字面量", where, inner, part))
			}
		}
		return errs
	}
	segments := strings.Split(inner, ".")
	asName := segments[0]
	if asName == "" {
		return append(errs, fmt.Sprintf("%s: 占位符 {{%s}} 缺少 as 名", where, inner))
	}
	if !defined[asName] {
		available := make([]string, 0, len(defined))
		for name := range defined {
			available = append(available, name)
		}
		sort.Strings(available)
		errs = append(errs, fmt.Sprintf("%s: 占位符 {{%s}} 引用了不存在的 as %q（前向可用: %s；后向引用不支持）", where, inner, asName, jsonText(available)))
		return errs
	}
	if len(segments) > 1 && hasNumericSegment(strings.Join(segments[1:], ".")) {
		errs = append(errs, fmt.Sprintf("%s: 占位符 {{%s}} 路径非法（首批不支持数组下标段）", where, inner))
	}
	return errs
}

func scanPlaceholders(value any) []string {
	out := []string{}
	var walk func(any)
	walk = func(current any) {
		switch typed := current.(type) {
		case string:
			for _, match := range outerPH.FindAllStringSubmatch(typed, -1) {
				out = append(out, strings.TrimSuffix(strings.TrimPrefix(match[0], "{{"), "}}"))
			}
		case []any:
			for _, item := range typed {
				walk(item)
			}
		case map[string]any:
			for _, item := range typed {
				walk(item)
			}
		}
	}
	walk(value)
	return out
}

func stringSlice(value any) ([]string, bool) {
	raw, ok := value.([]any)
	if !ok {
		if items, ok := value.([]string); ok {
			return items, true
		}
		return nil, false
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		text, ok := item.(string)
		if !ok {
			return nil, false
		}
		out = append(out, text)
	}
	return out, true
}

func hasNumericSegment(path string) bool {
	for _, segment := range strings.Split(path, ".") {
		if numberSeg.MatchString(segment) {
			return true
		}
	}
	return false
}

func sortedWhenOps() []string {
	out := make([]string, 0, len(whenParams))
	for op := range whenParams {
		out = append(out, op)
	}
	sort.Strings(out)
	return out
}

func stringSet(values ...string) map[string]bool {
	set := map[string]bool{}
	for _, value := range values {
		set[value] = true
	}
	return set
}

func contains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func jsonList(set map[string]bool) string {
	values := make([]string, 0, len(set))
	for value := range set {
		values = append(values, value)
	}
	sort.Strings(values)
	return jsonText(values)
}

func jsonText(value any) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

func compactJSON(value any) string { return jsonText(value) }

func truthy(value any) bool { result, _ := value.(bool); return result }
