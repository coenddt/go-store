package ask

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// BadOutput is a structured LLM-output validation failure. It is fed back to
// the model; it does not escape Ask unless retries are exhausted.
type BadOutput struct{ Detail map[string]any }

func (e *BadOutput) Error() string { return "badLlmOutput" }

func parseOutput(raw string) (gql string, params map[string]any, detail map[string]any, err error) {
	fail := func(message string) (string, map[string]any, map[string]any, error) {
		detail = map[string]any{"code": "badLlmOutput", "message": "LLM 输出不是合法的 {\"gql\",\"params\"} 单 JSON 对象", "detail": message, "raw": truncate(raw, 500)}
		return "", nil, detail, &BadOutput{Detail: detail}
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	var value any
	if err := decoder.Decode(&value); err != nil {
		return fail("JSON 解析失败: " + err.Error())
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return fail("输出必须恰为一个 JSON 对象，禁止第二个 JSON 值或尾随内容")
	}
	object, ok := value.(map[string]any)
	if !ok {
		kind := typeof(value)
		return fail("顶层不是 JSON 对象: " + kind)
	}
	if len(object) != 2 {
		return fail(fmt.Sprintf("键集合必须恰为 gql/params，实际: %s", jsonText(sortedKeys(object))))
	}
	if _, ok := object["gql"]; !ok {
		return fail("键集合必须恰为 gql/params，缺少 gql")
	}
	if _, ok := object["params"]; !ok {
		return fail("键集合必须恰为 gql/params，缺少 params")
	}
	gql, ok = object["gql"].(string)
	if !ok || strings.TrimSpace(gql) == "" {
		return fail("gql 必须为非空字符串")
	}
	params, ok = object["params"].(map[string]any)
	if !ok || params == nil {
		return fail("params 必须为 JSON 对象")
	}
	return gql, params, nil, nil
}

func truncate(value string, limit int) string {
	runes := []rune(value)
	if len(runes) <= limit {
		return value
	}
	return string(runes[:limit])
}

func typeof(value any) string {
	switch value.(type) {
	case nil:
		return "null"
	case []any:
		return "array"
	case string:
		return "string"
	case bool:
		return "boolean"
	case float64:
		return "number"
	default:
		return "object"
	}
}

func sortedKeys(object map[string]any) []string {
	keys := make([]string, 0, len(object))
	for key := range object {
		keys = append(keys, key)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}

func jsonText(value any) string {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(value)
	return strings.TrimSuffix(buffer.String(), "\n")
}
