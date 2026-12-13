package workflow

import (
	"strings"
	"testing"

	gostore "github.com/coenddt/go-store"
)

var (
	gostoreContextViewer = gostore.Context{Roles: []string{"viewer"}}
	gostoreContextAdmin  = gostore.Context{Roles: []string{"admin"}}
	gostoreContextOps    = gostore.Context{Roles: []string{"ops"}}
)

func goodDefn() map[string]any {
	return map[string]any{
		"name": "wf1",
		"steps": []any{
			map[string]any{"op": "query", "as": "user", "gql": "User($condition:@c0){_id,name}", "params": map[string]any{"c0": map[string]any{"id": "{{input.id}}"}}},
			map[string]any{"op": "mutation", "model": "Audit", "data": map[string]any{"userId": "{{user._id}}", "n": "{{dec:{{input.n}},1}}"}},
			map[string]any{"op": "fail", "message": "missing", "when": map[string]any{"exists": "{{user.name}}", "is": false}},
		},
	}
}

func TestValidateGoodDefinition(t *testing.T) {
	if errs := Validate(goodDefn(), nil); len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
}

func TestValidateCollectsWhitelistAndForwardReferenceErrors(t *testing.T) {
	defn := map[string]any{
		"name": "__bad", "unknown": true,
		"steps": []any{
			map[string]any{"op": "parallel", "as": "x"},
			map[string]any{"op": "query", "as": "q", "gql": "User{_id}", "extra": 1, "params": map[string]any{"x": "{{missing.id}}"}},
			map[string]any{"op": "mutation", "model": "M", "data": map[string]any{}, "upsert": true},
			map[string]any{"op": "fail", "message": "x", "when": map[string]any{"eq": "{{input.x}}"}},
		},
	}
	errs := Validate(defn, nil)
	joined := strings.Join(errs, "\n")
	for _, fragment := range []string{"未知顶层字段", "未知步骤类型", "未知步骤字段", "不存在的 as", "upsert: true", "缺少右值键", "前缀保留"} {
		if !strings.Contains(joined, fragment) {
			t.Fatalf("missing %q in:\n%s", fragment, joined)
		}
	}
}

func TestRegistryIdempotentSameShapeAndRejectsChangedDefinition(t *testing.T) {
	runner := newTestRunner(t, Options{})
	defn := goodDefn()
	if err := runner.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := runner.Register(deepCopy(defn)); err != nil {
		t.Fatalf("same shape must be idempotent: %v", err)
	}
	changed := deepCopy(defn)
	changed["description"] = "different"
	if err := runner.Register(changed); err == nil {
		t.Fatal("changed same-name definition must be rejected")
	}
}

func TestRoleReadAndRunWhitelist(t *testing.T) {
	defn := map[string]any{"name": "secure", "read": []any{"admin"}, "run": []any{"ops"}, "steps": []any{
		map[string]any{"op": "fail", "message": "x"},
	}}
	registry := NewRegistry(nil, nil)
	if err := registry.Register(defn); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.Get("secure", &gostoreContextViewer); err == nil {
		t.Fatal("read must be denied for viewer")
	}
	if _, err := registry.Get("secure", &gostoreContextAdmin); err != nil {
		t.Fatal(err)
	}
	if evaluateRoles([]any{"ops"}, &gostoreContextViewer) {
		t.Fatal("viewer must not pass run whitelist")
	}
	if !evaluateRoles([]any{"ops"}, &gostoreContextOps) {
		t.Fatal("ops should pass")
	}
}
