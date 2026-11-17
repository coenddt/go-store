// example_test.go —— godoc 级用法演示（无 // Output: 时仅编译校验，不执行，
// 避免依赖本机 FFI cdylib 的环境耦合）。
package gostore_test

import (
	"context"
	"fmt"

	gostore "github.com/coenddt/go-store"
)

// ExampleStore 演示最小生命周期：注册 schema → 建表 → 写入 → GQL 查询 → 关闭。
func ExampleStore() {
	s, err := gostore.Open("sqlite::memory:")
	if err != nil {
		fmt.Println("open:", err)
		return
	}
	defer func() { _ = s.Close() }()

	schema := map[string]any{
		"name":       "user",
		"collection": "user",
		"idPrefix":   "u",
		"fields": map[string]any{
			"name": map[string]any{"type": "string"},
			"age":  map[string]any{"type": "number"},
		},
	}
	if err := s.Register(schema); err != nil {
		fmt.Println("register:", err)
		return
	}
	if err := s.EnsureTables(schema); err != nil {
		fmt.Println("ensure tables:", err)
		return
	}

	ctx := context.Background()
	doc, err := s.Insert(ctx, "user", map[string]any{"name": "alice", "age": 30}, nil)
	if err != nil {
		fmt.Println("insert:", err)
		return
	}
	rows, err := s.Query(ctx, "user($condition: @c0) { name, age }",
		map[string]any{"c0": map[string]any{"_id": doc["_id"]}}, nil)
	if err != nil {
		fmt.Println("query:", err)
		return
	}
	_ = rows
}
