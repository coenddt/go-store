// api_parity_test.go —— 跨端 API（Go ↔ Node ↔ Rust host）语义对齐测试。
// 口径依据：nodejs-store/src/index.js 对应方法注释与 rust-store core 测试（家族行为基准）。
package gostore

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"
)

// TestUnregisterIdempotent 注销语义：已注册可注销、未知 name 幂等成功
// （回滚/补偿清单可整份重放）、注销后查询显式报错、同名重注册成功。
func TestUnregisterIdempotent(t *testing.T) {
	s := freshStore(t)
	ctx := context.Background()
	if err := s.Unregister("user"); err != nil {
		t.Fatalf("注销已注册 schema 失败: %v", err)
	}
	// 未知 name 幂等成功（core 判决，宿主不二次判断）
	if err := s.Unregister("user"); err != nil {
		t.Fatalf("重复注销应幂等成功: %v", err)
	}
	if err := s.Unregister("ghost"); err != nil {
		t.Fatalf("注销未知 schema 应幂等成功: %v", err)
	}
	if s.idPrefix("user") != "" || s.SchemaFieldsKeys("user") != nil || s.SchemaFields("user") != nil {
		t.Fatal("注销成功后 user 宿主镜像必须清除")
	}
	if _, ok := s.definitions["user"]; ok {
		t.Fatal("注销成功后 definitions 不得保留 user")
	}
	if _, ok := s.definitions["userDeleted"]; ok {
		t.Fatal("注销成功后派生归档镜像必须清除")
	}

	names, err := s.ListSchemas()
	if err != nil {
		t.Fatalf("ListSchemas: %v", err)
	}
	for _, n := range names {
		if n == "user" {
			t.Fatalf("注销后 ListSchemas 不应含 user: %v", names)
		}
	}
	if _, err := s.Query(ctx, "user { name }", nil, nil); err == nil {
		t.Fatalf("注销后查询应显式报错")
	}

	// 同名重注册成功（core 侧版本号从 1 重新计数）
	userSchema := map[string]any{
		"name":       "user",
		"collection": "user",
		"idPrefix":   "u",
		"fields":     map[string]any{"name": map[string]any{"type": "string"}},
	}
	if err := s.Register(userSchema); err != nil {
		t.Fatalf("重注册失败: %v", err)
	}
	if err := s.EnsureTables(userSchema); err != nil {
		t.Fatalf("重注册后建表失败: %v", err)
	}
}

// TestSchemaDefinitionExport 定义导出：name/collection/fields 三键；
// fields 按声明序、每字段 9 键（type/required/default/read/write/fields/strategy/dim/metric）；
// 未注册 schema 由 core 显式报错（禁静默）。
func TestSchemaDefinitionExport(t *testing.T) {
	s := freshStore(t)

	defn, err := s.SchemaDefinition("user")
	if err != nil {
		t.Fatalf("SchemaDefinition: %v", err)
	}
	if defn["name"] != "user" || defn["collection"] != "user" {
		t.Fatalf("定义导出顶层 = %v", defn)
	}
	fields, _ := defn["fields"].(map[string]any)
	if fields == nil || fields["name"] == nil || fields["age"] == nil {
		t.Fatalf("fields 应含 name/age: %v", fields)
	}
	for fname, fdef := range fields {
		fm, _ := fdef.(map[string]any)
		if fm == nil {
			t.Fatalf("字段 %s 定义应为对象: %v", fname, fdef)
		}
		for _, key := range []string{"type", "required", "default", "read", "write",
			"fields", "strategy", "dim", "metric"} {
			if _, ok := fm[key]; !ok {
				t.Fatalf("字段 %s 定义缺键 %s: %v", fname, key, fm)
			}
		}
	}
	nameDef, _ := fields["name"].(map[string]any)
	if nameDef["type"] != "string" {
		t.Fatalf("name.type 应为 string: %v", nameDef["type"])
	}

	if _, err := s.SchemaDefinition("ghost"); err == nil {
		t.Fatalf("未注册 schema 应显式报错")
	}
}

// TestRequireContextSwitch 上下文强制开关：默认关闭 = fail-open；开启后
// ctx 缺失报 ERR_NO_CONTEXT（fail-secure）、带上下文放行；关闭恢复直通。
func TestRequireContextSwitch(t *testing.T) {
	s := freshStore(t)
	ctx := context.Background()

	need, err := s.RequireContext()
	if err != nil || need {
		t.Fatalf("默认应 fail-open: %v, %v", need, err)
	}

	if err := s.SetRequireContext(true); err != nil {
		t.Fatalf("SetRequireContext(true): %v", err)
	}
	need, err = s.RequireContext()
	if err != nil || !need {
		t.Fatalf("开启后 RequireContext = %v, %v", need, err)
	}
	if _, err := s.Query(ctx, "user { name }", nil, nil); err == nil ||
		!strings.Contains(err.Error(), "ERR_NO_CONTEXT") {
		t.Fatalf("开启后无 ctx 查询应报 ERR_NO_CONTEXT: %v", err)
	}
	if _, err := s.Query(ctx, "user { name }", nil, &Context{UserID: "u1"}); err != nil {
		t.Fatalf("带用户 ctx 查询应放行: %v", err)
	}

	if err := s.SetRequireContext(false); err != nil {
		t.Fatalf("SetRequireContext(false): %v", err)
	}
	if _, err := s.Query(ctx, "user { name }", nil, nil); err != nil {
		t.Fatalf("关闭后应恢复直通: %v", err)
	}
	need, _ = s.RequireContext()
	if need {
		t.Fatalf("关闭后 RequireContext 应为 false")
	}
}

// TestApplyWriteComputesChannel 写路径结果回喂通道（与 Rust host 同规）：
// 无 fn 计算列 → 原样透传；fn: true 而本通道 fn_registry=None → 显式报错；
// 不补默认值（默认值只在 insert 物化一次，D1）。
func TestApplyWriteComputesChannel(t *testing.T) {
	s := freshStore(t)

	// 透传：user 无 fn 计算列，返回与输入等值
	doc := map[string]any{"name": "alice", "age": float64(30)}
	out, err := s.ApplyWriteComputes("user", doc)
	if err != nil {
		t.Fatalf("ApplyWriteComputes 透传失败: %v", err)
	}
	if out["name"] != "alice" || out["age"] != float64(30) {
		t.Fatalf("透传结果 = %v", out)
	}

	// fn: true → 本通道显式报错（core「未注册同步实现」，禁静默跳过）
	// （fn 计算列声明在 computes 块，与 TestComputedColumns 同款形态）
	postSchema := map[string]any{
		"name":       "post",
		"collection": "post",
		"idPrefix":   "p",
		"fields":     map[string]any{"title": map[string]any{"type": "string"}},
		"computes": map[string]any{
			"slug": map[string]any{"type": "string", "fn": true, "fnRef": "goSlug"},
		},
	}
	if err := s.Register(postSchema); err != nil {
		t.Fatalf("注册 post 失败: %v", err)
	}
	if _, err := s.ApplyWriteComputes("post", map[string]any{"title": "t"}); err == nil ||
		!strings.Contains(err.Error(), "未注册同步实现") {
		t.Fatalf("fn:true 而通道无 fn_registry 应显式报错: %v", err)
	}

	// 不补默认值：doc 缺 default 字段时原样返回、不物化默认值
	profileSchema := map[string]any{
		"name":       "profile",
		"collection": "profile",
		"idPrefix":   "pf",
		"fields": map[string]any{
			"bio":    map[string]any{"type": "string", "default": "n/a"},
			"region": map[string]any{"type": "string"},
		},
	}
	if err := s.Register(profileSchema); err != nil {
		t.Fatalf("注册 profile 失败: %v", err)
	}
	out, err = s.ApplyWriteComputes("profile", map[string]any{"region": "cn"})
	if err != nil {
		t.Fatalf("ApplyWriteComputes(profile) 失败: %v", err)
	}
	if _, has := out["bio"]; has {
		t.Fatalf("不应补默认值（D1）：out = %v", out)
	}
	if _, err := s.ApplyWriteComputes("ghost", map[string]any{}); err == nil {
		t.Fatalf("未注册 schema 应显式报错")
	}
}

// TestOpenWithDBInject 注入式后端构造（跨端能力对齐 rust-store/host 多后端面）：
// 注入 sqlite *sql.DB 全链路等价；空 backend / nil db 显式报错（禁静默回落）。
// 未知 backend 由 core 在首条命令翻译时显式报错（判决唯一在 core）。
func TestOpenWithDBInject(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	s, err := OpenWithDB("sqlite", db)
	if err != nil {
		t.Fatalf("OpenWithDB(sqlite): %v", err)
	}
	defer func() { _ = s.Close() }()

	if err := s.Register(userSchemaDefn()); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := s.EnsureTables(userSchemaDefn()); err != nil {
		t.Fatalf("EnsureTables: %v", err)
	}
	ctx := context.Background()
	doc, err := s.Insert(ctx, "user", map[string]any{"name": "alice", "age": float64(30)}, nil)
	if err != nil {
		t.Fatalf("Insert: %v", err)
	}
	rows, err := s.Query(ctx, "user($condition: @c0) { name }",
		map[string]any{"c0": map[string]any{"_id": doc["_id"]}}, nil)
	if err != nil || len(rows) != 1 || rows[0]["name"] != "alice" {
		t.Fatalf("注入连接全链路查询应等价: %v, %v", rows, err)
	}

	if _, err := OpenWithDB("", db); err == nil {
		t.Fatalf("空 backend 应显式报错")
	}
	if _, err := OpenWithDB("sqlite", nil); err == nil {
		t.Fatalf("nil db 应显式报错")
	}
}

// TestSerializationErrorNotPanic FFI 入参不可序列化 → 显式报错而非 panic
// （对齐 Node JSON.stringify 抛错 / Rust serde 返 Err 的同源契约；mustCArg panic 已废除）。
func TestSerializationErrorNotPanic(t *testing.T) {
	s := freshStore(t)
	ctx := context.Background()
	if _, err := s.Insert(ctx, "user", map[string]any{"name": make(chan int)}, nil); err == nil ||
		!strings.Contains(err.Error(), "FFI 入参序列化失败") {
		t.Fatalf("不可序列化 data 应显式报错: %v", err)
	}
	if _, err := s.Query(ctx, "user { name }", map[string]any{"c0": make(chan int)}, nil); err == nil {
		t.Fatalf("不可序列化 params 应显式报错")
	}
}

// userSchemaDefn 与 freshStore 同款的 user schema（注入式测试复用）。
func userSchemaDefn() map[string]any {
	return map[string]any{
		"name":       "user",
		"collection": "user",
		"idPrefix":   "u",
		"fields": map[string]any{
			"name": map[string]any{"type": "string"},
			"age":  map[string]any{"type": "number"},
		},
	}
}

// TestRegistryProjectionSurfaces 注册表投射面：fields 键列表（字母序）/
// 定义树 / schema 清单 / 豁免角色 / 未配置姿态 / RBAC 可写字段。
func TestRegistryProjectionSurfaces(t *testing.T) {
	s := freshStore(t)
	testRegistryProjectionReads(t, s)
	testRegistryProjectionRBAC(t, s)
}

// testRegistryProjectionReads 只读投射面：fields 键列表（字母序）/ 定义树 / schema 清单。
func testRegistryProjectionReads(t *testing.T, s *Store) {
	if keys := s.SchemaFieldsKeys("user"); !reflect.DeepEqual(keys, []string{"age", "name"}) {
		t.Fatalf("SchemaFieldsKeys 应为字母序 [age name]: %v", keys)
	}
	if keys := s.SchemaFieldsKeys("ghost"); keys != nil {
		t.Fatalf("未注册 schema 应返回 nil: %v", keys)
	}

	fields := s.SchemaFields("user")
	if fields == nil || fields["name"] == nil || fields["age"] == nil {
		t.Fatalf("SchemaFields 应含 name/age: %v", fields)
	}
	if s.SchemaFields("ghost") != nil {
		t.Fatalf("未注册 schema 定义树应返回 nil")
	}

	names, err := s.ListSchemas()
	if err != nil {
		t.Fatalf("ListSchemas: %v", err)
	}
	var hasUser bool
	for _, n := range names {
		if n == "user" {
			hasUser = true
		}
	}
	if !hasUser {
		t.Fatalf("ListSchemas 应含 user: %v", names)
	}
}

// testRegistryProjectionRBAC 写入侧投射面：豁免角色 / 未配置姿态 / RBAC 可写字段裁剪。
func testRegistryProjectionRBAC(t *testing.T, s *Store) {
	if err := s.SetExemptRoles([]string{"admin"}); err != nil {
		t.Fatalf("SetExemptRoles: %v", err)
	}
	if err := s.SetExemptRoles([]string{}); err != nil { // 空清单 = 无豁免（清单化语义）
		t.Fatalf("SetExemptRoles(空清单): %v", err)
	}
	if err := s.SetExemptRoles(nil); err == nil {
		t.Fatalf("exempt_roles 通道无清除语义（仅 RBAC 策略通道 nil=清除），null 应显式报错")
	}

	if err := s.SetUnconfiguredPolicy("closed"); err != nil {
		t.Fatalf("SetUnconfiguredPolicy(closed): %v", err)
	}
	if err := s.SetUnconfiguredPolicy("open"); err != nil {
		t.Fatalf("SetUnconfiguredPolicy(open): %v", err)
	}
	if err := s.SetUnconfiguredPolicy("bogus"); err == nil {
		t.Fatalf("未知未配置姿态应显式报错（禁静默回落）")
	}

	// 策略未注入 / null ctx → nil 不裁剪（FFI 正常返回 null）
	wfields, err := s.RbacWritableFields("user", nil)
	if err != nil || wfields != nil {
		t.Fatalf("null ctx 应不裁剪: %v, %v", wfields, err)
	}

	// RBAC 注入后按 writeFields 裁剪（对齐 TestRbacReadableFieldsAndRowCondition 的 policy 形态）
	if err := s.SetRbac(map[string]any{
		"mode":  "enforce",
		"roles": map[string]any{"editor": map[string]any{}},
		"grants": []any{
			map[string]any{"role": "editor", "model": "user", "actions": []any{"insert"},
				"writeFields": []any{"name"}},
		},
	}); err != nil {
		t.Fatalf("SetRbac: %v", err)
	}
	editor := &Context{UserID: "u1", Roles: []string{"editor"}}
	wfields, err = s.RbacWritableFields("user", editor)
	if err != nil {
		t.Fatalf("RbacWritableFields: %v", err)
	}
	if !reflect.DeepEqual(wfields, []string{"name"}) {
		t.Fatalf("editor 可写字段应为 [name]: %v", wfields)
	}
}
