// store_test.go —— 端到端集成测试：真实 SQLite（内存库）全链路。
// 场景与断言对齐 rust-store/host/tests/sqlite_e2e.rs（家族行为基准）：
// register → DDL → insert → GQL 查询 → 计算列（Go 回调桥）→ update（探针重入）→ remove（归档）。
package gostore

import (
	"context"
	"testing"
)

func freshStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open("sqlite::memory:")
	if err != nil {
		t.Fatalf("Open 失败: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	userSchema := map[string]any{
		"name":       "user",
		"collection": "user",
		"idPrefix":   "u",
		"fields": map[string]any{
			"name": map[string]any{"type": "string"},
			"age":  map[string]any{"type": "number"},
		},
	}
	if err := s.Register(userSchema); err != nil {
		t.Fatalf("注册失败: %v", err)
	}
	if err := s.EnsureTables(userSchema); err != nil {
		t.Fatalf("建表失败: %v", err)
	}
	return s
}

func TestInsertQueryUpdateRemove(t *testing.T) {
	s := freshStore(t)
	ctx := context.Background()

	uid := testInsertAndVerify(t, s, ctx)
	testQueryPaths(t, s, ctx, uid)
	testUpdateProbeReentry(t, s, ctx, uid)
	testDenyWriteRole(t, s, ctx, uid)
	testRemoveArchive(t, s, ctx, uid)
}

// testInsertAndVerify insert：返回值校验 + idPrefix + timestamps，返回文档 _id。
func testInsertAndVerify(t *testing.T, s *Store, ctx context.Context) string {
	doc, err := s.Insert(ctx, "user", map[string]any{"name": "alice", "age": int64(30)}, nil)
	if err != nil {
		t.Fatalf("insert 失败: %v", err)
	}
	if doc["name"] != "alice" {
		t.Fatalf("insert 返回 name = %v", doc["name"])
	}
	uid, _ := doc["_id"].(string)
	if len(uid) == 0 || uid[0] != 'u' {
		t.Fatalf("idPrefix 应生效, got %q", uid)
	}
	if _, ok := doc["createdAt"].(float64); !ok {
		t.Fatalf("timestamps 应生效, got %T", doc["createdAt"])
	}
	return uid
}

// testQueryPaths query（GQL 条件 + 命名参数）与 query_one 命中/未命中。
func testQueryPaths(t *testing.T, s *Store, ctx context.Context, uid string) {
	rows, err := s.Query(ctx, "user($condition: @c0) { name, age }",
		map[string]any{"c0": map[string]any{"age": map[string]any{"$gte": 18}}}, nil)
	if err != nil {
		t.Fatalf("query 失败: %v", err)
	}
	if len(rows) != 1 || rows[0]["name"] != "alice" {
		t.Fatalf("query 结果 = %v", rows)
	}

	one, err := s.QueryOne(ctx, "user($condition: @c0)",
		map[string]any{"c0": map[string]any{"_id": uid}}, nil)
	if err != nil || one == nil {
		t.Fatalf("query_one 应命中: %v %v", one, err)
	}

	none, err := s.QueryOne(ctx, "user($condition: @c0)",
		map[string]any{"c0": map[string]any{"_id": "nope"}}, nil)
	if err != nil || none != nil {
		t.Fatalf("query_one 未命中应返回 nil: %v %v", none, err)
	}
}

// testUpdateProbeReentry update 探针重入路径。
func testUpdateProbeReentry(t *testing.T, s *Store, ctx context.Context, uid string) {
	updated, err := s.Update(ctx, "user", map[string]any{"_id": uid},
		map[string]any{"age": int64(31)}, nil)
	if err != nil {
		t.Fatalf("update 失败: %v", err)
	}
	if updated == nil || updated["age"] != float64(31) {
		t.Fatalf("update 结果 = %v", updated)
	}
}

// testDenyWriteRole 权限：guest 写入拒绝（清单化语义：拒写清单显式承载，
// core ERR_NO_WRITE 原样透传）。
func testDenyWriteRole(t *testing.T, s *Store, ctx context.Context, uid string) {
	if err := s.SetDenyWriteRoles([]string{"guest"}); err != nil {
		t.Fatalf("SetDenyWriteRoles: %v", err)
	}
	guest := &Context{UserID: "g1", Roles: []string{"guest"}}
	_, denied := s.Update(ctx, "user", map[string]any{"_id": uid}, map[string]any{"age": 1}, guest)
	if denied == nil {
		t.Fatalf("guest 写入应被拒绝")
	}
}

// testRemoveArchive remove：归档 + 删除计数 + 归档后源表为空。
func testRemoveArchive(t *testing.T, s *Store, ctx context.Context, uid string) {
	out, err := s.Remove(ctx, "user", map[string]any{"_id": uid}, nil)
	if err != nil {
		t.Fatalf("remove 失败: %v", err)
	}
	if out["deletedCount"] != int64(1) || out["archivedCount"] != int64(1) {
		t.Fatalf("remove 计数 = %v", out)
	}

	rows, err := s.Query(ctx, "user { name }", nil, nil)
	if err != nil || len(rows) != 0 {
		t.Fatalf("删除后应无数据: %v %v", rows, err)
	}
}

func TestComputedColumns(t *testing.T) {
	s, err := Open("sqlite::memory:")
	if err != nil {
		t.Fatalf("Open 失败: %v", err)
	}
	defer func() { _ = s.Close() }()

	itemSchema := map[string]any{
		"name":       "item",
		"collection": "item",
		"idPrefix":   "i",
		"fields": map[string]any{
			"title":  map[string]any{"type": "string"},
			"amount": map[string]any{"type": "number"},
		},
		"computes": map[string]any{
			// 关系滚动聚合（纯声明式，无回调）
			"itemCount": map[string]any{"type": "int"},
			// 同步 fn：走回调桥 kind=0
			"titleUpper": map[string]any{"type": "string", "fn": true, "fnRef": "goUpper"},
		},
	}
	_ = itemSchema
	// v0 简版：同步 fn 计算列直接依赖回调桥；关系 agg 需要关系 schema，分开放到 TestRelationCompute。

	schema := map[string]any{
		"name":       "order",
		"collection": "orders",
		"idPrefix":   "o",
		"fields": map[string]any{
			"status": map[string]any{"type": "string"},
			"amount": map[string]any{"type": "number"},
		},
		"computes": map[string]any{
			// 同步 fn 计算列（Go 闭包，跨 FFI 回调桥）
			"statusUpper": map[string]any{"type": "string", "fn": true, "fnRef": "goUpper"},
			// asyncFn 批量计算列（Go 闭包，读时批量改写）
			"amountAud": map[string]any{"type": "number", "asyncFn": true, "fnRef": "goAud"},
		},
	}
	if err := s.Register(schema); err != nil {
		t.Fatalf("注册失败: %v", err)
	}
	if err := s.EnsureTables(schema); err != nil {
		t.Fatalf("建表失败: %v", err)
	}

	s.RegisterSyncCompute("goUpper", func(_ *Context, doc map[string]any) (any, error) {
		v, _ := doc["status"].(string)
		return v + "!", nil
	})
	s.RegisterCompute("goAud", func(_ *Context, docs []map[string]any) error {
		for _, d := range docs {
			if amt, ok := d["amount"].(float64); ok {
				d["amountAud"] = amt * 15000
			}
		}
		return nil
	})

	ctx := context.Background()
	if _, err := s.Insert(ctx, "order", map[string]any{"status": "paid", "amount": 2.5}, nil); err != nil {
		t.Fatalf("insert 失败: %v", err)
	}

	rows, err := s.Query(ctx, "order { status, statusUpper, amount, amountAud }", nil, nil)
	if err != nil {
		t.Fatalf("query 失败: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("应有 1 行, got %d", len(rows))
	}
	r := rows[0]
	if r["statusUpper"] != "paid!" {
		t.Fatalf("同步 fn 计算列 = %v", r["statusUpper"])
	}
	if r["amountAud"] != 37500.0 {
		t.Fatalf("asyncFn 计算列 = %v (%T)", r["amountAud"], r["amountAud"])
	}
}

// TestUnsupportedExplicitError —— unsupported 非空时显式报错（no-error-masking 铁律）。
func TestUnsupportedExplicitError(t *testing.T) {
	s := freshStore(t)
	ctx := context.Background()
	// 触发探针重入以外的合法路径失败：向未注册 schema 查询
	if _, err := s.Query(ctx, "ghost { name }", nil, nil); err == nil {
		t.Fatalf("查询未注册 schema 应报错")
	}
}

// TestQueryWithCount —— 分页计数全链路（对齐 node queryWithCount 出参契约）。
func TestQueryWithCount(t *testing.T) {
	s := freshStore(t)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		age := int64(20 + i)
		if _, err := s.Insert(ctx, "user", map[string]any{"name": "n", "age": age}, nil); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	out, err := s.QueryWithCount(ctx, "user", map[string]any{"page": 1, "pageSize": 2}, nil)
	if err != nil {
		t.Fatalf("QueryWithCount: %v", err)
	}
	if out["total"] != int64(5) || out["page"] != int64(1) || out["pageSize"] != int64(2) {
		t.Fatalf("分页元数据 = %v", out)
	}
	if out["hasMore"] != true {
		t.Fatalf("page=1&pageSize=2&total=5 应 hasMore=true: %v", out)
	}
	items, _ := out["items"].([]map[string]any)
	if len(items) != 2 {
		t.Fatalf("items 应 2 行: %d", len(items))
	}

	// 末页 hasMore=false
	out, err = s.QueryWithCount(ctx, "user", map[string]any{"page": 2, "pageSize": 2}, nil)
	if err != nil {
		t.Fatalf("QueryWithCount: %v", err)
	}
	if out["hasMore"] != false {
		t.Fatalf("末页应 hasMore=false: %v", out)
	}
}

// ── RBAC（ffi 信封对拍：与 core-py/core-node 的 rbac.bindings 同断言，A5/A7） ──

func TestRbacSetAndDeny(t *testing.T) {
	s := freshStore(t)

	policy := map[string]any{
		"mode":  "enforce",
		"roles": map[string]any{"editor": map[string]any{}},
		"grants": []any{
			map[string]any{"role": "editor", "model": "user", "actions": []any{"read", "insert"}},
		},
	}
	if err := s.SetRbac(policy); err != nil {
		t.Fatalf("SetRbac 失败: %v", err)
	}
	enabled, err := s.RbacEnabled()
	if err != nil || !enabled {
		t.Fatalf("RbacEnabled = %v, %v（应 true）", enabled, err)
	}

	ctx := &Context{UserID: "u1", Roles: []string{"editor"}}
	allowed, err := s.RbacCan("user", "insert", ctx)
	if err != nil || !allowed {
		t.Fatalf("granted insert 应放行: %v, %v", allowed, err)
	}
	allowed, err = s.RbacCan("user", "remove", ctx)
	if err != nil || allowed {
		t.Fatalf("未授予 remove 应拒绝: %v, %v", allowed, err)
	}
	// enforce 受管 + 策略未覆盖的已注册 model → default deny（判决层面拒绝，无 FFI 错；
	// 对齐 core-py/core-node 的 rbac.bindings 基准：未配置 model 指「已注册但无 grant」）
	postSchema := map[string]any{
		"name":       "post",
		"collection": "post",
		"idPrefix":   "p",
		"fields":     map[string]any{"title": map[string]any{"type": "string"}},
	}
	if err := s.Register(postSchema); err != nil {
		t.Fatalf("注册 post 失败: %v", err)
	}
	allowed, err = s.RbacCan("post", "read", ctx)
	if err != nil {
		t.Fatalf("RbacCan 策略未覆盖的已注册 model 不应 FFI 报错（判决层面拒绝）: %v", err)
	}
	if allowed {
		t.Fatalf("enforce 受管角色未覆盖 model 应 default deny")
	}

	// 清除后直通
	if err := s.SetRbac(nil); err != nil {
		t.Fatalf("SetRbac(nil) 失败: %v", err)
	}
	enabled, err = s.RbacEnabled()
	if err != nil || enabled {
		t.Fatalf("清除后 RbacEnabled = %v, %v（应 false）", enabled, err)
	}
	allowed, err = s.RbacCan("user", "remove", ctx)
	if err != nil || !allowed {
		t.Fatalf("清除后应直通: %v, %v", allowed, err)
	}
}

func TestRbacReadableFieldsAndRowCondition(t *testing.T) {
	s := freshStore(t)

	policy := map[string]any{
		"mode":  "enforce",
		"roles": map[string]any{"viewer": map[string]any{}, "editor": map[string]any{}},
		"grants": []any{
			map[string]any{"role": "viewer", "model": "user", "actions": []any{"read"}, "readFields": []any{"name"}},
			map[string]any{"role": "editor", "model": "user", "actions": []any{"read", "insert"}},
		},
	}
	if err := s.SetRbac(policy); err != nil {
		t.Fatalf("SetRbac 失败: %v", err)
	}

	viewer := &Context{UserID: "u2", Roles: []string{"viewer"}}
	fields, err := s.RbacReadableFields("user", viewer)
	if err != nil {
		t.Fatalf("RbacReadableFields: %v", err)
	}
	if len(fields) != 1 || fields[0] != "name" {
		t.Fatalf("viewer 可读字段应为 [name]: %v", fields)
	}
	if _, err := s.RbacReadableFields("user", nil); err != nil {
		t.Fatalf("nil ctx 应不裁剪（FFI 正常返回 null）: %v", err)
	}

	if err := s.SetRbac(map[string]any{
		"mode":  "overlay",
		"roles": map[string]any{"reader": map[string]any{}},
		"grants": []any{
			map[string]any{"role": "reader", "model": "user", "actions": []any{"read"}, "ownerOnly": true},
		},
	}); err != nil {
		t.Fatalf("SetRbac 失败: %v", err)
	}
	cond, err := s.RbacRowCondition("user", "read", &Context{UserID: "u9", Roles: []string{"reader"}})
	if err != nil {
		t.Fatalf("RbacRowCondition: %v", err)
	}
	if cond["createdBy"] != "u9" {
		t.Fatalf("ownerOnly 行条件应 createdBy=u9: %v", cond)
	}
}

// tableColumns 返回建表物理列名（按 cid 顺序）。
func tableColumns(t *testing.T, s *Store, table string) []string {
	t.Helper()
	rows, err := s.db.Query(`SELECT name FROM pragma_table_info('` + table + `') ORDER BY cid`)
	if err != nil {
		t.Fatalf("pragma_table_info(%s): %v", table, err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan 列名: %v", err)
		}
		out = append(out, name)
	}
	return out
}

// TestDDLColumnNamesMatchExecution 锁定「DDL 物理列名 == core 执行期 SQL 列名」：
// 建表必须用 snake_case（created_at / updated_at / created_by / deleted_at），
// 且真实 Insert 不再报 `no column named created_at`。
func TestDDLColumnNamesMatchExecution(t *testing.T) {
	// 物理名唯一算法在 core::naming（经 FFI）：camelCase → snake_case，保留名原样
	for _, c := range []struct{ logical, want string }{
		{"createdAt", "created_at"},
		{"updatedAt", "updated_at"},
		{"orderTotal", "order_total"},
		{"_id", "_id"},
		{"__present", "__present"},
	} {
		got, err := pname(c.logical)
		if err != nil {
			t.Fatalf("pname(%s): %v", c.logical, err)
		}
		if got != c.want {
			t.Fatalf("pname(%s) = %q, want %q", c.logical, got, c.want)
		}
	}

	s, err := Open("sqlite::memory:")
	if err != nil {
		t.Fatalf("Open 失败: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	schema := map[string]any{
		"name":       "orderItem",
		"collection": "orderItem",
		"idPrefix":   "oi",
		"read":       []any{"creator"}, // 触发归属键补列（core registry::add_owner_field）
		"fields": map[string]any{
			"orderTotal": map[string]any{"type": "number"},
			"meta":       map[string]any{"type": "object"},
		},
	}
	if err := s.Register(schema); err != nil {
		t.Fatalf("注册失败: %v", err)
	}
	if err := s.EnsureTables(schema); err != nil {
		t.Fatalf("建表失败: %v", err)
	}

	wantMain := []string{"_id", "meta", "order_total", "created_at", "updated_at", "created_by", "__present"}
	if got := tableColumns(t, s, "order_item"); !equalStrings(got, wantMain) {
		t.Fatalf("主表列名 = %v, want %v", got, wantMain)
	}
	wantArch := append(append([]string{}, wantMain...), "deleted_at")
	if got := tableColumns(t, s, "order_item_deleted"); !equalStrings(got, wantArch) {
		t.Fatalf("归档表列名 = %v, want %v", got, wantArch)
	}

	// 端到端：core 执行期 SQL 写 created_at / updated_at / created_by；
	// 任一列名不一致即在此报 `table order_item has no column named ...`。
	doc, err := s.Insert(context.Background(), "orderItem",
		map[string]any{"orderTotal": 1.5}, &Context{UserID: "u1"})
	if err != nil {
		t.Fatalf("insert 失败（DDL 与执行期列名不一致）: %v", err)
	}
	if doc["_id"] == nil {
		t.Fatalf("insert 未返回 _id: %v", doc)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
