// registry.go —— schema 注册表投射面（Register / 定义导出 / 注销 / 计算列表）
// 与 RBAC 动态策略注入（判决唯一在 core，本层零判决仅透传）。

package gostore

import (
	"encoding/json"
	"fmt"
	"strings"
	"unsafe"
)

// Register 注册一个 schema 定义（与 nodejs-store `store.register(defn)` 同一 JSON 契约；
// core 侧自动派生 `<Name>Deleted` 归档表）。应先注册全部 schema 再发起查询。
// idPrefix 同步缓存到宿主侧（insert 时 generate_id 用，对齐 host 的 reg.get(...).id_prefix）。
func (s *Store) Register(defn map[string]any) error {
	return s.RegisterContext(defn, nil)
}

// RegisterContext carries the actor through core's meta-policy gate. Nil actx
// means no context; trusted internal bootstrap must pass Internal:true.
func (s *Store) RegisterContext(defn map[string]any, actx *Context) error {
	defnP, err := cArgFor(coreRegistrationDefn(defn))
	if err != nil {
		return err
	}
	defer freeCArg(defnP) // 入参缓冲由宿主释放（Rust 侧裸读，不接管）
	locationP, err := cArgFor(registrationLocation(defn))
	if err != nil {
		return err
	}
	defer freeCArg(locationP)
	ctxP, err := cArgFor(actx)
	if err != nil {
		return err
	}
	defer freeCArg(ctxP)
	ret := rcoreRegistryRegisterLocatedWithCtx(s.currentHandle(), defnP, locationP, ctxP)
	if err := callFFIInto(ret, nil); err != nil {
		return err
	}
	s.cacheDefinitionTree(defn)
	return nil
}

// RegisterItem is one atomic RegisterBatch entry. Location overrides fields
// embedded in Defn when non-nil.
type RegisterItem struct {
	Defn     map[string]any `json:"defn"`
	Location map[string]any `json:"location,omitempty"`
}

// RegisterBatch atomically registers all definitions in core. Host caches are
// updated only after the whole batch succeeds.
func (s *Store) RegisterBatch(items []RegisterItem) error {
	return s.RegisterBatchContext(items, nil)
}

// RegisterBatchContext is RegisterBatch with the actor used by meta policy.
func (s *Store) RegisterBatchContext(items []RegisterItem, actx *Context) error {
	if len(items) == 0 {
		return nil
	}
	payload := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if item.Defn == nil {
			return fmt.Errorf("RegisterBatch item 缺少 defn")
		}
		location := item.Location
		if location == nil {
			location = registrationLocation(item.Defn)
		}
		payload = append(payload, map[string]any{"defn": coreRegistrationDefn(item.Defn), "location": location})
	}
	arg, err := cArgFor(payload)
	if err != nil {
		return err
	}
	defer freeCArg(arg)
	ctxP, err := cArgFor(actx)
	if err != nil {
		return err
	}
	defer freeCArg(ctxP)
	if err := callFFIInto(rcoreRegistryRegisterBatchLocatedWithCtx(s.currentHandle(), arg, ctxP), nil); err != nil {
		return err
	}
	for _, item := range items {
		if replica, _ := item.Defn["replica"].(bool); replica {
			continue // Node registerBatch: replica link definitions are not host-mirrored
		}
		s.cacheDefinitionTree(item.Defn)
	}
	return nil
}

// SchemaFieldsKeys 返回已注册 schema 的 fields 键列表（字母序；未注册返回 nil）。
// 供适配层拼 GQL 投影段（store-api/spec/01：投影取自 schema 元数据的 fields 键列表）。
// 返回副本：外部修改不影响 Store 内部缓存（内部引用只读契约由值拷贝保证）。
func (s *Store) SchemaFieldsKeys(schema string) []string {
	s.mu.RLock()
	keys := s.fields[schema]
	s.mu.RUnlock()
	if keys == nil {
		return nil
	}
	out := make([]string, len(keys))
	copy(out, keys)
	return out
}

// SchemaFields 返回已注册 schema 的 fields 定义树（字段名 → 定义对象；未注册返回 nil）。
// 供适配层按 spec/02 生成上传可写点路径白名单（本方法只读，不做语义判断）。
// 返回两层副本（顶层与字段定义层）：外部增删键不影响内部缓存；叶子标量按只读契约消费。
func (s *Store) SchemaFields(schema string) map[string]any {
	s.mu.RLock()
	def := s.fieldsDef[schema]
	s.mu.RUnlock()
	if def == nil {
		return nil
	}
	out := make(map[string]any, len(def))
	for k, v := range def {
		if fm, ok := v.(map[string]any); ok {
			leaf := make(map[string]any, len(fm))
			for lk, lv := range fm {
				leaf[lk] = lv
			}
			out[k] = leaf
			continue
		}
		out[k] = v
	}
	return out
}

// SchemaDefinition 返回 schema 的只读定义导出（core 判决：name/collection/fields；
// fields 按声明序，值为 type/required/default/read/write/fields/strategy/dim/metric）。
// 未注册 schema 由 core 显式报错（禁静默）。
func (s *Store) SchemaDefinition(name string) (map[string]any, error) {
	p, err := rawCFor(name)
	if err != nil {
		return nil, err
	}
	defer freeCArg(p)
	var defn map[string]any
	if err := callFFIInto(rcoreRegistryDefinition(s.currentHandle(), p), &defn); err != nil {
		return nil, err
	}
	return defn, nil
}

// ExpandScheduleTriggers returns core-expanded schedule step declarations.
func (s *Store) ExpandScheduleTriggers(actx *Context) ([]map[string]any, error) {
	ctxP, err := cArgFor(actx)
	if err != nil {
		return nil, err
	}
	defer freeCArg(ctxP)
	var entries []map[string]any
	if err := callFFIInto(rcoreExpandScheduleTriggers(s.currentHandle(), ctxP), &entries); err != nil {
		return nil, err
	}
	return entries, nil
}

// LocalEval evaluates an aggregate against an in-memory collection snapshot.
// It is stateless and does not require a registry handle.
func LocalEval(collections map[string]any, command map[string]any) (map[string]any, error) {
	if err := load(); err != nil {
		return nil, err
	}
	collectionsP, err := cArgFor(collections)
	if err != nil {
		return nil, err
	}
	defer freeCArg(collectionsP)
	commandP, err := cArgFor(command)
	if err != nil {
		return nil, err
	}
	defer freeCArg(commandP)
	var out map[string]any
	if err := callFFIInto(rcoreLocalEval(collectionsP, commandP), &out); err != nil {
		return nil, err
	}
	return out, nil
}

// ListSchemas 返回已注册 schema 名。
func (s *Store) ListSchemas() ([]string, error) {
	ret := rcoreRegistryList(s.currentHandle())
	var raw []string
	if err := callFFIInto(ret, &raw); err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	names := make([]string, 0, len(raw))
	duplicates := []string{}
	for _, name := range raw {
		if seen[name] {
			duplicates = append(duplicates, name)
			continue
		}
		seen[name] = true
		names = append(names, name)
	}
	if len(duplicates) > 0 {
		signature := strings.Join(raw, "\x00")
		s.mu.Lock()
		first := !s.duplicateSchemasSeen[signature]
		s.duplicateSchemasSeen[signature] = true
		s.mu.Unlock()
		if first {
			s.emitDDL(DDLEvent{
				Type: "schema_duplicate_name", Code: "schemaDuplicateName", Layer: "host",
				Message: fmt.Sprintf("schema 注册表存在重复名（多 %d 条），已顺序去重", len(duplicates)),
				Hint:    "上游注册逻辑失守；核查重复 Register/RegisterBatch 或 core.order 未去重",
			})
		}
	}
	return names, nil
}

// Unregister 注销 schema（判决唯一在 core：未知 name 幂等成功——回滚/补偿清单可
// 整份重放；本次注册派生的归档项一并清理，同名重注册版本号从 1 重新计数）。
func (s *Store) Unregister(name string) error {
	p, err := rawCFor(name)
	if err != nil {
		return err
	}
	defer freeCArg(p)
	if err := callFFIInto(rcoreRegistryUnregister(s.currentHandle(), p), nil); err != nil {
		return err
	}
	s.forgetSchemaTree(name)
	return nil
}

// RegisterCompute 注册批量 asyncFn 计算列执行体（推荐形态：一次 FFI 往返处理一批）。
// schema 中以 `{"asyncFn": true, "fnRef": "<name>"}` 声明（fnRef 缺省为计算列 key 名）。
func (s *Store) RegisterCompute(fnRef string, fn AsyncComputeFunc) {
	setInTable(s.computes, s.computes.async, fnRef, fn)
}

// RegisterSyncCompute 注册逐文档同步 fn 计算列执行体。
// schema 中以 `{"fn": true, "fnRef": "<name>"}` 声明。
func (s *Store) RegisterSyncCompute(fnRef string, fn SyncComputeFunc) {
	setInTable(s.computes, s.computes.syncF, fnRef, fn)
}

// ApplyWriteComputes 写路径结果回喂（仅同步计算列，不补默认值）：对
// returnDocument: AFTER 取回的完整落库文档叠加 fn 计算列。Go callback bridge
// 执行已注册实现；未注册 fnRef 由 core 显式报错，不静默跳过。
func (s *Store) ApplyWriteComputes(schemaName string, doc map[string]any) (map[string]any, error) {
	sp, err := rawCFor(schemaName)
	if err != nil {
		return nil, err
	}
	defer freeCArg(sp)
	dp, err := cArgFor(doc)
	if err != nil {
		return nil, err
	}
	defer freeCArg(dp)
	var out map[string]any
	if err := callFFIInto(rcoreApplyWriteComputes(s.currentHandle(), sp, dp), &out); err != nil {
		return nil, err
	}
	return out, nil
}

// setInTable / getFromTable：computeTable 两个 map 的加锁读写公共通道
// （async 与 syncF 的访问器同构，收敛到泛型避免双份锁样板）。
func setInTable[T any](t *computeTable, m map[string]T, fnRef string, fn T) {
	t.mu.Lock()
	defer t.mu.Unlock()
	m[fnRef] = fn
}

func getFromTable[T any](t *computeTable, m map[string]T, fnRef string) (T, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	f, ok := m[fnRef]
	return f, ok
}

// ── RBAC 动态策略（判决唯一在 core；本层零判决，仅透传配置与查询面） ──

// setRegistryArg 四个 Registry 配置面（Rbac/ExemptRoles/DenyWriteRoles/UnconfiguredPolicy）
// 的公共注入通道：v 序列化 → FFI 注入 → 信封解析。nil → "null"（清除语义，core 侧解释）。
func (s *Store) setRegistryArg(v any, fn func(uint64, unsafe.Pointer) unsafe.Pointer) error {
	arg, err := cArgFor(v)
	if err != nil {
		return err
	}
	defer freeCArg(arg)
	return callFFIInto(fn(s.currentHandle(), arg), nil)
}

// SetRbac 注入 RBAC 策略（nil = 清除关闭）；解析失败显式报错（fail-fast）。
// 注入后 plan 链路的拦截自动生效（core 判决）。
func (s *Store) SetRbac(policy map[string]any) error {
	return s.setRegistryArg(policy, rcoreRegistrySetRbac)
}

// SetExemptRoles 注入豁免角色清单（命中者在一切判决环节直接放行）。
// 判决唯一在 core：本方法仅透传配置。默认空——无豁免（清单化语义，见迁移指南）。
func (s *Store) SetExemptRoles(roles []string) error {
	return s.setRegistryArg(roles, rcoreRegistrySetExemptRoles)
}

// SetDenyWriteRoles 注入拒写角色清单（命中者一切写路径拒绝，读不受影响）。
func (s *Store) SetDenyWriteRoles(roles []string) error {
	return s.setRegistryArg(roles, rcoreRegistrySetDenyWriteRoles)
}

// SetUnconfiguredPolicy 设置未配置姿态（"open" / "closed"）；未知值由 core 显式报错。
func (s *Store) SetUnconfiguredPolicy(policy string) error {
	return s.setRegistryArg(policy, rcoreRegistrySetUnconfiguredPolicy)
}

// SetRequireContext 开关「上下文强制」（默认关闭 = fail-open，与双宿主一致）。
// 开启后：所有查询/写入在 ctx 缺失时报 ERR_NO_CONTEXT（fail-secure）；内部调用
// 须显式传 {"internal": true} 系统上下文。判决唯一在 core，本方法仅配置注入。
func (s *Store) SetRequireContext(require bool) error {
	var flag int32
	if require {
		flag = 1
	}
	return callFFIInto(rcoreRegistrySetRequireCtx(s.currentHandle(), flag), nil)
}

// queryBoolEndpoint 布尔查询端点共用形态：FFI 返回值回填 bool 并透传错误
// （RequireContext / RbacEnabled 等 bool getter 共用，消 dupl 重复）。
func (s *Store) queryBoolEndpoint(ptr unsafe.Pointer) (bool, error) {
	var v bool
	if err := callFFIInto(ptr, &v); err != nil {
		return false, err
	}
	return v, nil
}

// RequireContext 返回「上下文强制」开关当前值（对齐 Node 宿主 requireContext()）。
func (s *Store) RequireContext() (bool, error) {
	if s == nil {
		return false, fmt.Errorf("gostore.RequireContext: nil Store")
	}
	s.mu.RLock()
	handle := s.handle
	s.mu.RUnlock()
	if handle == 0 {
		return false, fmt.Errorf("gostore.RequireContext: Store 未打开或已关闭")
	}
	return s.queryBoolEndpoint(rcoreRegistryRequireCtx(handle))
}

// RbacEnabled 返回 RBAC 策略是否已注入。
func (s *Store) RbacEnabled() (bool, error) {
	return s.queryBoolEndpoint(rcoreRbacEnabled(s.currentHandle()))
}

// RbacCan RBAC 动作判决：action ∈ {read, insert, update, remove}；
// 策略未注入 / RBAC 不介入 → true（与 plan 链路的实际拦截结果一致）。
func (s *Store) RbacCan(model, action string, actx *Context) (bool, error) {
	ctxArg := "null"
	if actx != nil {
		b, err := json.Marshal(actx)
		if err != nil {
			return false, fmt.Errorf("ctx 序列化失败: %w", err)
		}
		ctxArg = string(b)
	}
	m, err := rawCFor(model)
	if err != nil {
		return false, err
	}
	defer freeCArg(m)
	a, err := rawCFor(action)
	if err != nil {
		return false, err
	}
	defer freeCArg(a)
	c, err := allocCBytes(ctxArg)
	if err != nil {
		return false, err
	}
	defer freeCArg(c)
	var allowed bool
	if err := callFFIInto(rcoreRbacCan(s.currentHandle(), m, a, c), &allowed); err != nil {
		return false, err
	}
	return allowed, nil
}

// rbacFieldSet rbacFields 的返回型薄壳（RbacReadable/RbacWritable 公共通道）。
func (s *Store) rbacFieldSet(fn func(uint64, unsafe.Pointer, unsafe.Pointer) unsafe.Pointer, model string, actx *Context) ([]string, error) {
	var fields []string
	if err := s.rbacFields(fn, model, actx, &fields); err != nil {
		return nil, err
	}
	return fields, nil
}

// RbacReadableFields RBAC 叠加后的可读字段集（静态 ∩ readFields；null ctx → nil 不裁剪）。
func (s *Store) RbacReadableFields(model string, actx *Context) ([]string, error) {
	return s.rbacFieldSet(rcoreRbacReadable, model, actx)
}

// RbacWritableFields RBAC 叠加后的可写字段集（静态 ∩ writeFields；null ctx → nil 不裁剪）。
func (s *Store) RbacWritableFields(model string, actx *Context) ([]string, error) {
	return s.rbacFieldSet(rcoreRbacWritable, model, actx)
}

// RbacReadableRelations 返回角色可读关系集；nil 表示不裁剪。
func (s *Store) RbacReadableRelations(model string, actx *Context) ([]string, error) {
	return s.rbacFieldSet(rcoreRbacReadableRels, model, actx)
}

// RbacReadableComputes 返回角色可读计算列集；nil 表示不裁剪。
func (s *Store) RbacReadableComputes(model string, actx *Context) ([]string, error) {
	return s.rbacFieldSet(rcoreRbacReadableComputes, model, actx)
}

func (s *Store) rbacFields(fn func(uint64, unsafe.Pointer, unsafe.Pointer) unsafe.Pointer, model string, actx *Context, out *[]string) error {
	ctxArg := "null"
	if actx != nil {
		b, err := json.Marshal(actx)
		if err != nil {
			return fmt.Errorf("ctx 序列化失败: %w", err)
		}
		ctxArg = string(b)
	}
	m, err := rawCFor(model)
	if err != nil {
		return err
	}
	defer freeCArg(m)
	c, err := allocCBytes(ctxArg)
	if err != nil {
		return err
	}
	defer freeCArg(c)
	return callFFIInto(fn(s.currentHandle(), m, c), out)
}

// RbacRowCondition RBAC 行级条件（ownerOnly/condition 的 OR 合并体）；
// action ∈ {read, update, remove}（insert 无行级语义）；nil map = 无行级收紧。
func (s *Store) RbacRowCondition(model, action string, actx *Context) (map[string]any, error) {
	ctxArg := "null"
	if actx != nil {
		b, err := json.Marshal(actx)
		if err != nil {
			return nil, fmt.Errorf("ctx 序列化失败: %w", err)
		}
		ctxArg = string(b)
	}
	m, err := rawCFor(model)
	if err != nil {
		return nil, err
	}
	defer freeCArg(m)
	a, err := rawCFor(action)
	if err != nil {
		return nil, err
	}
	defer freeCArg(a)
	c, err := allocCBytes(ctxArg)
	if err != nil {
		return nil, err
	}
	defer freeCArg(c)
	var cond map[string]any
	if err := callFFIInto(rcoreRbacRowCond(s.currentHandle(), m, a, c), &cond); err != nil {
		return nil, err
	}
	return cond, nil
}
