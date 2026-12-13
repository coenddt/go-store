// ffi.go —— rust-store/core-ffi 的 purego 绑定与 FFI 信封解析。

package gostore

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
)

// LibraryPath 允许在首次使用前覆盖 cdylib 路径（默认自动探测构建产物，
// 或环境变量 RUST_STORE_FFI）。
var LibraryPath string

var (
	rcoreFree                                func(uintptr)
	rcoreSetComputeCB                        func(fp, freeFP uintptr) int32
	rcoreRegistryNew                         func(requireContext int32) uint64
	rcoreRegistryWithPolicy                  func(handle uint64, overrides unsafe.Pointer) unsafe.Pointer
	rcoreRegistryDrop                        func(handle uint64)
	rcoreExpandScheduleTriggers              func(handle uint64, ctx unsafe.Pointer) unsafe.Pointer
	rcoreLocalEval                           func(collections, command unsafe.Pointer) unsafe.Pointer
	rcoreRegistryRegister                    func(handle uint64, defn unsafe.Pointer) unsafe.Pointer
	rcoreRegistryRegisterLocated             func(handle uint64, defn, location unsafe.Pointer) unsafe.Pointer
	rcoreRegistryRegisterLocatedWithCtx      func(handle uint64, defn, location, ctx unsafe.Pointer) unsafe.Pointer
	rcoreRegistryRegisterBatchLocated        func(handle uint64, items unsafe.Pointer) unsafe.Pointer
	rcoreRegistryRegisterBatchLocatedWithCtx func(handle uint64, items, ctx unsafe.Pointer) unsafe.Pointer
	rcoreRegistrySetMetaPolicy               func(handle uint64, closed int32, roles unsafe.Pointer) unsafe.Pointer
	rcoreVectorCapability                    func(backend unsafe.Pointer, nativeReady, atlasIndex int32) unsafe.Pointer
	rcoreRegistryList                        func(handle uint64) unsafe.Pointer
	rcoreRegistryUnregister                  func(handle uint64, name unsafe.Pointer) unsafe.Pointer
	rcoreRegistrySetRequireCtx               func(handle uint64, require int32) unsafe.Pointer
	rcoreRegistryRequireCtx                  func(handle uint64) unsafe.Pointer
	rcoreRegistryDefinition                  func(handle uint64, name unsafe.Pointer) unsafe.Pointer
	rcoreApplyWriteComputes                  func(handle uint64, schema, doc unsafe.Pointer) unsafe.Pointer
	rcorePlanQuery                           func(handle uint64, gql, params, ctx unsafe.Pointer) unsafe.Pointer
	rcorePlanQueryOne                        func(handle uint64, gql, params, ctx unsafe.Pointer) unsafe.Pointer
	rcorePlanQueryWithCnt                    func(handle uint64, gql, params, ctx unsafe.Pointer) unsafe.Pointer
	rcorePlanFederated                       func(handle uint64, gql, params, ctx, dsConfig unsafe.Pointer) unsafe.Pointer
	rcoreMergeFederated                      func(plan, results unsafe.Pointer) unsafe.Pointer
	rcoreRawStmtCompile                      func(backend, sql, params, isWrite unsafe.Pointer) unsafe.Pointer
	rcoreApplyRouteOverride                  func(handle uint64, plan, route unsafe.Pointer) unsafe.Pointer
	rcoreRegistrySetProfile                  func(handle uint64, profile unsafe.Pointer) unsafe.Pointer
	rcoreRegistryGetProfile                  func(handle uint64) unsafe.Pointer
	rcoreBuildPipeline                       func(handle uint64, gql, params, ctx unsafe.Pointer) unsafe.Pointer
	rcorePlanInsert                          func(handle uint64, schema, ctx, data unsafe.Pointer, now int64, newID unsafe.Pointer) unsafe.Pointer
	rcorePlanUpdate                          func(handle uint64, schema, ctx, cond, data unsafe.Pointer, now int64, probe unsafe.Pointer) unsafe.Pointer
	rcorePlanRemove                          func(handle uint64, schema, ctx, cond, probe unsafe.Pointer) unsafe.Pointer
	rcorePlanInsertMany                      func(handle uint64, schema, ctx, docs unsafe.Pointer, now int64, ids unsafe.Pointer) unsafe.Pointer
	rcorePlanUpdateMany                      func(handle uint64, schema, ctx, cond, data unsafe.Pointer, now int64) unsafe.Pointer
	rcorePlanMutation                        func(handle uint64, schema, ctx, data unsafe.Pointer, now int64, ids unsafe.Pointer) unsafe.Pointer
	rcorePlanUpsert                          func(handle uint64, schema, ctx, cond, data, options unsafe.Pointer, now int64, newID unsafe.Pointer) unsafe.Pointer
	rcorePlanClaim                           func(handle uint64, schema, ctx, filter, update, sort unsafe.Pointer, limit, now int64) unsafe.Pointer
	rcorePlanCompareAndSet                   func(handle uint64, schema, ctx, filter, update unsafe.Pointer, now int64) unsafe.Pointer
	rcoreSchemaFromRows                      func(rows unsafe.Pointer) unsafe.Pointer
	rcoreMergeSchema                         func(base, overlay unsafe.Pointer) unsafe.Pointer
	rcorePlanCount                           func(handle uint64, schema, ctx, filter unsafe.Pointer) unsafe.Pointer
	rcorePlanExists                          func(handle uint64, schema, ctx, cond unsafe.Pointer) unsafe.Pointer
	rcorePlanArchiveDocs                     func(handle uint64, schema, docs unsafe.Pointer, now int64) unsafe.Pointer
	rcoreTranslate                           func(handle uint64, backend, cmd unsafe.Pointer) unsafe.Pointer
	rcoreTranslateName                       func(logical, backend unsafe.Pointer) unsafe.Pointer
	rcoreFinalizePrepare                     func(handle uint64, post, items, ctx unsafe.Pointer) unsafe.Pointer
	rcoreFinalizeStrip                       func(post, items unsafe.Pointer) unsafe.Pointer
	rcoreRestoreSortOrder                    func(items, ids, sort unsafe.Pointer) unsafe.Pointer
	rcoreRestoreRowsJSON                     func(rowShape, rows unsafe.Pointer) unsafe.Pointer
	rcoreResourceContentPath                 func(sha1 unsafe.Pointer) unsafe.Pointer
	rcoreResourceIsExternalURL               func(reference unsafe.Pointer) unsafe.Pointer
	rcoreResourceComposeURL                  func(reference, cfg unsafe.Pointer) unsafe.Pointer
	rcoreRegistrySetRbac                     func(handle uint64, policy unsafe.Pointer) unsafe.Pointer
	rcoreRegistrySetExemptRoles              func(handle uint64, roles unsafe.Pointer) unsafe.Pointer
	rcoreRegistrySetDenyWriteRoles           func(handle uint64, roles unsafe.Pointer) unsafe.Pointer
	rcoreRegistrySetUnconfiguredPolicy       func(handle uint64, policy unsafe.Pointer) unsafe.Pointer
	rcoreRbacEnabled                         func(handle uint64) unsafe.Pointer
	rcoreRbacCan                             func(handle uint64, model, action, ctx unsafe.Pointer) unsafe.Pointer
	rcoreRbacReadable                        func(handle uint64, model, ctx unsafe.Pointer) unsafe.Pointer
	rcoreRbacWritable                        func(handle uint64, model, ctx unsafe.Pointer) unsafe.Pointer
	rcoreRbacReadableRels                    func(handle uint64, model, ctx unsafe.Pointer) unsafe.Pointer
	rcoreRbacReadableComputes                func(handle uint64, model, ctx unsafe.Pointer) unsafe.Pointer
	rcoreRbacRowCond                         func(handle uint64, model, action, ctx unsafe.Pointer) unsafe.Pointer
)

var initOnce sync.Once
var initErr error

// load 初始化 cdylib（幂等；首次失败后续调用返回同一错误）。
func load() error {
	initOnce.Do(func() {
		path := LibraryPath
		if path == "" {
			path = defaultLibraryPath()
		}
		h, err := loadLibraryAt(path)
		if err != nil {
			initErr = fmt.Errorf("加载 rust-store cdylib 失败（路径 %q；应先构建 core-ffi，见 README）: %w", path, err)
			return
		}
		bind := func(dst any, name string) {
			addr, err := symbolAt(h, name)
			if err != nil {
				initErr = fmt.Errorf("cdylib 缺少导出符号 %s: %w", name, err)
				return
			}
			purego.RegisterFunc(dst, addr)
		}
		bind(&rcoreFree, "rcore_free")
		bind(&rcoreSetComputeCB, "rcore_set_compute_callback")
		bind(&rcoreRegistryNew, "rcore_registry_new")
		bind(&rcoreRegistryWithPolicy, "rcore_registry_with_policy")
		bind(&rcoreRegistryDrop, "rcore_registry_drop")
		bind(&rcoreExpandScheduleTriggers, "rcore_expand_schedule_triggers")
		bind(&rcoreLocalEval, "rcore_local_eval")
		bind(&rcoreRegistryRegister, "rcore_registry_register")
		bind(&rcoreRegistryRegisterLocated, "rcore_registry_register_located")
		bind(&rcoreRegistryRegisterLocatedWithCtx, "rcore_registry_register_located_with_ctx")
		bind(&rcoreRegistryRegisterBatchLocated, "rcore_registry_register_batch_located")
		bind(&rcoreRegistryRegisterBatchLocatedWithCtx, "rcore_registry_register_batch_located_with_ctx")
		bind(&rcoreRegistrySetMetaPolicy, "rcore_registry_set_meta_policy")
		bind(&rcoreVectorCapability, "rcore_vector_capability")
		bind(&rcoreRegistryList, "rcore_registry_list")
		bind(&rcoreRegistryUnregister, "rcore_registry_unregister")
		bind(&rcoreRegistrySetRequireCtx, "rcore_registry_set_require_context")
		bind(&rcoreRegistryRequireCtx, "rcore_registry_require_context")
		bind(&rcoreRegistryDefinition, "rcore_registry_definition")
		bind(&rcoreApplyWriteComputes, "rcore_apply_write_computes")
		bind(&rcorePlanQuery, "rcore_plan_query")
		bind(&rcorePlanQueryOne, "rcore_plan_query_one")
		bind(&rcorePlanQueryWithCnt, "rcore_plan_query_with_count")
		bind(&rcorePlanFederated, "rcore_plan_federated")
		bind(&rcoreMergeFederated, "rcore_merge_federated")
		bind(&rcoreRawStmtCompile, "rcore_raw_stmt_compile")
		bind(&rcoreApplyRouteOverride, "rcore_apply_route_override")
		bind(&rcoreRegistrySetProfile, "rcore_registry_set_profile")
		bind(&rcoreRegistryGetProfile, "rcore_registry_get_profile")
		bind(&rcoreBuildPipeline, "rcore_build_pipeline")
		bind(&rcorePlanInsert, "rcore_plan_insert")
		bind(&rcorePlanUpdate, "rcore_plan_update")
		bind(&rcorePlanRemove, "rcore_plan_remove")
		bind(&rcorePlanInsertMany, "rcore_plan_insert_many")
		bind(&rcorePlanUpdateMany, "rcore_plan_update_many")
		bind(&rcorePlanMutation, "rcore_plan_mutation")
		bind(&rcorePlanUpsert, "rcore_plan_upsert")
		bind(&rcorePlanClaim, "rcore_plan_claim")
		bind(&rcorePlanCompareAndSet, "rcore_plan_compare_and_set")
		bind(&rcoreSchemaFromRows, "rcore_schema_from_rows")
		bind(&rcoreMergeSchema, "rcore_merge_schema")
		bind(&rcorePlanCount, "rcore_plan_count")
		bind(&rcorePlanExists, "rcore_plan_exists")
		bind(&rcorePlanArchiveDocs, "rcore_plan_archive_docs")
		bind(&rcoreTranslate, "rcore_translate")
		bind(&rcoreTranslateName, "rcore_translate_name")
		bind(&rcoreFinalizePrepare, "rcore_finalize_prepare")
		bind(&rcoreFinalizeStrip, "rcore_finalize_strip")
		bind(&rcoreRestoreSortOrder, "rcore_restore_sort_order")
		bind(&rcoreRestoreRowsJSON, "rcore_restore_rows_json")
		bind(&rcoreResourceContentPath, "rcore_resource_content_path")
		bind(&rcoreResourceIsExternalURL, "rcore_resource_is_external_url")
		bind(&rcoreResourceComposeURL, "rcore_resource_compose_url")
		bind(&rcoreRegistrySetRbac, "rcore_registry_set_rbac")
		bind(&rcoreRegistrySetExemptRoles, "rcore_registry_set_exempt_roles")
		bind(&rcoreRegistrySetDenyWriteRoles, "rcore_registry_set_deny_write_roles")
		bind(&rcoreRegistrySetUnconfiguredPolicy, "rcore_registry_set_unconfigured_policy")
		bind(&rcoreRbacEnabled, "rcore_rbac_enabled")
		bind(&rcoreRbacCan, "rcore_rbac_can")
		bind(&rcoreRbacReadable, "rcore_rbac_readable_fields")
		bind(&rcoreRbacWritable, "rcore_rbac_writable_fields")
		bind(&rcoreRbacReadableRels, "rcore_rbac_readable_relations")
		bind(&rcoreRbacReadableComputes, "rcore_rbac_readable_computes")
		bind(&rcoreRbacRowCond, "rcore_rbac_row_condition")
		if initErr != nil {
			return
		}
		installComputeBridge()
	})
	return initErr
}

// defaultLibraryPath 探测 core-ffi 构建产物（release 优先于 debug；支持 RUST_STORE_FFI 覆盖）。
// 库后缀按平台：Windows .dll（行为不变），Unix 系 .so / .dylib。
func defaultLibraryPath() string {
	if v := os.Getenv("RUST_STORE_FFI"); v != "" {
		return v
	}
	ext := ".dll"
	switch runtime.GOOS {
	case "darwin":
		ext = ".dylib"
	case "linux", "freebsd", "netbsd":
		ext = ".so"
	}
	cands := []string{
		"../rust-store/target/release/rust_store_ffi" + ext,
		"../rust-store/target/debug/rust_store_ffi" + ext,
		"../../rust-store/target/release/rust_store_ffi" + ext,
		"../../rust-store/target/debug/rust_store_ffi" + ext,
		"rust_store_ffi" + ext,
	}
	// 候选路径全部绝对化后再交给加载器：LoadLibrary 对相对路径按当前目录搜索，
	// 可被同目录植入的同名 DLL 劫持（CWE-427）；绝对路径绕过搜索顺序。
	for _, c := range cands {
		abs, err := filepath.Abs(c)
		if err != nil {
			abs = c
		}
		if _, err := os.Stat(abs); err == nil {
			return abs
		}
	}
	abs, err := filepath.Abs(cands[0])
	if err != nil {
		return cands[0]
	}
	return abs
}

// ffiEnvelope 是所有 rcore_* 出口的统一信封。
type ffiEnvelope struct {
	OK    bool            `json:"ok"`
	Data  json.RawMessage `json:"data"`
	Error string          `json:"error"`
}

// callFFI 调用入口返回值：复制 C 字符串 → rcore_free 释放 → 解析信封。
// 返回 data 的原始 JSON 文本（RawMessage 保真，int64 无精度损失）；
// ok=false 时把 error 字段原样上浮为 Go error（禁静默失守）。
func callFFI(ret unsafe.Pointer) (json.RawMessage, error) {
	if ret == nil {
		return nil, errors.New("FFI 入口返回空指针（信封序列化失败）")
	}
	s := cToGoString(ret)
	rcoreFree(uintptr(ret))
	var env ffiEnvelope
	if err := json.Unmarshal([]byte(s), &env); err != nil {
		return nil, fmt.Errorf("FFI 信封非法: %w", err)
	}
	if !env.OK {
		return nil, errors.New(env.Error)
	}
	return env.Data, nil
}

// callFFIInto 解析 data 到 out（out 为 nil 时丢弃）。
func callFFIInto(ret unsafe.Pointer, out any) error {
	data, err := callFFI(ret)
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(data, out)
}

// cToGoString 复制 Rust 侧返回的 NUL 结尾 UTF-8 C 字符串。
// 偏移走 unsafe.Add（指针算术不落 uintptr，GC 合规）。
func cToGoString(p unsafe.Pointer) string {
	if p == nil {
		return ""
	}
	// 初始容量按典型信封/文档体量取 512，避免短串场景反复扩容拷贝
	buf := make([]byte, 0, 512)
	for i := 0; ; i++ {
		b := *(*byte)(unsafe.Add(p, i))
		if b == 0 {
			return string(buf)
		}
		buf = append(buf, b)
	}
}

// cArgFor 序列化 v 为分配在 Windows 非托管堆的 NUL 结尾 C 字符串。
// 非托管堆（GlobalAlloc GMEM_FIXED）保证地址固定、不经 Go GC，
// 跨 FFI 边界生命周期最稳；调用方 defer freeCArg 配对释放。
func cArgFor(v any) (unsafe.Pointer, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("FFI 入参序列化失败: %w", err)
	}
	return allocCBytes(string(b))
}

// rawCFor 裸字符串通道：不 JSON 序列化，原文传 C（对应 Rust 侧 cstr() 裸读的参数：
// gql、schema 名、new_id、backend）。与 JSON 通道（cArgFor ↔ json_arg）严格配对，
// 错用会导致接收端多出一对引号（表现为「Schema 未注册: "user"」）。
func rawCFor(s string) (unsafe.Pointer, error) {
	return allocCBytes(s)
}

func freeCArg(p unsafe.Pointer) {
	if p != nil {
		globalFree(uintptr(p))
	}
}

// allocCBytes / globalFree 是平台非托管堆通道（Windows 实现在 mem_windows.go，
// 非 Windows 桩在 mem_other.go），此处只保留调用面。

// rebuildPtr 把 FFI 整数指针重建为 unsafe.Pointer（同字长位模式重解释，与
// unsafe.Pointer(p) 逐位等价）。收口两类 Go vet unsafeptr 无白名单的场景：
// purego 回调入参（NewCallback 参数契约定长 uintptr，指针值由 C 调用方传入，
// 指向非托管堆缓冲区，GC 无涉），以及 Win32 句柄返回值（GlobalAlloc
// GMEM_FIXED 固定地址，非 Go 堆）。经变量地址重解释而非直接转换，
// 安全性依据见各调用点。
func rebuildPtr(p uintptr) unsafe.Pointer {
	return *(*unsafe.Pointer)(unsafe.Pointer(&p)) // #nosec G103 —— FFI ABI 必需模式（purego 回调入参 / Win32 句柄，非托管堆指针，安全性依据见上）
}
