// store.go —— go-store 宿主主体：连接管理、schema 注册、query/insert/update/remove 编排。
//
// 编排逻辑逐段对齐 rust-store/host/src/lib.rs（家族行为基准）：
//   - query：plan → 执行 commands[0] → TwoPhase 时取 ids 替换占位符执行第二段 →
//     restore_sort_order → finalize 两段式（prepare → Host 执行 asyncFn → strip）
//   - insert：now/new_id 宿主供给 → plan_insert → 执行 → autoincrement 回读补 _id
//   - update：探针重入（NotProbed → needsProbe → Found/NoResult 重入）
//   - remove：探针 → 关系谓词 preCommand 取 ids → 归档 → 删除

package gostore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"unsafe"
)

// Store 是 go-store 的宿主句柄。零值不可用，须经 Open 创建。
type Store struct {
	handle  uint64
	db      *sql.DB
	backend string // core 方言标识（Open 固定 "sqlite"；OpenWithDB 可注入 mysql / postgres）

	mu          sync.RWMutex
	prefixes    map[string]string         // schema 名 → idPrefix（register 时缓存，供 generate_id）
	fields      map[string][]string       // schema 名 → fields 键列表（register 时缓存，供 REST 投影）
	fieldsDef   map[string]map[string]any // schema 名 → fields 定义树（register 时缓存，供适配层生成白名单）
	definitions map[string]map[string]any // schema 名 → 原始定义（mutation 关系 ID 池）
	sources     map[string]CommandSource  // 非 SQL 数据源（按命令 source 路由）

	rng      xorshift
	computes *computeTable

	secure               bool
	allowNativeAggregate bool
	duplicateSchemasSeen map[string]bool

	// FeedbackSink optionally receives every structured host/core event. It
	// must not block for long; persistence adapters queue asynchronously.
	FeedbackSink func(context.Context, map[string]any)

	// ProfileFeedback receives text2query/profile guard rejections. It is
	// copied into derived policy views and must be safe for concurrent use.
	ProfileFeedback     func(ProfileEvent)
	TransactionFeedback func(TransactionEvent)
	IndexFeedback       func(IndexEvent)
	CapabilityFeedback  func(CapabilityEvent)
	DDLFeedback         func(DDLEvent)
	MutationFeedback    func(context.Context, map[string]any)
	FederationFeedback  func(context.Context, map[string]any)
	IntrospectFunc      func(ctx context.Context, database, schema string) (*IntrospectRows, error)
	TriggerRunner       TriggerRunner
}

// Open 连接一个 SQLite 数据库。dsn 支持 rust 风格（`sqlite://path.db`、
// `sqlite::memory:`）与驱动原生形式（`path.db`、`:memory:`、`file:...`）。
func Open(dsn string) (*Store, error) {
	if err := load(); err != nil {
		return nil, err
	}
	native, err := toNativeDSN(dsn)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", native)
	if err != nil {
		return nil, fmt.Errorf("SQLite 连接失败: %w", err)
	}
	// SQLite 单写者模型；modernc 驱动并发写会 SQLITE_BUSY，单连接 + 排队最稳
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("SQLite 连接失败: %w", err)
	}
	return newStore("sqlite", db)
}

// newStore Open / OpenWithDB 的公共构造段（Registry 句柄 + 宿主缓存 + 计算列表）。
func newStore(backend string, db *sql.DB) (*Store, error) {
	s := &Store{
		handle:               rcoreRegistryNew(0),
		db:                   db,
		backend:              backend,
		prefixes:             map[string]string{},
		fields:               map[string][]string{},
		fieldsDef:            map[string]map[string]any{},
		definitions:          map[string]map[string]any{},
		duplicateSchemasSeen: map[string]bool{},
		computes:             &computeTable{async: map[string]AsyncComputeFunc{}, syncF: map[string]SyncComputeFunc{}},
	}
	s.rng.s = uint64(nowMS()) ^ 0x9E3779B97F4A7C15 // #nosec G115 —— UnixMilli 恒为非负毫秒值，int64→uint64 无损
	if s.handle == 0 {
		if db != nil {
			_ = db.Close()
		}
		return nil, fmt.Errorf("创建 core Registry 失败")
	}
	computeRegistries.Store(s.currentHandle(), s.computes)
	return s, nil
}

func toNativeDSN(dsn string) (string, error) {
	switch {
	case dsn == "sqlite::memory:":
		return ":memory:", nil
	case strings.HasPrefix(dsn, "sqlite://"):
		return strings.TrimPrefix(dsn, "sqlite://"), nil
	case dsn == "":
		return "", fmt.Errorf("SQLite 连接串为空")
	default:
		return dsn, nil
	}
}

// OpenWithDB 以注入的 *sql.DB 构造 Store（跨后端用法：对齐 rust-store/host 的
// 多后端面）。backend 是 core 的方言标识（"sqlite" / "mysql" / "postgres"）：
// 命令翻译由 core 按该方言产出 SQL，本层只做 database/sql 透传执行；连接池
// 参数（并发上限等）由调用方按所选后端自行设置。未知 backend 由 core 在
// 首条命令翻译时显式报错（判决唯一在 core，宿主不做方言白名单）。
// 内置 Open("sqlite...") 路径不受影响。
func OpenWithDB(backend string, db *sql.DB) (*Store, error) {
	if err := load(); err != nil {
		return nil, err
	}
	if backend == "" {
		return nil, fmt.Errorf("backend 不能为空（sqlite / mysql / postgres）")
	}
	if db == nil && backend != "mongodb" {
		return nil, fmt.Errorf("db 不能为 nil（仅 mongodb 可使用外部 Source）")
	}
	return newStore(backend, db)
}

// currentHandle 取当前 Registry 句柄（RLock 读，与 Close 的写入互斥，
// 消除句柄字段的并发读写数据竞争）。
func (s *Store) currentHandle() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.handle
}

// Close 释放 core Registry 句柄与连接池。句柄字段的读改写持写锁：
// 关闭后新发起的调用经 currentHandle 有序读到 0（由 core 侧显式报错），
// 不再与句柄使用构成无同步竞争。
func (s *Store) Close() error {
	s.mu.Lock()
	h := s.handle
	s.handle = 0
	s.mu.Unlock()
	if h != 0 {
		computeRegistries.Delete(h)
		rcoreRegistryDrop(h)
	}
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

// queryPlan 对应 core QueryPlan::to_value。
type queryPlan struct {
	Collection  string            `json:"collection"`
	Mode        string            `json:"mode"`
	Commands    []json.RawMessage `json:"commands"`
	Postprocess json.RawMessage   `json:"postprocess"`
	Sort        json.RawMessage   `json:"sort"`
	Degraded    []any             `json:"degraded"`
}

// Query 执行 GQL 查询，返回文档列表。
func (s *Store) Query(ctx context.Context, gql string, params map[string]any, actx *Context) ([]map[string]any, error) {
	plan, err := s.plan(ctx, rcorePlanQuery, gql, params, actx)
	if err != nil {
		return nil, s.normalizeProfileError(ctx, err)
	}
	s.emitPlanDegraded(ctx, plan.Degraded, "plan_degraded")
	items, err := s.executePlan(ctx, plan)
	if err != nil {
		return nil, err
	}
	rows, err := s.finalize(ctx, plan.Postprocess, items, actx)
	if err != nil {
		return nil, s.normalizeProfileError(ctx, err)
	}
	return rows, nil
}

// QueryOne 执行 GQL 查询取第一条（core 自动注入 $limit(1)）。
func (s *Store) QueryOne(ctx context.Context, gql string, params map[string]any, actx *Context) (map[string]any, error) {
	plan, err := s.plan(ctx, rcorePlanQueryOne, gql, params, actx)
	if err != nil {
		return nil, err
	}
	s.emitPlanDegraded(ctx, plan.Degraded, "plan_degraded")
	items, err := s.executePlan(ctx, plan)
	if err != nil {
		return nil, err
	}
	items, err = s.finalize(ctx, plan.Postprocess, items, actx)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, nil
	}
	return items[0], nil
}

// QueryWithCount 执行 GQL 查询返回 items + total + 分页元数据（对齐 node queryWithCount /
// py query_with_count 的出参契约：{items, total, hasMore, page, pageSize}）。
// 分页参数：params 传 page/pageSize（page 默认 0，pageSize 默认 50，上限 5000），
// 或 GQL 显式 $skip/$limit 反推；total 统计忽略分页但含权限注入的 owner 条件。
func (s *Store) QueryWithCount(ctx context.Context, gql string, params map[string]any, actx *Context) (map[string]any, error) {
	gqlP, err := rawCFor(gql) // gql 是裸字符串通道（Rust cstr 裸读）
	if err != nil {
		return nil, err
	}
	defer freeCArg(gqlP)
	paramsP, err := cArgFor(orEmptyParams(params))
	if err != nil {
		return nil, err
	}
	defer freeCArg(paramsP)
	ctxP, err := cArgFor(actx)
	if err != nil {
		return nil, err
	}
	defer freeCArg(ctxP)

	ret := rcorePlanQueryWithCnt(s.currentHandle(), gqlP, paramsP, ctxP)
	// CountQueryPlan.to_value 把 query 字段打平 + 追加 countCommand/page/pageSize，
	// 故一次解析同时覆盖 queryPlan 与分页扩展字段
	var plan struct {
		queryPlan
		CountCommand json.RawMessage `json:"countCommand"`
		Page         float64         `json:"page"`
		PageSize     float64         `json:"pageSize"`
	}
	if err := callFFIInto(ret, &plan); err != nil {
		return nil, err
	}
	s.emitPlanDegraded(ctx, plan.Degraded, "plan_degraded")

	items, err := s.executePlan(ctx, &plan.queryPlan)
	if err != nil {
		return nil, err
	}
	items, err = s.finalize(ctx, plan.Postprocess, items, actx)
	if err != nil {
		return nil, err
	}

	total, err := s.execCountScalar(ctx, plan.CountCommand)
	if err != nil {
		return nil, err
	}
	hasMore := (plan.Page+1.0)*plan.PageSize < total
	return map[string]any{
		"items":    items,
		"total":    int64(total),
		"hasMore":  hasMore,
		"page":     int64(plan.Page),
		"pageSize": int64(plan.PageSize),
	}, nil
}

// execCountScalar 执行 countDocuments 翻译结果，取第一行第一列标量
// （对齐 node 执行器 shapeResult 的 `case 'countDocuments': _scalar(out.rows)`；
// count 的 RowShape 为 empty，行还原产出空文档，必须取原始标量）。
func (s *Store) execCountScalar(ctx context.Context, cmd json.RawMessage) (float64, error) {
	if len(cmd) == 0 || string(cmd) == "null" {
		return 0, fmt.Errorf("CountQueryPlan 缺少 countCommand")
	}
	if name, _ := commandSource(cmd); name != DefaultSource {
		outcome, err := s.executeRawCommand(ctx, cmd)
		if err != nil {
			return 0, err
		}
		if len(outcome.Docs) == 0 {
			return 0, nil
		}
		count, err := countFromRows(outcome.Docs)
		return float64(count), err
	}
	tr, err := s.translateCommand(cmd)
	if err != nil {
		return 0, err
	}
	if len(tr.Stmts) != 1 {
		return 0, fmt.Errorf("countDocuments 应翻译为单条语句，实际 %d 条", len(tr.Stmts))
	}
	stmt := &tr.Stmts[0]
	args, err := bindParams(stmt.Params)
	if err != nil {
		return 0, err
	}
	conn, release, err := s.executor(ctx)
	if err != nil {
		return 0, err
	}
	defer release()
	var v any
	if err := conn.QueryRowContext(ctx, stmt.Text, args...).Scan(&v); err != nil {
		return 0, fmt.Errorf("count 执行失败: %w", err)
	}
	n := normalizeCell(v)
	switch t := n.(type) {
	case int64:
		return float64(t), nil
	case float64:
		return t, nil
	case json.Number:
		f, err := t.Float64()
		if err != nil {
			return 0, fmt.Errorf("count 结果非数值: %v", t)
		}
		return f, nil
	default:
		return 0, fmt.Errorf("count 结果非数值（%T）", v)
	}
}

func (s *Store) plan(
	ctx context.Context,
	f func(uint64, unsafe.Pointer, unsafe.Pointer, unsafe.Pointer) unsafe.Pointer,
	gql string, params map[string]any, actx *Context,
) (*queryPlan, error) {
	gqlP, err := rawCFor(gql) // gql 是裸字符串通道（Rust cstr 裸读）
	if err != nil {
		return nil, err
	}
	defer freeCArg(gqlP)
	paramsP, err := cArgFor(orEmptyParams(params))
	if err != nil {
		return nil, err
	}
	defer freeCArg(paramsP)
	ctxP, err := cArgFor(actx) // *Context 为 nil 时序列化为 null，core 视为无上下文
	if err != nil {
		return nil, err
	}
	defer freeCArg(ctxP)
	data, err := callFFI(f(s.currentHandle(), gqlP, paramsP, ctxP))
	if err != nil {
		return nil, err
	}
	data, err = s.applyRouteOverride(ctx, data)
	if err != nil {
		return nil, err
	}
	var plan queryPlan
	if err := json.Unmarshal(data, &plan); err != nil {
		return nil, err
	}
	return &plan, nil
}

func orEmptyParams(p map[string]any) map[string]any {
	if p == nil {
		return map[string]any{}
	}
	return p
}

// executePlan 执行命令序列（两阶段编排对齐 host/lib.rs query）。
func (s *Store) executePlan(ctx context.Context, plan *queryPlan) ([]map[string]any, error) {
	if len(plan.Commands) == 0 {
		return nil, fmt.Errorf("QueryPlan 缺少命令序列")
	}
	var firstCmd map[string]any
	if err := json.Unmarshal(plan.Commands[0], &firstCmd); err != nil {
		return nil, fmt.Errorf("第一段命令解析失败: %w", err)
	}
	if isVectorAggregate(firstCmd) {
		// Vector degradation manages candidate execution and core replay. The
		// first command must not be translated as unsupported vector SQL.
		return s.executeAggregateCommand(ctx, firstCmd)
	}
	outcome, err := s.executeRawCommand(ctx, plan.Commands[0])
	if err != nil {
		return nil, err
	}

	if plan.Mode == "two_phase" {
		if len(plan.Commands) < 2 {
			return nil, fmt.Errorf("TwoPhase 计划缺少第二条命令")
		}
		ids := idArray(outcome.Docs)
		var second map[string]any
		if err := json.Unmarshal(plan.Commands[1], &second); err != nil {
			return nil, fmt.Errorf("第二段命令解析失败: %w", err)
		}
		substituted := substituteIDs(second, phase1IDsPlaceholder, outcome.Docs)
		b, err := json.Marshal(substituted)
		if err != nil {
			return nil, err
		}
		o1, err := s.executeRawCommand(ctx, b)
		if err != nil {
			return nil, err
		}
		return s.restoreSortOrder(o1.Docs, ids, plan.Sort)
	}
	return outcome.Docs, nil
}

// restoreSortOrder 调 core 还原两阶段结果的原始排序。
func (s *Store) restoreSortOrder(items []map[string]any, ids []any, sort json.RawMessage) ([]map[string]any, error) {
	if len(sort) == 0 {
		sort = json.RawMessage("null")
	}
	sortP, err := cArgFor(json.RawMessage(sort))
	if err != nil {
		return nil, err
	}
	defer freeCArg(sortP)
	itemsP, err := cArgFor(items)
	if err != nil {
		return nil, err
	}
	defer freeCArg(itemsP)
	idsP, err := cArgFor(ids)
	if err != nil {
		return nil, err
	}
	defer freeCArg(idsP)
	ret := rcoreRestoreSortOrder(itemsP, idsP, sortP)
	var restored []map[string]any
	if err := callFFIInto(ret, &restored); err != nil {
		return nil, err
	}
	return restored, nil
}

// finalize 读路径后处理两段式（core finalize.rs 钦定的 FFI 分工）：
// ① prepare：同步 fn 内联（走回调桥）+ 默认值 + 权限裁剪，返回待宿主执行的 asyncFn fnRef；
// ② 宿主逐 fnRef 执行 Go 批量回调（原地改写 items）；
// ③ strip：剥离依赖注入字段。
func (s *Store) finalize(_ context.Context, postprocess json.RawMessage, items []map[string]any, actx *Context) ([]map[string]any, error) {
	if len(postprocess) == 0 || string(postprocess) == "null" {
		return items, nil
	}
	postP, err := cArgFor(json.RawMessage(postprocess))
	if err != nil {
		return nil, err
	}
	defer freeCArg(postP)
	ctxP, err := cArgFor(actx)
	if err != nil {
		return nil, err
	}
	defer freeCArg(ctxP)

	// ① prepare
	prepareP, err := cArgFor(items)
	if err != nil {
		return nil, err
	}
	defer freeCArg(prepareP)
	var prep struct {
		Items       []map[string]any `json:"items"`
		AsyncFnRefs []string         `json:"asyncFnRefs"`
	}
	ret := rcoreFinalizePrepare(s.currentHandle(), postP, prepareP, ctxP)
	if err := callFFIInto(ret, &prep); err != nil {
		return nil, err
	}

	// ② 宿主批量执行 asyncFn（fnRef 缺失注册 → 显式报错，经 `{"error":...}` 上浮）
	if len(prep.AsyncFnRefs) > 0 && len(prep.Items) > 0 {
		for _, fnRef := range prep.AsyncFnRefs {
			f, ok := s.computes.getAsync(fnRef)
			if !ok {
				return nil, fmt.Errorf("计算列 %s 未注册异步实现（RegisterCompute）", fnRef)
			}
			if err := f(actx, prep.Items); err != nil {
				return nil, fmt.Errorf("计算列 %s 执行失败: %w", fnRef, err)
			}
		}
	}

	// ③ strip
	itemsP, err := cArgFor(prep.Items)
	if err != nil {
		return nil, err
	}
	defer freeCArg(itemsP)
	stripRet := rcoreFinalizeStrip(postP, itemsP)
	var stripped []map[string]any
	if err := callFFIInto(stripRet, &stripped); err != nil {
		return nil, err
	}
	return stripped, nil
}
