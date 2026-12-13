package workflow

import (
	"context"
	"fmt"
	"sort"

	gostore "github.com/coenddt/go-store"
)

func (r *Runner) execMutation(ctx context.Context, step map[string]any, state *evalState, actx *gostore.Context) (any, error) {
	data, err := resolveTree(step["data"], state, true)
	if err != nil {
		return nil, err
	}
	if !truthy(step["upsert"]) {
		mutation, ok := r.store.(mutationStore)
		if !ok {
			return nil, fmt.Errorf("ERR_CAPABILITY:当前 Store 未实现 Mutation，无法执行 workflow mutation")
		}
		return mutation.Mutation(ctx, step["model"].(string), data, actx)
	}
	dataMap, ok := data.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("upsert data 必须解析为对象，收到 %s", typeName(data))
	}
	rawMatch, err := resolveTree(step["match"], state, true)
	if err != nil {
		return nil, err
	}
	match, ok := rawMatch.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("match 必须解析为对象，收到 %s", typeName(rawMatch))
	}
	upsert, ok := r.store.(upsertStore)
	if !ok {
		return nil, fmt.Errorf("ERR_CAPABILITY:当前 Store 未实现 Upsert，无法执行 workflow upsert")
	}
	return upsert.Upsert(ctx, step["model"].(string), match, dataMap, nil, actx)
}

type execution struct {
	input map[string]any
	ctx   map[string]any
	trace []any
	dry   bool
	actx  *gostore.Context
}

func (r *Runner) execute(ctx context.Context, defn map[string]any, input map[string]any, opts RunOptions, actx *gostore.Context) (*execution, error) {
	dry := opts.DryRun
	if opts.RouteOverride != nil {
		ctx = gostore.WithRouteOverride(ctx, *opts.RouteOverride)
	}
	exec := &execution{input: input, ctx: map[string]any{}, trace: []any{}, dry: dry, actx: actx}
	steps := defn["steps"].([]any)
	if dry {
		return exec, r.runSteps(ctx, steps, exec)
	}
	sources, prescanErr := r.prescanSources(ctx, steps, exec.actx)
	if prescanErr != nil {
		r.feedback(Event{
			Type: "workflow_prescan_failed", Code: "workflowPrescanFailed", Layer: "workflow",
			Message: "run 源预扫失败：" + prescanErr.Error() + "；本 run 降级裸跑（跨步骤非原子，单步骤内仍原子）",
			Hint:    "检查 mutation 步骤的 model/结构是否可规划；预扫仅提取数据源，不影响执行",
		})
		return exec, r.runSteps(ctx, steps, exec)
	}
	if len(sources) == 1 {
		source := sources[0]
		if r.sourceAtomic != nil {
			err := r.sourceAtomic.RunAtomicSources(ctx, sources, func(txCtx context.Context) error {
				return r.runSteps(txCtx, steps, exec)
			})
			return exec, err
		}
		if source == gostore.DefaultSource && r.atomic != nil {
			err := r.atomic.RunAtomic(ctx, func(txCtx context.Context) error {
				return r.runSteps(txCtx, steps, exec)
			})
			return exec, err
		}
		r.feedback(Event{
			Type: "workflow_non_atomic", Code: "workflowNonAtomic", Layer: "workflow", Sources: sources,
			Message: "本 run 的写步骤仅涉及数据源 " + source + "，但 Go 宿主未注入对应事务器：按顺序执行（跨步骤非原子）",
			Hint:    "为 Store 注入 SourceAtomicRunner，或改用宿主代码编排",
		})
		return exec, r.runSteps(ctx, steps, exec)
	}
	if len(sources) > 1 {
		r.feedback(Event{
			Type: "workflow_non_atomic", Code: "workflowNonAtomic", Layer: "workflow", Sources: sources,
			Message: fmt.Sprintf("本 run 的写步骤跨 %d 个数据源：无法原子，按顺序执行（跨步骤非原子）", len(sources)),
			Hint:    "把写步骤收敛到单一数据源；跨源强一致请拆为宿主代码编排",
		})
	}
	return exec, r.runSteps(ctx, steps, exec)
}

func (r *Runner) prescanSources(ctx context.Context, steps []any, actx *gostore.Context) ([]string, error) {
	if r.prescan == nil {
		return nil, fmt.Errorf("当前 Store 未实现 SourcePrescan")
	}
	set := map[string]struct{}{}
	for _, raw := range steps {
		step := raw.(map[string]any)
		if step["op"] != "mutation" {
			continue
		}
		// Node prescans the raw definition: placeholders are structural strings
		// during planning and are resolved only immediately before execution.
		data := step["data"]
		items := []any{data}
		if array, ok := data.([]any); ok {
			items = array
		}
		for itemIndex, rawItem := range items {
			dataMap, ok := rawItem.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("data 第 %d 项必须是对象，收到 %T", itemIndex, rawItem)
			}
			sources, err := r.prescan.PlanMutationSources(ctx, step["model"].(string), dataMap, actx)
			if err != nil {
				return nil, fmt.Errorf("步骤 model=%v: %w", step["model"], err)
			}
			for _, source := range sources {
				if source == "" {
					source = gostore.DefaultSource
				}
				set[source] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(set))
	for source := range set {
		out = append(out, source)
	}
	sort.Strings(out)
	return out, nil
}

func (r *Runner) runSteps(ctx context.Context, rawSteps []any, exec *execution) error {
	for i, raw := range rawSteps {
		step := raw.(map[string]any)
		if err := r.runOne(ctx, step, i, exec); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runner) runOne(ctx context.Context, step map[string]any, index int, exec *execution) error {
	op, _ := step["op"].(string)
	asName, _ := step["as"].(string)
	entry := map[string]any{"as": nil, "op": op, "state": "ran"}
	if asName != "" {
		entry["as"] = asName
	}
	if when, exists := step["when"]; exists && when != nil {
		ok, err := evalWhen(when.(map[string]any), &evalState{input: exec.input, ctx: exec.ctx})
		if err != nil {
			err = &StepFailure{Message: fmt.Sprintf("when 判定失败: %v", err), Index: index}
			entry["state"] = "failed"
			entry["error"] = err.Error()
			exec.trace = append(exec.trace, entry)
			return err
		}
		if !ok {
			entry["state"] = "skipped"
			exec.trace = append(exec.trace, entry)
			return nil
		}
	}
	if exec.dry && (op == "mutation" || op == "fail") {
		entry["state"] = "wouldRun"
		exec.trace = append(exec.trace, entry)
		return nil
	}
	result, err := r.execStep(ctx, step, index, exec)
	if err != nil {
		var failure *StepFailure
		if asFailure(err, &failure) {
			err = withIndex(err, index)
		} else {
			// Node _execStepEntry converts every non-StepFailure from step
			// placeholder resolution, type handling and store calls into a
			// failed step, so the run audit can reach a terminal state.
			err = &StepFailure{Message: fmt.Sprintf("步骤 %d（%s）执行失败: %v", index, op, err), Index: index}
		}
		entry["state"] = "failed"
		entry["error"] = err.Error()
		exec.trace = append(exec.trace, entry)
		return err
	}
	if asName != "" {
		exec.ctx[asName] = result
	}
	entry["result"] = result
	exec.trace = append(exec.trace, entry)
	return nil
}

func (r *Runner) execStep(ctx context.Context, step map[string]any, index int, exec *execution) (any, error) {
	state := &evalState{input: exec.input, ctx: exec.ctx}
	switch step["op"] {
	case "query":
		params, err := resolveTree(step["params"], state, true)
		if err != nil && step["params"] != nil {
			return nil, err
		}
		if step["params"] != nil {
			if _, ok := params.(map[string]any); !ok {
				return nil, fmt.Errorf("params 必须解析为对象，收到 %s", typeName(params))
			}
		}
		paramMap, _ := params.(map[string]any)
		rows, err := r.store.Query(ctx, step["gql"].(string), paramMap, exec.actx)
		if err != nil {
			return nil, err
		}
		if len(rows) > 1 {
			return nil, stepError(fmt.Sprintf("query 步骤 %q 返回 %d 行（期望 ≤1：占位符引用要求唯一结果；请收紧条件或加 $limit:1）", step["as"], len(rows)))
		}
		if len(rows) == 0 {
			return nil, nil
		}
		return rows[0], nil
	case "mutation":
		return r.execMutation(ctx, step, state, exec.actx)
	case "fail":
		message, err := resolveString(step["message"].(string), state, true)
		if err != nil {
			return nil, err
		}
		text, ok := message.(string)
		if !ok {
			text = fmt.Sprint(message)
		}
		return nil, stepError(text)
	default:
		return nil, stepError(fmt.Sprintf("未知步骤 op %v", step["op"]))
	}
}

func withIndex(err error, index int) error {
	if failure, ok := err.(*StepFailure); ok {
		if failure.Index == 0 {
			failure.Index = index
		}
	}
	return err
}
