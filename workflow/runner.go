package workflow

import (
	"context"
	"fmt"
	"time"

	gostore "github.com/coenddt/go-store"
)

// NewRunner ensures the audit schema and creates a workflow runner.
func NewRunner(store Store, opts Options) (*Runner, error) {
	if store == nil {
		return nil, fmt.Errorf("workflow: store 必填")
	}
	if err := ensureRunSchema(store); err != nil {
		return nil, err
	}
	feedback := opts.Feedback
	if feedback == nil {
		feedback = func(Event) {}
	}
	now := opts.Now
	if now == nil {
		now = func() int64 { return time.Now().UnixMilli() }
	}
	atomic := opts.Atomic
	if atomic == nil {
		if runner, ok := store.(AtomicRunner); ok {
			atomic = runner
		}
	}
	sourceAtomic, _ := store.(SourceAtomicRunner)
	prescan, _ := store.(SourcePrescan)
	registry := NewRegistry(store, feedback)
	return &Runner{
		registry: registry, store: store, atomic: atomic, sourceAtomic: sourceAtomic,
		prescan: prescan, feedback: feedback, now: now, requireContext: opts.RequireContext,
	}, nil
}

// Registry exposes definition registration/query.
func (r *Runner) Registry() *Registry { return r.registry }

// Register validates and registers a workflow.
func (r *Runner) Register(defn map[string]any) error { return r.registry.Register(defn) }

// Replace applies a control-plane definition version.
func (r *Runner) Replace(defn map[string]any) error { return r.registry.Replace(defn) }

// RestoreWorkflows adapts metadef latest-active rows to control-plane replace.
func (r *Runner) RestoreWorkflows(definitions []map[string]any) error {
	for _, defn := range definitions {
		if err := r.registry.Replace(defn); err != nil {
			return err
		}
	}
	return nil
}

// Run executes a workflow and persists running then terminal audit records.
// Business/step failures are returned as a Doc with failed status and nil Go
// error; programming errors (missing definition, invalid input) are errors.
func (r *Runner) Run(ctx context.Context, name string, input any, opts RunOptions, actx *gostore.Context) (*Doc, error) {
	defn, err := r.registry.Get(name, actx)
	if err != nil {
		return nil, err
	}
	inputMap, err := normalizeInput(input)
	if err != nil {
		return nil, err
	}
	now := r.now()
	raw := map[string]any{
		"workflow": name, "status": "running", "input": inputMap, "steps": []any{},
		"error": nil, "stepIndex": nil, "dryRun": opts.DryRun, "now": now,
	}
	reason := r.rejectionReason(defn, actx)
	internal := &gostore.Context{Internal: true}
	if reason != "" {
		raw["status"] = "rejected"
		raw["error"] = reason
		saved, err := r.store.Insert(ctx, BuiltinName, raw, internal)
		if err != nil {
			return nil, err
		}
		return docFromRaw(raw, saved), nil
	}
	saved, err := r.store.Insert(ctx, BuiltinName, raw, internal)
	if err != nil {
		return nil, err
	}
	runID, _ := saved["_id"].(string)
	exec, runErr := r.execute(ctx, defn, inputMap, opts, actx)
	status := "succeeded"
	if opts.DryRun {
		status = "drySucceeded"
	}
	var failure *StepFailure
	if runErr != nil {
		if asFailure(runErr, &failure) {
			status = "failed"
			if opts.DryRun {
				status = "dryFailed"
			}
			raw["error"] = failure.Error()
			raw["stepIndex"] = failure.Index
		} else {
			return nil, runErr
		}
	}
	raw["status"] = status
	raw["steps"] = exec.trace
	if failure != nil {
		raw["error"] = failure.Error()
		raw["stepIndex"] = failure.Index
	}
	if runID != "" {
		if _, err := r.store.Update(ctx, BuiltinName, map[string]any{"_id": runID}, map[string]any{
			"status": status, "steps": exec.trace, "error": raw["error"], "stepIndex": raw["stepIndex"],
		}, internal); err != nil {
			return nil, err
		}
	}
	return docFromRaw(raw, saved), nil
}

// RunWorkflow implements store-endpoint's WorkflowRunner port.
func (r *Runner) RunWorkflow(ctx context.Context, name string, input any, actx *gostore.Context) (*endpointDoc, error) {
	doc, err := r.Run(ctx, name, input, RunOptions{}, actx)
	if err != nil {
		return nil, err
	}
	return &endpointDoc{ID: doc.ID, Status: doc.Status, Error: doc.Error, Raw: doc.Raw}, nil
}

// endpointDoc is a type alias shape accepted structurally by store-endpoint;
// callers may also use Doc directly when no protocol import is desired.
type endpointDoc = Doc

func normalizeInput(input any) (map[string]any, error) {
	if input == nil {
		return map[string]any{}, nil
	}
	object, ok := input.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("run(name, input) 的 input 须为 dict，收到 %s", typeName(input))
	}
	return object, nil
}

func (r *Runner) rejectionReason(defn map[string]any, actx *gostore.Context) string {
	if r.requireContext && actx == nil {
		return "ERR_NO_CONTEXT: 上下文强制开启，无 ctx 拒跑（fail-secure 优先于 dry-run）"
	}
	if !evaluateRoles(runWhitelist(defn), actx) {
		return fmt.Sprintf("run 白名单拦截: 触发者角色不在 run 白名单内（%s）", jsonText(runWhitelist(defn)))
	}
	return ""
}

func ensureRunSchema(store Store) error {
	if err := store.Register(RunSchema()); err != nil {
		return err
	}
	return store.EnsureTables(RunSchema())
}

func docFromRaw(raw map[string]any, saved map[string]any) *Doc {
	id, _ := saved["_id"].(string)
	doc := &Doc{ID: id, Status: stringValue(raw["status"]), Error: raw["error"], Raw: raw}
	if index, ok := raw["stepIndex"].(int); ok {
		doc.StepIndex = &index
	} else if number, ok := raw["stepIndex"].(float64); ok {
		converted := int(number)
		doc.StepIndex = &converted
	}
	raw["_id"] = id
	if saved != nil {
		for _, key := range []string{"createdAt", "updatedAt"} {
			if value, exists := saved[key]; exists {
				raw[key] = value
			}
		}
	}
	return doc
}

func stringValue(value any) string { text, _ := value.(string); return text }

func asFailure(err error, target **StepFailure) bool {
	for err != nil {
		if failure, ok := err.(*StepFailure); ok {
			*target = failure
			return true
		}
		type unwrapper interface{ Unwrap() error }
		wrapped, ok := err.(unwrapper)
		if !ok {
			return false
		}
		err = wrapped.Unwrap()
	}
	return false
}
