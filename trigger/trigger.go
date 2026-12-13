// Package trigger executes core-expanded write triggers: placeholders, change
// guards, when expressions and ordered host callbacks. Trigger writes do not
// recursively trigger another chain, matching the Node first-batch contract.
package trigger

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	gostore "github.com/coenddt/go-store"
)

// Callback receives fully resolved args and the trusted write context.
type Callback func(ctx context.Context, args map[string]any, actx *gostore.Context) error

// Registry maps fnRef to a host implementation.
type Registry struct {
	fns map[string]Callback
}

func NewRegistry() *Registry { return &Registry{fns: map[string]Callback{}} }

// NewStoreRunner wires both callback and direct command execution to one Store.
func NewStoreRunner(store *gostore.Store, registry *Registry) *Runner {
	return &Runner{Registry: registry, CommandExecutor: store.ExecuteTriggerCommand}
}

func (r *Registry) Register(fnRef string, callback Callback) error {
	if strings.TrimSpace(fnRef) == "" || callback == nil {
		return fmt.Errorf("ERR_TRIGGER_FN_REF:fnRef 与 callback 必填")
	}
	if _, exists := r.fns[fnRef]; exists {
		return fmt.Errorf("ERR_TRIGGER_FN_DUPLICATE:%s 已注册", fnRef)
	}
	r.fns[fnRef] = callback
	return nil
}

// HasTriggerFn reports whether fnRef is registered.
func (r *Registry) HasTriggerFn(fnRef string) bool {
	if r == nil {
		return false
	}
	_, ok := r.fns[fnRef]
	return ok
}

// HasTriggerFn forwards coverage checks to the registry.
func (r *Runner) HasTriggerFn(fnRef string) bool {
	return r != nil && r.Registry.HasTriggerFn(fnRef)
}

// Runner implements gostore.TriggerRunner. executed is per top-level write.
type Runner struct {
	Registry        *Registry
	CommandExecutor func(ctx context.Context, command map[string]any) error
}

func (r *Runner) RunTriggers(ctx context.Context, steps []map[string]any, scope gostore.TriggerScope) error {
	executed := map[string]bool{}
	for _, step := range steps {
		name, _ := step["name"].(string)
		id, _ := dig(scope.Root, "_id").(string)
		key := name + "#" + id
		if executed[key] {
			continue
		}
		matched, err := hit(step, scope)
		if err != nil {
			return err
		}
		if !matched {
			continue
		}
		executed[key] = true
		if rawCommand, ok := step["command"]; ok && rawCommand != nil {
			command, ok := rawCommand.(map[string]any)
			if !ok {
				return fmt.Errorf("ERR_TRIGGER_BAD_STEP:%s command 必须是对象", name)
			}
			resolved, err := resolveValue(command, scope)
			if err != nil {
				return err
			}
			command, ok = resolved.(map[string]any)
			if !ok {
				return fmt.Errorf("ERR_TRIGGER_BAD_STEP:%s command 解析后必须是对象", name)
			}
			if r == nil || r.CommandExecutor == nil {
				return fmt.Errorf("ERR_TRIGGER_COMMAND_EXECUTOR_MISSING:%s 的命令式触发器未装配 CommandExecutor", name)
			}
			if err := r.CommandExecutor(ctx, command); err != nil {
				return err
			}
			continue
		}
		callback, _ := step["callback"].(map[string]any)
		if callback == nil {
			return fmt.Errorf("ERR_TRIGGER_BAD_STEP:%s 缺少 command/callback", name)
		}
		ref, _ := callback["fnRef"].(string)
		var impl Callback
		if r != nil && r.Registry != nil {
			impl = r.Registry.fns[ref]
		}
		if impl == nil {
			return fmt.Errorf("ERR_TRIGGER_FN_MISSING:未注入触发器回调 %s", ref)
		}
		args, err := resolveValue(callback["args"], scope)
		if err != nil {
			return err
		}
		object, _ := args.(map[string]any)
		if args != nil && object == nil {
			return fmt.Errorf("ERR_TRIGGER_PLACEHOLDER:callback args 解析后必须是对象")
		}
		if object == nil {
			object = map[string]any{}
		}
		if err := impl(ctx, object, scope.Actx); err != nil {
			return err
		}
	}
	return nil
}

func hit(step map[string]any, scope gostore.TriggerScope) (bool, error) {
	onFields, _ := step["onFields"].([]any)
	if len(onFields) > 0 && scope.Before != nil {
		changed := false
		for _, raw := range onFields {
			field, _ := raw.(string)
			if !reflect.DeepEqual(dig(scope.Before, field), dig(scope.Root, field)) {
				changed = true
				break
			}
		}
		if !changed {
			return false, nil
		}
	}
	when, _ := step["when"].(map[string]any)
	return evalWhen(when, scope)
}

func dig(value any, path string) any {
	current := value
	for _, segment := range strings.Split(path, ".") {
		object, ok := current.(map[string]any)
		if !ok {
			return nil
		}
		current = object[segment]
	}
	return current
}
