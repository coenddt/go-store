package workflow

import (
	"encoding/json"
	"fmt"
	"sort"

	gostore "github.com/coenddt/go-store"
)

// NewRegistry creates an empty workflow registry.
func NewRegistry(store Store, feedback Feedback) *Registry {
	if feedback == nil {
		feedback = func(Event) {}
	}
	return &Registry{definitions: map[string]map[string]any{}, feedback: feedback, store: store}
}

// Register validates and adds a definition. Same canonical JSON is idempotent;
// a different definition is rejected to prevent silent workflow replacement.
func (r *Registry) Register(defn map[string]any) error {
	return r.register(defn, false)
}

// Replace is reserved for control-plane restore/rollback. It validates before
// acquiring the lock and atomically replaces the named active definition.
func (r *Registry) Replace(defn map[string]any) error {
	return r.register(defn, true)
}

func (r *Registry) register(defn map[string]any, replace bool) error {
	if errs := Validate(defn, r.feedback); len(errs) > 0 {
		return &DefinitionError{Errors: errs}
	}
	name := defn["name"].(string)
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, exists := r.definitions[name]; exists {
		left, _ := json.Marshal(existing)
		right, _ := json.Marshal(defn)
		if string(left) == string(right) || replace {
			r.definitions[name] = deepCopy(defn)
			return nil
		}
		return &DefinitionError{Errors: []string{fmt.Sprintf("Workflow 已注册且定义不同，禁止覆盖: %s", name)}}
	}
	r.definitions[name] = deepCopy(defn)
	return nil
}

// Get returns a definition after read/denyRead filtering.
func (r *Registry) Get(name string, actx *gostore.Context) (map[string]any, error) {
	r.mu.RLock()
	defn, exists := r.definitions[name]
	r.mu.RUnlock()
	if !exists || !canRead(defn, actx) {
		return nil, &NotFound{Name: name}
	}
	return defn, nil
}

// List returns visible workflow names sorted for stable output.
func (r *Registry) List(actx *gostore.Context) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := []string{}
	for name, defn := range r.definitions {
		if canRead(defn, actx) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

func canRead(defn map[string]any, actx *gostore.Context) bool {
	if denied, _ := defn["denyRead"].(bool); denied {
		return false
	}
	return evaluateRoles(defn["read"], actx)
}

func evaluateRoles(roleList any, actx *gostore.Context) bool {
	if actx == nil || actx.Internal {
		return true
	}
	roles, ok := stringSlice(roleList)
	if roleList == nil || (ok && len(roles) == 0) {
		return true
	}
	if !ok {
		return false
	}
	effective := actx.Roles
	if len(effective) == 0 && actx.Role != "" {
		effective = []string{actx.Role}
	}
	for _, role := range effective {
		if contains(roles, role) {
			return true
		}
	}
	return contains(roles, "creator")
}

func runWhitelist(defn map[string]any) any {
	if run, ok := defn["run"]; ok && run != nil {
		if roles, ok := stringSlice(run); !ok || len(roles) > 0 {
			return run
		}
	}
	if write, exists := defn["write"]; exists {
		return write
	}
	return nil
}

func deepCopy(value map[string]any) map[string]any {
	encoded, _ := json.Marshal(value)
	var out map[string]any
	_ = json.Unmarshal(encoded, &out)
	return out
}
