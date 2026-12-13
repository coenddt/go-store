// Package workflow implements the first linear workflow definition and run
// contract: query/mutation/fail steps, when guards and JSON placeholders.
package workflow

import (
	"context"
	"sync"

	gostore "github.com/coenddt/go-store"
)

// Feedback receives validation warnings and non-atomic execution events.
type Feedback func(Event)

// Event is a structured workflow warning.
type Event struct {
	Type    string   `json:"type"`
	Code    string   `json:"code"`
	Layer   string   `json:"layer"`
	Message string   `json:"message"`
	Hint    string   `json:"hint,omitempty"`
	Sources []string `json:"sources,omitempty"`
}

// Store is the host CRUD and audit surface. Mutation/Upsert/source prescan are
// optional capability assertions at execution time so lightweight test hosts
// remain source-compatible; a workflow needing missing capability fails loud.
type Store interface {
	Query(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) ([]map[string]any, error)
	Insert(ctx context.Context, schema string, data map[string]any, actx *gostore.Context) (map[string]any, error)
	Update(ctx context.Context, schema string, condition, data map[string]any, actx *gostore.Context) (map[string]any, error)
	Register(defn map[string]any) error
	EnsureTables(defn map[string]any) error
}

type mutationStore interface {
	Mutation(ctx context.Context, schema string, data any, actx *gostore.Context) (any, error)
}

type upsertStore interface {
	Upsert(ctx context.Context, schema string, condition, data map[string]any, options map[string]any, actx *gostore.Context) (map[string]any, error)
}

// SourceAtomicRunner opens the appropriate source transaction. *gostore.Store
// implements it, including the built-in database/sql default source.
type SourceAtomicRunner interface {
	RunAtomicSources(ctx context.Context, sources []string, fn func(context.Context) error) error
}

// SourcePrescan planner is a pure planning capability, not a write execution.
type SourcePrescan interface {
	PlanMutationSources(ctx context.Context, schema string, data map[string]any, actx *gostore.Context) ([]string, error)
}

// AtomicRunner is retained for host-provided default-SQL transactions.
type AtomicRunner interface {
	RunAtomic(ctx context.Context, fn func(context.Context) error) error
}

// Registry holds validated definitions. Same JSON shape is idempotent; a
// different definition with the same name is rejected (no silent overwrite).
type Registry struct {
	mu          sync.RWMutex
	definitions map[string]map[string]any
	feedback    Feedback
	store       Store
}

// Runner executes definitions and persists __workflowRun records.
type Runner struct {
	registry       *Registry
	store          Store
	atomic         AtomicRunner
	sourceAtomic   SourceAtomicRunner
	prescan        SourcePrescan
	feedback       Feedback
	now            func() int64
	requireContext bool
}

// Options configures registry/runner behavior.
type Options struct {
	Feedback       Feedback
	Atomic         AtomicRunner
	Now            func() int64
	RequireContext bool
}

// RunOptions controls dry-run and trusted route metadata. RouteOverride is
// server-constructed only; never bind it from an end-user or LLM request.
type RunOptions struct {
	DryRun        bool
	RouteOverride *gostore.RouteOverride
}

// Doc is the normalized workflow run returned to protocols.
type Doc struct {
	ID        string         `json:"_id,omitempty"`
	Status    string         `json:"status"`
	Error     any            `json:"error"`
	StepIndex *int           `json:"stepIndex,omitempty"`
	Raw       map[string]any `json:"-"`
}

// StepFailure marks a business/step error that becomes a run terminal state.
type StepFailure struct {
	Message string
	Index   int
}

func (e *StepFailure) Error() string { return e.Message }

// DefinitionError contains all registration validation errors.
type DefinitionError struct{ Errors []string }

func (e *DefinitionError) Error() string {
	message := "WORKFLOW_UNSUPPORTED:"
	for _, item := range e.Errors {
		message += " " + item + "；"
	}
	return message
}

// NotFound hides invisible definitions behind the same error as missing ones.
type NotFound struct{ Name string }

func (e *NotFound) Error() string { return "Workflow 未注册: " + e.Name }

// BuiltinName is the run audit model.
const BuiltinName = "__workflowRun"

// RunSchema returns the append-visible run model.
func RunSchema() map[string]any {
	return map[string]any{
		"name": BuiltinName, "system": true, "collection": BuiltinName, "idPrefix": "wfrun",
		"write": []any{},
		"fields": map[string]any{
			"_id":       map[string]any{"type": "string"},
			"workflow":  map[string]any{"type": "string"},
			"status":    map[string]any{"type": "string"},
			"input":     map[string]any{"type": "object"},
			"steps":     map[string]any{"type": "array"},
			"error":     map[string]any{"type": "string"},
			"stepIndex": map[string]any{"type": "int"},
			"dryRun":    map[string]any{"type": "bool"},
			"now":       map[string]any{"type": "number"},
		},
	}
}
