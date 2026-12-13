package metadef

import (
	"context"

	gostore "github.com/coenddt/go-store"
)

const (
	// SchemaTable stores schema definition versions.
	SchemaTable = "__schemaDef"
	// WorkflowTable stores workflow definition versions.
	WorkflowTable = "__workflowDef"
	// FeedbackTable stores structured fallback/guard events.
	FeedbackTable = "__feedback"
)

// Kind selects the definition family and its storage table.
type Kind string

const (
	KindSchema   Kind = "schema"
	KindWorkflow Kind = "workflow"
	KindFeedback Kind = "feedback"
)

// DefinitionModel returns the built-in append-only definition table model.
func DefinitionModel(kind Kind) (map[string]any, error) {
	if kind == KindFeedback {
		return FeedbackModel(), nil
	}
	name, prefix, err := tableInfo(kind)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"name": name, "system": true, "collection": name, "idPrefix": prefix,
		"write": []any{},
		"fields": map[string]any{
			"_id":       map[string]any{"type": "string"},
			"tenant":    map[string]any{"type": "string"},
			"env":       map[string]any{"type": "string"},
			"name":      map[string]any{"type": "string"},
			"version":   map[string]any{"type": "int"},
			"defn":      map[string]any{"type": "object"},
			"status":    map[string]any{"type": "string"},
			"createdBy": map[string]any{"type": "string"},
		},
	}, nil
}

// MigrationModel returns the migration history table shared by all backends.
func MigrationModel() map[string]any {
	return map[string]any{
		"name": "__schemaMigration", "system": true, "collection": "__schemaMigration",
		"idPrefix": "mig", "write": []any{},
		"fields": map[string]any{
			"_id":       map[string]any{"type": "string"},
			"tenant":    map[string]any{"type": "string"},
			"env":       map[string]any{"type": "string"},
			"backend":   map[string]any{"type": "string"},
			"name":      map[string]any{"type": "string"},
			"hash":      map[string]any{"type": "string"},
			"version":   map[string]any{"type": "int"},
			"appliedAt": map[string]any{"type": "number"},
			"sqls":      map[string]any{"type": "array"},
		},
	}
}

// FeedbackModel returns the open event-audit schema. Write list is empty:
// ordinary roles cannot append directly; recorder uses Internal bootstrap.
func FeedbackModel() map[string]any {
	return map[string]any{
		"name": FeedbackTable, "system": true, "collection": FeedbackTable, "idPrefix": "fdbk",
		"write": []any{},
		"fields": map[string]any{
			"_id":     map[string]any{"type": "string"},
			"type":    map[string]any{"type": "string"},
			"code":    map[string]any{"type": "string"},
			"layer":   map[string]any{"type": "string"},
			"message": map[string]any{"type": "string"},
			"hint":    map[string]any{"type": "string"},
			"tenant":  map[string]any{"type": "string"},
			"env":     map[string]any{"type": "string"},
			"now":     map[string]any{"type": "number"},
		},
	}
}

func tableInfo(kind Kind) (name, prefix string, err error) {
	switch kind {
	case KindSchema:
		return SchemaTable, "sdef", nil
	case KindWorkflow:
		return WorkflowTable, "wdef", nil
	case KindFeedback:
		return FeedbackTable, "fdbk", nil
	default:
		return "", "", metaErrorf("metadef: 未知定义类型 %q", kind)
	}
}

// EnsureBuiltins registers and creates the selected definition table.
func EnsureBuiltins(host Host, kind Kind) error {
	defn, err := DefinitionModel(kind)
	if err != nil {
		return err
	}
	if err := host.Register(defn); err != nil {
		return err
	}
	return host.EnsureTables(defn)
}

// RegisterSchemaAndWorkflowBuiltins registers definitions without SQL DDL.
// MongoDB creates collections on first write and manages indexes separately.
func RegisterSchemaAndWorkflowBuiltins(host Host) error {
	for _, kind := range []Kind{KindSchema, KindWorkflow} {
		defn, err := DefinitionModel(kind)
		if err != nil {
			return err
		}
		if err := host.Register(defn); err != nil {
			return err
		}
	}
	return nil
}

// EnsureSchemaAndWorkflowBuiltins creates both definition tables.
func EnsureSchemaAndWorkflowBuiltins(host Host) error {
	if err := EnsureBuiltins(host, KindSchema); err != nil {
		return err
	}
	return EnsureBuiltins(host, KindWorkflow)
}

// Host is the go-store surface used by definition persistence and restore.
type Host interface {
	Query(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) ([]map[string]any, error)
	Insert(ctx context.Context, schema string, data map[string]any, actx *gostore.Context) (map[string]any, error)
	Register(defn map[string]any) error
	EnsureTables(defn map[string]any) error
}
