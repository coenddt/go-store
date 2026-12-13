package vector

import (
	"context"
	"fmt"
	"strings"

	gostore "github.com/coenddt/go-store"
)

// OneResult is the single-document reindex outcome.
type OneResult struct {
	Embedded int `json:"embedded"`
	Skipped  int `json:"skipped"`
}

// ReindexOne reloads one source document and writes vector+hash when stale.
func ReindexOne(ctx context.Context, store QueryUpdater, schemaName string, id any, opts Options) (*OneResult, error) {
	dim, err := validate(store, schemaName, &opts)
	if err != nil {
		return nil, err
	}
	projection := append([]string{"_id"}, opts.SourceFields...)
	projection = append(projection, opts.HashField)
	row, err := store.QueryOne(ctx, fmt.Sprintf("%s($condition:@c){ %s }", schemaName, strings.Join(projection, ", ")), map[string]any{
		"c": map[string]any{"_id": id},
	}, opts.Context)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, fmt.Errorf("ERR_REINDEX_NOT_FOUND:%s 无 _id=%v", schemaName, id)
	}
	if !opts.Force && row[opts.HashField] == HashText(opts.SourceFields, row) {
		return &OneResult{Skipped: 1}, nil
	}
	written, err := embedAndWrite(ctx, store, schemaName, opts, []map[string]any{row}, dim)
	if err != nil {
		return nil, err
	}
	return &OneResult{Embedded: written}, nil
}

// TriggerFnRef is the stable callback name expected by schema trigger config.
func TriggerFnRef(schemaName string) string { return schemaName + ".vectorReindex" }

// RegisterTrigger registers the vector callback through the small registry
// surface implemented by trigger.Registry without importing that module.
func RegisterTrigger(registry interface {
	Register(string, func(context.Context, map[string]any, *gostore.Context) error) error
}, store QueryUpdater, schemaName string, opts Options) error {
	callback := Trigger(store, schemaName, opts)
	return registry.Register(TriggerFnRef(schemaName), func(ctx context.Context, args map[string]any, _ *gostore.Context) error {
		_, err := callback(ctx, args)
		return err
	})
}

// Trigger returns a workflow-compatible callback that requires args._id.
func Trigger(store QueryUpdater, schemaName string, opts Options) func(ctx context.Context, args map[string]any) (any, error) {
	return func(ctx context.Context, args map[string]any) (any, error) {
		id, exists := args["_id"]
		if !exists || id == nil || id == "" {
			return nil, fmt.Errorf("ERR_REINDEX_TRIGGER:%s 缺少 args._id", TriggerFnRef(schemaName))
		}
		return ReindexOne(ctx, store, schemaName, id, opts)
	}
}
