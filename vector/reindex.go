package vector

import (
	"context"
	"fmt"
	"strings"
	"time"

	gostore "github.com/coenddt/go-store"
)

const (
	DefaultPage = 200
	MaxPage     = 1000
)

// Embed returns vectors in the same order and cardinality as texts.
type Embed func(ctx context.Context, texts []string) ([][]float64, error)

// QueryUpdater is the store facade used by reindex.
type QueryUpdater interface {
	Query(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) ([]map[string]any, error)
	QueryOne(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) (map[string]any, error)
	Update(ctx context.Context, model string, condition, data map[string]any, actx *gostore.Context) (map[string]any, error)
	SchemaDefinition(name string) (map[string]any, error)
}

// Options controls validation and backfill.
type Options struct {
	Field        string
	HashField    string
	SourceFields []string
	Embed        Embed
	Filter       map[string]any
	PageSize     int
	Force        bool
	DryRun       bool
	Context      *gostore.Context
}

// Result matches the Node reindex counters.
type Result struct {
	Schema    string `json:"schema"`
	Field     string `json:"field"`
	Scanned   int    `json:"scanned"`
	Embedded  int    `json:"embedded"`
	Skipped   int    `json:"skipped"`
	Pending   int    `json:"pending"`
	Pages     int    `json:"pages"`
	DryRun    bool   `json:"dryRun"`
	ElapsedMS int64  `json:"elapsedMs"`
}

// ReindexVectors pages by _id anchor and writes vector+hash together per row.
func ReindexVectors(ctx context.Context, store QueryUpdater, schemaName string, opts Options) (*Result, error) {
	started := time.Now()
	dim, err := validate(store, schemaName, &opts)
	if err != nil {
		return nil, err
	}
	result := &Result{Schema: schemaName, Field: opts.Field, DryRun: opts.DryRun}
	anchor := any(nil)
	for {
		condition := pageCondition(opts.Filter, anchor)
		projection := append([]string{"_id"}, opts.SourceFields...)
		projection = append(projection, opts.HashField)
		gql := fmt.Sprintf("%s($condition:@c,$sort:@s,$limit:@l){ %s }", schemaName, strings.Join(projection, ", "))
		rows, err := store.Query(ctx, gql, map[string]any{
			"c": condition, "s": map[string]any{"_id": 1}, "l": opts.PageSize,
		}, opts.Context)
		if err != nil {
			return nil, err
		}
		result.Pages++
		result.Scanned += len(rows)
		todo := splitTodo(opts, rows, result)
		if len(todo) > 0 && !opts.DryRun {
			written, err := embedAndWrite(ctx, store, schemaName, opts, todo, dim)
			if err != nil {
				return nil, err
			}
			result.Embedded += written
		}
		anchor, err = advanceAnchor(rows, opts.PageSize)
		if err != nil {
			return nil, err
		}
		if anchor == nil {
			break
		}
	}
	result.ElapsedMS = time.Since(started).Milliseconds()
	return result, nil
}

func validate(store QueryUpdater, name string, opts *Options) (int, error) {
	def, err := store.SchemaDefinition(name)
	if err != nil {
		return 0, fmt.Errorf("ERR_REINDEX_SCHEMA:%w", err)
	}
	fields, _ := def["fields"].(map[string]any)
	vector, _ := fields[opts.Field].(map[string]any)
	if vector == nil || vector["type"] != "vector" {
		return 0, fmt.Errorf("ERR_REINDEX_FIELD:%s 不是 %s 的 vector 字段", opts.Field, name)
	}
	hash, _ := fields[opts.HashField].(map[string]any)
	if hash == nil || hash["type"] != "string" {
		return 0, fmt.Errorf("ERR_REINDEX_HASH_FIELD:%s 须为 string 字段", opts.HashField)
	}
	if len(opts.SourceFields) == 0 {
		return 0, fmt.Errorf("ERR_REINDEX_SOURCE:sourceFields 须为非空数组")
	}
	for _, field := range opts.SourceFields {
		defn, _ := fields[field].(map[string]any)
		if defn == nil || defn["type"] != "string" {
			return 0, fmt.Errorf("ERR_REINDEX_SOURCE:%s 须为 string 字段（摘要口径要求）", field)
		}
	}
	if opts.Embed == nil {
		return 0, fmt.Errorf("ERR_REINDEX_EMBED:embed 须为函数")
	}
	if opts.PageSize == 0 {
		opts.PageSize = DefaultPage
	}
	if opts.PageSize < 1 || opts.PageSize > MaxPage {
		return 0, fmt.Errorf("ERR_REINDEX_PAGE:pageSize 须为 1..%d 的整数", MaxPage)
	}
	dim := 0
	switch value := vector["dim"].(type) {
	case float64:
		dim = int(value)
	case int:
		dim = value
	}
	if dim < 1 {
		return 0, fmt.Errorf("ERR_REINDEX_FIELD:%s 缺少正整数 dim", opts.Field)
	}
	return dim, nil
}
