package gostore

import (
	"context"
	"database/sql"
	"fmt"
)

// SyncSchemaOptions controls read-only physical schema synchronization.
// Backend identifies the metadata dialect. DB or Introspect supplies the
// physical driver; without either, the Store's default connection is used.
type SyncSchemaOptions struct {
	Backend string
	// DB is the physical driver connection. Nil selects the Store's default
	// connection; named-source callers pass that source's *sql.DB.
	DB *sql.DB
	// Introspect overrides metadata collection (for example sqldrivers.Introspect
	// adapted to this function). When set it owns backend-specific queries.
	Introspect   func(ctx context.Context, backend, database, schema string) (*IntrospectRows, error)
	Database     string
	Schema       string
	Datasource   string
	Overlay      []map[string]any
	RegisterDefs *bool
}

// MergeSchema combines introspected definitions with local overlays in core.
func MergeSchema(base, overlay []map[string]any) ([]map[string]any, error) {
	baseP, err := cArgFor(base)
	if err != nil {
		return nil, err
	}
	defer freeCArg(baseP)
	overlayP, err := cArgFor(overlay)
	if err != nil {
		return nil, err
	}
	defer freeCArg(overlayP)
	var defs []map[string]any
	if err := callFFIInto(rcoreMergeSchema(baseP, overlayP), &defs); err != nil {
		return nil, err
	}
	return defs, nil
}

// SyncSchema introspects physical structure, maps and merges it in core, then
// optionally registers all definitions atomically. It never issues DDL.
func (s *Store) SyncSchema(ctx context.Context, opts SyncSchemaOptions) ([]map[string]any, error) {
	backend := opts.Backend
	if backend == "" {
		backend = s.backend
	}
	if backend == "postgresql" {
		backend = "postgres"
	}
	if backend != "sqlite" && backend != "mysql" && backend != "postgres" {
		return nil, fmt.Errorf("未知 introspection 后端: %s（支持 mysql/postgres/sqlite）", backend)
	}
	var rows *IntrospectRows
	var err error
	switch {
	case opts.Introspect != nil:
		rows, err = opts.Introspect(ctx, backend, opts.Database, opts.Schema)
	case opts.DB != nil:
		if backend == "sqlite" {
			rows, err = introspectSQL(ctx, opts.DB, opts.Database)
		} else {
			return nil, fmt.Errorf("syncSchema: %s 需通过 opts.Introspect 接入 sqldrivers.Introspect；根模块不引入外部 SQL 驱动", backend)
		}
	case backend != s.backend:
		return nil, fmt.Errorf("syncSchema: backend %q 与 Store 默认连接 %q 不一致；请在 opts.DB/opts.Introspect 显式传入目标驱动", backend, s.backend)
	default:
		rows, err = s.Introspect(ctx, opts.Database, opts.Schema)
	}
	if err != nil {
		return nil, err
	}
	if rows == nil {
		return nil, fmt.Errorf("syncSchema: introspect 返回 nil rows，拒绝按空结构注册")
	}
	defs, err := SchemaFromRows(rows)
	if err != nil {
		return nil, err
	}
	if len(opts.Overlay) > 0 {
		defs, err = MergeSchema(defs, opts.Overlay)
		if err != nil {
			return nil, err
		}
	}
	for _, defn := range defs {
		if opts.Datasource != "" {
			defn["datasource"] = opts.Datasource
		}
		if opts.Database != "" {
			defn["database"] = opts.Database
		}
		if opts.Schema != "" {
			defn["schema"] = opts.Schema
		}
	}
	register := opts.RegisterDefs == nil || *opts.RegisterDefs
	if register && len(defs) > 0 {
		items := make([]RegisterItem, 0, len(defs))
		for _, defn := range defs {
			items = append(items, RegisterItem{Defn: defn})
		}
		if err := s.RegisterBatch(items); err != nil {
			return nil, err
		}
	}
	return defs, nil
}
