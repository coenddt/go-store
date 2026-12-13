package migrate

import (
	"context"
	"fmt"

	gostore "github.com/coenddt/go-store"
	"github.com/coenddt/go-store/metadef"
)

var migrationDefn = metadef.MigrationModel()

func ensureVersionTable(ctx context.Context, store Store, opts Options) error {
	registrar, ok := store.(interface{ Register(map[string]any) error })
	if !ok {
		return fmt.Errorf("migrate: store 缺少 Register")
	}
	if err := registrar.Register(migrationDefn); err != nil {
		return err
	}
	tableDefn := withMigrationNamespace(migrationDefn, opts)
	if contextual, ok := store.(interface {
		EnsureTablesContext(context.Context, map[string]any) error
	}); ok {
		if err := contextual.EnsureTablesContext(ctx, tableDefn); err != nil {
			return err
		}
		return nil
	}
	return store.EnsureTables(tableDefn)
}

func migrateOne(ctx context.Context, store Store, opts Options, name string, defn map[string]any, version int, hash string, statements []string, appliedAt int64) error {
	run := store.RunAtomic
	if opts.Source != "" && opts.Source != gostore.DefaultSource {
		sourceRunner, ok := store.(interface {
			RunAtomicSource(context.Context, string, func(context.Context) error) error
		})
		if !ok {
			return fmt.Errorf("migrate: store 缺少 RunAtomicSource，无法在数据源 %q 原子迁移", opts.Source)
		}
		run = func(ctx context.Context, fn func(context.Context) error) error {
			return sourceRunner.RunAtomicSource(ctx, opts.Source, fn)
		}
	}
	return run(ctx, func(txCtx context.Context) error {
		executor, ok := store.(interface {
			ExecStatements(context.Context, []string) error
		})
		if !ok {
			return fmt.Errorf("migrate: store 缺少 ExecStatements；拒绝假装执行 DDL")
		}
		if err := executor.ExecStatements(txCtx, statements); err != nil {
			return err
		}
		_, err := store.Insert(txCtx, migrationModel, map[string]any{
			"_id":    MigrationID(opts.Tenant, opts.Env, opts.Backend, name, version),
			"tenant": opts.Tenant, "env": opts.Env, "backend": opts.Backend, "name": name,
			"hash": hash, "version": version, "appliedAt": appliedAt, "sqls": statements,
		}, opts.Context)
		return err
	})
}
