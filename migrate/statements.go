package migrate

import (
	"context"
	"fmt"

	gostore "github.com/coenddt/go-store"
)

func migrationStatements(backend string, defn, old map[string]any, plan Plan, archiveColumns ...map[string]bool) ([]string, error) {
	if old == nil {
		stmts, err := gostore.CreateTableStatementsForBackend(backend, defn, false)
		if err != nil {
			return nil, err
		}
		indexes := indexDefs(defn)
		indexSQL, err := gostore.IndexStatementsForBackend(backend, defn, indexes)
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, indexSQL...)
		if defn["archive"] != false {
			archive := archiveDef(defn)
			archiveIndexes, err := gostore.IndexStatementsForBackend(backend, archive, indexDefs(archive))
			if err != nil {
				return nil, err
			}
			stmts = append(stmts, archiveIndexes...)
		}
		return stmts, nil
	}
	out := []string{}
	for _, change := range plan.Changes {
		switch change.Op {
		case "addColumn":
			physicalName := change.Name
			if old != nil {
				if _, exists := old["fields"].(map[string]any)[change.Name]; exists {
					physicalName = change.Name
				} else {
					translated, translateErr := gostore.PhysicalName(backend, change.Name)
					if translateErr != nil {
						return nil, translateErr
					}
					physicalName = translated
				}
			}
			single := cloneDefinition(defn)
			single["fields"] = map[string]any{physicalName: change.Field}
			var archiveState map[string]bool
			if len(archiveColumns) > 0 {
				archiveState = archiveColumns[0]
			}
			stmts, err := gostore.AddColumnStatementsForBackend(backend, single, map[string]any{}, archiveState)
			if err != nil {
				return nil, err
			}
			out = append(out, stmts...)
		case "widenColumn":
			stmt, err := gostore.WidenColumnStatement(backend, defn, change.Name)
			if err != nil {
				return nil, &Unsupported{Errors: []string{err.Error()}}
			}
			out = append(out, stmt)
		case "addIndex":
			stmts, err := gostore.IndexStatementsForBackend(backend, defn, []map[string]any{change.Defn})
			if err != nil {
				return nil, err
			}
			out = append(out, stmts...)
		default:
			return nil, fmt.Errorf("MIGRATION_UNSUPPORTED: 未知变更 %s", change.Op)
		}
	}
	return out, nil
}

func ensureBuiltinColumns(ctx context.Context, store Store, opts Options, defn map[string]any, probe *gostore.IntrospectRows, result *Result) error {
	raw, ok := store.(interface {
		ExecStatements(context.Context, []string) error
		RawQuery(context.Context, string, ...any) ([]map[string]any, error)
	})
	if !ok {
		return fmt.Errorf("migrate: introspect 内建列修复需要 ExecStatements/RawQuery")
	}
	table, err := gostore.PhysicalCollection(opts.Backend, defn)
	if err != nil {
		return err
	}
	if !tableExists(probe, table) {
		return nil
	}
	existing := columnsOf(probe, table)
	stmts, missing, err := gostore.ImplicitColumnStatements(opts.Backend, defn, existing)
	if err != nil {
		return err
	}
	if len(stmts) > 0 {
		if err := raw.ExecStatements(ctx, stmts); err != nil {
			reason := fmt.Sprintf("物理表 %s 缺内建列 %v，自动补列失败：%v", table, missing, err)
			name, _ := defn["name"].(string)
			result.Skipped = append(result.Skipped, Skipped{Name: name, Reason: reason})
			return &Unsupported{Errors: []string{reason}, Skipped: result.Skipped}
		}
		feedback(opts.Feedback, map[string]any{
			"type": "warning", "code": "migrationAutoAddBuiltinColumns", "layer": "migrate",
			"message": fmt.Sprintf("物理表 %s 缺内建列 %v，已自动补列", table, missing),
			"hint":    "新补列存量行为 NULL；归属键需按业务回填后 creator 行控才可见",
		})
	}
	return nil
}

func ensureArchiveStatements(backend string, defn map[string]any, probe *gostore.IntrospectRows) ([]string, error) {
	if defn["archive"] == false {
		return nil, nil
	}
	archive := archiveDef(defn)
	archiveTable, err := gostore.PhysicalCollection(backend, archive)
	if err != nil {
		return nil, err
	}
	if !tableExists(probe, archiveTable) {
		stmts, err := gostore.CreateTableStatementsForBackend(backend, archive, false)
		if err != nil {
			return nil, err
		}
		// createOneTable also creates the archive's own archive unless disabled.
		// Only the requested main archive belongs to this migration.
		return stmts[:1], nil
	}
	existing := columnsOf(probe, archiveTable)
	stmts, _, err := gostore.ImplicitColumnStatements(backend, archive, existing)
	return stmts, err
}

func allFieldNames(defn map[string]any) map[string]bool {
	out := map[string]bool{}
	for name := range defn["fields"].(map[string]any) {
		out[name] = true
	}
	return out
}

func tableExists(rows *gostore.IntrospectRows, table string) bool {
	for _, row := range rows.Tables {
		if fmt.Sprint(row["name"]) == table {
			return true
		}
	}
	return false
}

func columnsOf(rows *gostore.IntrospectRows, table string) map[string]bool {
	out := map[string]bool{}
	for _, column := range rows.Columns {
		if fmt.Sprint(column["table"]) == table {
			out[fmt.Sprint(column["name"])] = true
		}
	}
	return out
}

func indexDefs(defn map[string]any) []map[string]any {
	raw, _ := defn["indexes"].([]any)
	out := []map[string]any{}
	for _, item := range raw {
		if index, ok := item.(map[string]any); ok {
			out = append(out, index)
		}
	}
	return out
}

func archiveDef(defn map[string]any) map[string]any {
	out := cloneDefinition(defn)
	collection, _ := defn["collection"].(string)
	if collection == "" {
		collection, _ = defn["name"].(string)
	}
	out["collection"] = collection + "_deleted"
	fields := map[string]any{}
	if original, ok := defn["fields"].(map[string]any); ok {
		for key, value := range original {
			fields[key] = value
		}
	}
	fields["deletedAt"] = map[string]any{"type": "number"}
	out["fields"] = fields
	out["_isArchive"] = true
	return out
}

func feedback(fn func(map[string]any), event map[string]any) {
	if fn != nil {
		fn(event)
	}
}
