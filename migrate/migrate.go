package migrate

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	gostore "github.com/coenddt/go-store"
)

const migrationModel = "__schemaMigration"

// Options controls one migration batch. OldDefs nil triggers physical
// introspection through Store.Introspect; an empty non-nil map means addTable.
type Options struct {
	Backend  string
	Source   string
	Tenant   string
	Env      string
	Database string
	Schema   string
	Defs     map[string]map[string]any
	OldDefs  map[string]map[string]any
	Context  *gostore.Context
	Now      func() time.Time
	Feedback func(map[string]any)
}

// Applied records a new version row.
type Applied struct {
	Name    string `json:"name"`
	From    int    `json:"from"`
	To      int    `json:"to"`
	Version int    `json:"version"`
}

// Result is the per-table independent transaction summary.
type Result struct {
	Applied []Applied `json:"applied"`
	Skipped []Skipped `json:"skipped"`
}

// Store is the required migration facade.
type Store interface {
	EnsureTables(defn map[string]any) error
	EnsureTablesContext(ctx context.Context, defn map[string]any) error
	CreateIndexes(ctx context.Context, defn map[string]any, indexes []map[string]any) error
	Register(defn map[string]any) error
	Query(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) ([]map[string]any, error)
	Insert(ctx context.Context, model string, data map[string]any, actx *gostore.Context) (map[string]any, error)
	RunAtomic(ctx context.Context, fn func(context.Context) error) error
}

// Migrate applies each table in its own transaction; multiple tables are not a
// distributed transaction. Version row and DDL share the ambient connection.
func Migrate(ctx context.Context, store Store, opts Options) (*Result, error) {
	if opts.Backend == "" || opts.Defs == nil {
		return nil, fmt.Errorf("migrate: backend/defs 必填")
	}
	if opts.Backend != "sqlite" && opts.Backend != "mysql" && opts.Backend != "postgres" {
		return nil, fmt.Errorf("migrate: 不支持后端 %q", opts.Backend)
	}
	ctx = withMigrationRoute(ctx, opts)
	if err := ensureVersionTable(ctx, store, opts); err != nil {
		return nil, err
	}
	oldDefs, probe, err := resolveOldDefs(ctx, store, opts)
	if err != nil {
		return nil, err
	}
	result := &Result{Applied: []Applied{}, Skipped: []Skipped{}}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	for name, defn := range opts.Defs {
		hash, err := HashOf(defn)
		if err != nil {
			return nil, err
		}
		defn = withMigrationNamespace(defn, opts)
		rows, err := store.Query(ctx, migrationModel+"($condition:@c){_id,version,hash}", map[string]any{
			"c": map[string]any{"tenant": opts.Tenant, "env": opts.Env, "backend": opts.Backend, "name": name},
		}, opts.Context)
		if err != nil {
			return nil, err
		}
		from, latestHash := latestHistory(rows)
		if len(rows) > 0 && latestHash == hash {
			result.Skipped = append(result.Skipped, Skipped{Name: name, Reason: "unchanged"})
			continue
		}
		old := lookupOldDef(oldDefs, name, defn)
		if opts.OldDefs == nil && old == nil {
			collection, _ := defn["collection"].(string)
			if collection == "" {
				collection = name
			}
			if probe != nil {
				if physicalCollection, nameErr := gostore.PhysicalCollection(opts.Backend, defn); nameErr == nil && tableExists(probe, physicalCollection) {
					collection = physicalCollection
				}
			}
			if probe != nil && tableExists(probe, collection) {
				fields := map[string]any{}
				for physical := range columnsOf(probe, collection) {
					fields[physical] = "string"
				}
				old = map[string]any{"name": name, "collection": collection, "fields": fields}
			}
		}
		physicalNew, err := physicalDefn(opts.Backend, defn)
		if err != nil {
			return nil, err
		}
		if old != nil && opts.OldDefs == nil {
			// Only introspected definitions use physical column names. Explicit
			// OldDefs follow the caller's logical schema definition contract.
			old = stripBuiltinFields(opts.Backend, old, physicalNew)
			old = alignNumericTypes(old, physicalNew)
		}
		plan := DiffDefs(old, defn)
		if opts.OldDefs == nil {
			plan = DiffDefs(old, physicalNew)
		}
		if len(plan.Errors) > 0 {
			result.Skipped = append(result.Skipped, Skipped{Name: name, Reason: plan.Errors})
			return result, &Unsupported{Errors: plan.Errors, Skipped: result.Skipped}
		}
		if probe != nil && opts.OldDefs == nil {
			physicalCollection, nameErr := gostore.PhysicalCollection(opts.Backend, physicalNew)
			if nameErr != nil {
				return nil, nameErr
			}
			mariaDB := opts.Backend == "mysql" && mariaDBServer(ctx, store)
			plan = dropExistingMatchingIndexChanges(opts.Backend, physicalCollection, plan, probe, mariaDB, opts.Feedback)
		}
		archiveColumns := map[string]bool(nil)
		if probe != nil && opts.OldDefs == nil {
			archiveName, nameErr := gostore.PhysicalCollection(opts.Backend, archiveDef(defn))
			if nameErr != nil {
				return nil, nameErr
			}
			if tableExists(probe, archiveName) {
				archiveColumns = columnsOf(probe, archiveName)
			} else {
				// ensureArchiveStatements creates a complete archive before the
				// main-table ADD COLUMN statements.
				archiveColumns = allFieldNames(physicalNew)
			}
		}
		statements, err := migrationStatements(opts.Backend, physicalNew, old, plan, archiveColumns)
		if err != nil {
			return nil, err
		}
		if probe != nil && opts.OldDefs == nil {
			extra, err := ensureArchiveStatements(opts.Backend, physicalNew, probe)
			if err != nil {
				return nil, err
			}
			statements = append(extra, statements...)
			if err := ensureBuiltinColumns(ctx, store, opts, defn, probe, result); err != nil {
				return result, err
			}
		}
		version := from + 1
		if err := migrateOne(ctx, store, opts, name, defn, version, hash, statements, now().UnixMilli()); err != nil {
			return result, err
		}
		result.Applied = append(result.Applied, Applied{Name: name, From: from, To: version, Version: version})
	}
	return result, nil
}

func latestHistory(rows []map[string]any) (int, string) {
	latest := 0
	hash := ""
	for _, row := range rows {
		if v := versionNumber(row["version"]); v >= latest {
			latest = v
			hash, _ = row["hash"].(string)
		}
	}
	return latest, hash
}

func versionNumber(value any) int {
	switch number := value.(type) {
	case int:
		return number
	case int64:
		return int(number)
	case float64:
		return int(number)
	case json.Number:
		parsed, _ := number.Int64()
		return int(parsed)
	case string:
		parsed, _ := strconv.Atoi(number)
		return parsed
	default:
		return 0
	}
}
