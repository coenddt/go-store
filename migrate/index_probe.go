package migrate

import (
	"context"
	"fmt"
	"strings"

	gostore "github.com/coenddt/go-store"
)

func mariaDBServer(ctx context.Context, store Store) bool {
	raw, ok := store.(interface {
		RawQuery(context.Context, string, ...any) ([]map[string]any, error)
	})
	if !ok {
		return false
	}
	rows, err := raw.RawQuery(ctx, "SELECT VERSION() AS version")
	if err != nil || len(rows) != 1 {
		return false
	}
	return strings.Contains(strings.ToLower(fmt.Sprint(rows[0]["version"])), "mariadb")
}

// dropExistingMatchingIndexChanges removes only exact physical matches. The
// probe must provide ordered directions; missing or expression metadata fails
// closed and leaves the original DDL in place.
func dropExistingMatchingIndexChanges(backend, table string, plan Plan, probe *gostore.IntrospectRows, normalizeMariaDBDirections bool, emit func(map[string]any)) Plan {
	if probe == nil {
		return plan
	}
	existing := map[string]map[string]any{}
	for _, index := range probe.Indexes {
		if fmt.Sprint(index["table"]) != table {
			continue
		}
		existing[fmt.Sprint(index["name"])] = index
	}
	changes := make([]Change, 0, len(plan.Changes))
	for _, change := range plan.Changes {
		if change.Op == "addIndex" && exactIndexExists(backend, table, change.Defn, existing) {
			continue
		}
		if change.Op == "addIndex" && normalizeMariaDBDirections && exactMariaDBIgnoredDirectionIndex(backend, table, change.Defn, existing) {
			feedback(emit, map[string]any{
				"type": "indexDirectionIgnored", "code": "INDEX_DIRECTION_IGNORED", "layer": "migration",
				"backend": backend, "table": table, "index": change.Name,
				"message": "MariaDB 当前版本忽略索引 DESC 声明，物理索引为升序；重复迁移按既有索引处理",
			})
			continue
		}
		changes = append(changes, change)
	}
	plan.Changes = changes
	return plan
}

func exactIndexExists(backend, table string, declared map[string]any, existing map[string]map[string]any) bool {
	name, columns, directions, unique, err := gostore.PlainIndexSignature(backend, table, declared)
	if err != nil {
		return false
	}
	actual := existing[name]
	if actual == nil || fmt.Sprint(actual["unique"]) != boolFlag(unique) {
		return false
	}
	rawColumns, _ := actual["columns"].([]any)
	rawDirections, _ := actual["directions"].([]any)
	if len(rawColumns) != len(columns) || len(rawDirections) != len(directions) {
		return false
	}
	for i, column := range columns {
		if fmt.Sprint(rawColumns[i]) != column || fmt.Sprint(rawDirections[i]) != directions[i] {
			return false
		}
	}
	return true
}

func exactMariaDBIgnoredDirectionIndex(backend, table string, declared map[string]any, existing map[string]map[string]any) bool {
	name, columns, directions, unique, err := gostore.PlainIndexSignature(backend, table, declared)
	if err != nil || !containsDescending(directions) {
		return false
	}
	for i := range directions {
		if directions[i] == "-1" {
			directions[i] = "1"
		}
	}
	actual := existing[name]
	if actual == nil || fmt.Sprint(actual["unique"]) != boolFlag(unique) {
		return false
	}
	rawColumns, _ := actual["columns"].([]any)
	rawDirections, _ := actual["directions"].([]any)
	if len(rawColumns) != len(columns) || len(rawDirections) != len(directions) {
		return false
	}
	for i, column := range columns {
		if fmt.Sprint(rawColumns[i]) != column || fmt.Sprint(rawDirections[i]) != directions[i] {
			return false
		}
	}
	return true
}

func containsDescending(directions []string) bool {
	for _, direction := range directions {
		if direction == "-1" {
			return true
		}
	}
	return false
}

func boolFlag(value bool) string {
	if value {
		return "1"
	}
	return "0"
}
