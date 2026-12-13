// Package migrate implements explicit-old-definition schema migration planning
// and SQLite add-table/add-column execution with version history.
package migrate

import (
	"fmt"
	"sort"

	"github.com/coenddt/go-store/metadef"
)

const unsupportedHint = "白名单外变更请分两版走：先加新列并回填，确认切换后再于下一版删除旧列"

// Change is one whitelisted migration operation.
type Change struct {
	Op    string         `json:"op"`
	Name  string         `json:"name,omitempty"`
	From  string         `json:"from,omitempty"`
	To    string         `json:"to,omitempty"`
	Field map[string]any `json:"field,omitempty"`
	Defn  map[string]any `json:"defn,omitempty"`
}

// Plan contains changes and destructive/unsupported errors.
type Plan struct {
	Changes []Change `json:"changes"`
	Errors  []string `json:"errors"`
}

// Unsupported stops execution when diff errors exist.
type Unsupported struct {
	Errors  []string
	Skipped []Skipped
}

func (e *Unsupported) Error() string {
	return "MIGRATION_UNSUPPORTED: " + joinStrings(e.Errors, "；") + "（" + unsupportedHint + "）"
}

// Skipped reports unchanged or unsupported schemas.
type Skipped struct {
	Name   string `json:"name"`
	Reason any    `json:"reason"`
}

func declaredType(field any) string {
	switch value := field.(type) {
	case string:
		return value
	case map[string]any:
		typ, _ := value["type"].(string)
		return typ
	default:
		return ""
	}
}

// DiffDefs follows Node ddl/diff.js: add table/column and safe widening only.
func DiffDefs(oldDefn, newDefn map[string]any) Plan {
	if oldDefn == nil {
		return Plan{Changes: []Change{{Op: "addTable", Defn: newDefn}}}
	}
	plan := Plan{Changes: []Change{}, Errors: []string{}}
	oldFields, _ := oldDefn["fields"].(map[string]any)
	newFields, _ := newDefn["fields"].(map[string]any)
	for name, rawNew := range newFields {
		if name == "_id" {
			continue // Go SQLite currently has a fixed TEXT _id strategy.
		}
		rawOld, exists := oldFields[name]
		if !exists {
			field, _ := rawNew.(map[string]any)
			if field == nil {
				field = map[string]any{"type": rawNew}
			}
			plan.Changes = append(plan.Changes, Change{Op: "addColumn", Name: name, Field: field})
			continue
		}
		oldType, newType := declaredType(rawOld), declaredType(rawNew)
		if oldType == newType {
			if newType == "vector" {
				oldVector, _ := rawOld.(map[string]any)
				newVector, _ := rawNew.(map[string]any)
				if oldVector["dim"] != newVector["dim"] || metric(oldVector) != metric(newVector) {
					plan.Errors = append(plan.Errors, fmt.Sprintf("字段 %q 的 vector 元数据变更不支持", name))
				}
			}
			continue
		}
		if canWiden(oldType, newType) {
			plan.Changes = append(plan.Changes, Change{Op: "widenColumn", Name: name, From: oldType, To: newType})
		} else {
			plan.Errors = append(plan.Errors, fmt.Sprintf("字段 %q 类型 %q → %q 非放宽变更", name, oldType, newType))
		}
	}
	removed := make([]string, 0)
	for name := range oldFields {
		if name == "_id" {
			continue // primary key is implicit and never a removable business field
		}
		if _, ok := newFields[name]; !ok {
			removed = append(removed, name)
		}
	}
	sort.Strings(removed)
	for _, name := range removed {
		plan.Errors = append(plan.Errors, fmt.Sprintf("删除字段 %q 不支持（破坏性变更；请显式走数据迁移脚本）", name))
	}
	for _, index := range addedIndexes(oldDefn, newDefn) {
		plan.Changes = append(plan.Changes, Change{Op: "addIndex", Defn: index})
	}
	oldCollection := collectionName(oldDefn)
	newCollection := collectionName(newDefn)
	if oldCollection != newCollection {
		plan.Errors = append(plan.Errors, fmt.Sprintf("collection 改名不支持（%q → %q；破坏性变更）", oldCollection, newCollection))
	}
	return plan
}

func canWiden(from, to string) bool {
	switch from {
	case "int":
		return to == "long" || to == "float" || to == "double"
	case "long":
		return to == "float" || to == "double"
	case "float":
		return to == "double"
	}
	return false
}

func metric(field map[string]any) string {
	if value, ok := field["metric"].(string); ok && value != "" {
		return value
	}
	return "cosine"
}

func collectionName(defn map[string]any) string {
	if collection, ok := defn["collection"].(string); ok && collection != "" {
		return collection
	}
	name, _ := defn["name"].(string)
	return name
}

func addedIndexes(oldDefn, newDefn map[string]any) []map[string]any {
	old := indexFingerprints(oldDefn)
	added := []map[string]any{}
	rawIndexes, _ := newDefn["indexes"].([]any)
	for _, raw := range rawIndexes {
		index, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		keys, _ := index["keys"].(map[string]any)
		if len(keys) == 0 {
			continue
		}
		hash, err := HashOf(index)
		if err == nil && !old[hash] {
			added = append(added, index)
		}
	}
	return added
}

func indexFingerprints(defn map[string]any) map[string]bool {
	out := map[string]bool{}
	rawIndexes, _ := defn["indexes"].([]any)
	for _, raw := range rawIndexes {
		index, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if hash, err := HashOf(index); err == nil {
			out[hash] = true
		}
	}
	return out
}

// HashOf uses the shared canonical JSON/SHA-1 contract.
func HashOf(defn map[string]any) (string, error) { return metadef.Fingerprint(defn) }

// MigrationID is the version-row natural key.
func MigrationID(tenant, env, backend, name string, version int) string {
	return fmt.Sprintf("%s\x1f%s\x1f%s\x1f%s\x1f%d", tenant, env, backend, name, version)
}

func joinStrings(values []string, separator string) string {
	out := ""
	for i, value := range values {
		if i > 0 {
			out += separator
		}
		out += value
	}
	return out
}
