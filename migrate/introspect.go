package migrate

import (
	"context"
	"fmt"
	"strings"

	gostore "github.com/coenddt/go-store"
)

type introspector interface {
	Introspect(context.Context, string, string) (*gostore.IntrospectRows, error)
	RawQuery(context.Context, string, ...any) ([]map[string]any, error)
}

func resolveOldDefs(ctx context.Context, store Store, opts Options) (map[string]map[string]any, *gostore.IntrospectRows, error) {
	if opts.OldDefs != nil {
		return opts.OldDefs, nil, nil
	}
	capable, ok := store.(introspector)
	if !ok {
		return nil, nil, fmt.Errorf("migrate: OldDefs=nil 需要 Store.Introspect 能力；或显式传 OldDefs")
	}
	rows, err := capable.Introspect(ctx, opts.Database, opts.Schema)
	if err != nil {
		return nil, nil, err
	}
	defs, err := gostore.SchemaFromRows(rows)
	if err != nil {
		return nil, nil, err
	}
	old := map[string]map[string]any{}
	for _, defn := range defs {
		name, _ := defn["name"].(string)
		old[name] = defn
		if collection, _ := defn["collection"].(string); collection != "" && collection != name {
			old[collection] = defn
		}
	}
	// core schemaFromRows only emits tables with recognizable _id/type shapes.
	// Arbitrary legacy tables may be omitted; keep a physical-column fallback
	// so addColumn still works instead of treating the table as absent.
	for _, table := range rows.Tables {
		collection := fmt.Sprint(table["name"])
		if _, exists := old[collection]; exists {
			continue
		}
		fields := map[string]any{}
		for _, column := range rows.Columns {
			if fmt.Sprint(column["table"]) != collection {
				continue
			}
			typ := physicalDeclaredType(fmt.Sprint(column["type"]))
			fields[fmt.Sprint(column["name"])] = typ
		}
		old[collection] = map[string]any{"name": collection, "collection": collection, "fields": fields}
	}
	return old, rows, nil
}

func physicalDeclaredType(raw string) string {
	upper := strings.ToUpper(raw)
	switch {
	case strings.Contains(upper, "INT"):
		return "long"
	case strings.Contains(upper, "REAL"), strings.Contains(upper, "FLOA"), strings.Contains(upper, "DOUB"):
		return "double"
	case strings.Contains(upper, "BOOL"):
		return "bool"
	default:
		return "string"
	}
}

func lookupOldDef(old map[string]map[string]any, name string, defn map[string]any) map[string]any {
	if found := old[name]; found != nil {
		return found
	}
	collection, _ := defn["collection"].(string)
	return old[collection]
}

func stripBuiltinFields(backend string, old, new map[string]any) map[string]any {
	names, err := gostore.BuiltinFieldNames(backend, new)
	if err != nil {
		return old
	}
	out := cloneDefinition(old)
	fields, _ := out["fields"].(map[string]any)
	for _, name := range names {
		delete(fields, name)
	}
	out["fields"] = fields
	return out
}

func physicalDefn(backend string, defn map[string]any) (map[string]any, error) {
	out := cloneDefinition(defn)
	fields, _ := defn["fields"].(map[string]any)
	physicalFields := map[string]any{}
	for name, field := range fields {
		physical, err := gostore.PhysicalName(backend, name)
		if err != nil {
			return nil, err
		}
		physicalFields[physical] = field
	}
	out["fields"] = physicalFields
	rawIndexes, _ := defn["indexes"].([]any)
	indexes := []any{}
	for _, raw := range rawIndexes {
		index, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		copied := cloneDefinition(index)
		keys, _ := index["keys"].(map[string]any)
		physicalKeys := map[string]any{}
		for name, direction := range keys {
			physical, err := gostore.PhysicalName(backend, name)
			if err != nil {
				return nil, err
			}
			physicalKeys[physical] = direction
		}
		copied["keys"] = physicalKeys
		indexes = append(indexes, copied)
	}
	out["indexes"] = indexes
	return out, nil
}

func alignNumericTypes(old, new map[string]any) map[string]any {
	if old == nil {
		return nil
	}
	oldFields, _ := old["fields"].(map[string]any)
	newFields, _ := new["fields"].(map[string]any)
	for name, rawNew := range newFields {
		rawOld, exists := oldFields[name]
		if !exists {
			continue
		}
		oldType := declaredType(rawOld)
		if oldType != "number" && oldType != "long" && oldType != "int" && oldType != "double" && oldType != "float" {
			continue
		}
		switch declaredType(rawNew) {
		case "int", "long", "float", "double", "number", "date", "datetime", "bool", "boolean":
			// Keep the old definition as the diff baseline; normalize its
			// physical integer family to core's canonical "number" marker.
			if spec, ok := rawOld.(map[string]any); ok {
				copied := map[string]any{}
				for key, value := range spec {
					copied[key] = value
				}
				copied["type"] = "number"
				oldFields[name] = copied
			} else {
				oldFields[name] = "number"
			}
		}
	}
	return old
}

func cloneDefinition(defn map[string]any) map[string]any {
	out := map[string]any{}
	for key, value := range defn {
		out[key] = value
	}
	return out
}
