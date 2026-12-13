package gostore

import (
	"sort"
	"strings"
)

// registrationLocation derives the core D13 location from a definition.
// Location is host metadata and is removed before sending the definition core.
func registrationLocation(defn map[string]any) map[string]any {
	location := map[string]any{"source": DefaultSource, "database": nil, "schema": nil}
	if source, ok := defn["datasource"].(string); ok && source != "" {
		location["source"] = source
	}
	for _, key := range []string{"database", "schema"} {
		if value, ok := defn[key].(string); ok && value != "" {
			location[key] = value
		}
	}
	return location
}

func coreRegistrationDefn(defn map[string]any) map[string]any {
	coreDefn := make(map[string]any, len(defn))
	for key, value := range defn {
		if key == "database" || key == "schema" || key == "_keyOrder" {
			continue
		}
		if key == "indexes" {
			value = coreRegistrationIndexes(value)
		}
		coreDefn[key] = value
	}
	return coreDefn
}

func coreRegistrationIndexes(value any) any {
	switch indexes := value.(type) {
	case []map[string]any:
		out := make([]map[string]any, len(indexes))
		for i, index := range indexes {
			out[i] = coreRegistrationIndex(index)
		}
		return out
	case []any:
		out := make([]any, len(indexes))
		for i, raw := range indexes {
			index, ok := raw.(map[string]any)
			if !ok {
				out[i] = raw
				continue
			}
			out[i] = coreRegistrationIndex(index)
		}
		return out
	default:
		return value
	}
}

func coreRegistrationIndex(index map[string]any) map[string]any {
	out := make(map[string]any, len(index))
	for key, value := range index {
		if key != "_keyOrder" {
			out[key] = value
		}
	}
	return out
}

func cloneSchemaMap(source map[string]any) map[string]any {
	out := make(map[string]any, len(source))
	for key, value := range source {
		out[key] = cloneSchemaValue(value)
	}
	return out
}

func cloneSchemaValue(value any) any {
	switch current := value.(type) {
	case map[string]any:
		return cloneSchemaMap(current)
	case []map[string]any:
		out := make([]map[string]any, len(current))
		for i, item := range current {
			out[i] = cloneSchemaMap(item)
		}
		return out
	case []any:
		out := make([]any, len(current))
		for i, item := range current {
			out[i] = cloneSchemaValue(item)
		}
		return out
	default:
		// Scalars, json.RawMessage and host-specific value types retain their
		// concrete Go representation (notably int64 versus float64).
		return value
	}
}

func (s *Store) cacheDefinition(source map[string]any) {
	// Never annotate the caller's map: migration and meta-restore reuse their
	// definitions for hashing, diffing and re-registration, and core rejects
	// host-only timestampUnit as an unknown top-level key.
	defn := cloneSchemaMap(source)
	name, _ := defn["name"].(string)
	prefix, _ := defn["idPrefix"].(string)
	if name == "" {
		return
	}
	keys := []string{}
	def := map[string]any{}
	if fm, ok := defn["fields"].(map[string]any); ok {
		for k, v := range fm {
			keys = append(keys, k)
			def[k] = v
		}
	}
	sort.Strings(keys)
	s.mu.Lock()
	s.prefixes[name] = prefix
	s.fields[name] = keys
	s.fieldsDef[name] = def
	// Host metadata used by write-time clock/unit selection. Keep the original
	// timestamps declaration for core and expose Node's normalized unit.
	if _, exists := defn["timestampUnit"]; !exists {
		switch defn["timestamps"] {
		case "s":
			defn["timestampUnit"] = "s"
		case false:
			defn["timestampUnit"] = nil
		default:
			defn["timestampUnit"] = "ms"
		}
	}
	s.definitions[name] = defn
	s.mu.Unlock()
}

// cacheDefinitionTree mirrors Node schema/mirror._mirror: the main definition
// plus its archive metadata. Archive registration itself is derived by core.
func (s *Store) cacheDefinitionTree(defn map[string]any) {
	s.cacheDefinition(defn)
	name, _ := defn["name"].(string)
	if name == "" || defn["archive"] == false || defn["_isArchive"] == true || strings.HasSuffix(name, "Deleted") {
		return
	}
	archive := make(map[string]any, len(defn)+4)
	for key, value := range defn {
		switch key {
		case "relations", "computes", "read", "write", "accessKeys", "ownerKey", "archive", "x-mcp":
			continue
		default:
			archive[key] = value
		}
	}
	archive["name"] = name + "Deleted"
	collection, _ := defn["collection"].(string)
	if collection == "" {
		collection = name
	}
	archive["collection"] = collection + "_deleted"
	archive["idPrefix"] = ""
	archive["timestamps"] = true
	archive["timestampUnit"] = "ms"
	archive["relations"] = map[string]any{}
	archive["computes"] = map[string]any{}
	fields := map[string]any{}
	if sourceFields, ok := defn["fields"].(map[string]any); ok {
		for field, spec := range sourceFields {
			fields[field] = spec
		}
	}
	fields[deletedAtKey] = map[string]any{"type": "number"}
	archive["fields"] = fields
	s.cacheDefinition(archive)
}

func (s *Store) forgetDefinition(name string) {
	s.mu.Lock()
	delete(s.prefixes, name)
	delete(s.fields, name)
	delete(s.fieldsDef, name)
	delete(s.definitions, name)
	s.mu.Unlock()
}

func (s *Store) forgetSchemaTree(name string) {
	s.forgetDefinition(name)
	s.forgetDefinition(name + "Deleted")
}

// idPrefix 从已注册 schema 取 idPrefix（缺省 ""，与 core registry 语义一致）。
func (s *Store) idPrefix(schema string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.prefixes[schema]
}

// nowFor mirrors Node crud/exec._nowFor: only timestamps:"s" switches the
// planner clock to seconds. Unregistered names retain the millisecond default;
// core remains the authority on whether timestamp fields are maintained.
func (s *Store) nowFor(schema string) int64 {
	s.mu.RLock()
	defn := s.definitions[schema]
	unit, _ := defn["timestampUnit"].(string)
	s.mu.RUnlock()
	now := nowMS()
	if unit == "s" {
		return now / 1000
	}
	return now
}
