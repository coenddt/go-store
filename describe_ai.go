package gostore

import (
	"fmt"
	"sort"
	"strings"
)

// AIField describes one readable field. Type is nil for core-added timestamp
// fields that are absent from the host definition mirror.
type AIField struct {
	Name string
	Type any
}

// AIRelation is the prompt-safe projection of a relation.
type AIRelation struct {
	Model string `json:"model"`
	Type  string `json:"type"`
}

// AICompute contains only non-empty aggregation/type metadata.
type AICompute struct {
	Agg  any `json:"agg,omitempty"`
	Type any `json:"type,omitempty"`
}

// AISchema is one model in DescribeForAI output. With a nil identity, Fields
// is a sorted []string; with a non-nil identity it is map[string]any.
type AISchema struct {
	Name      string                `json:"name"`
	Fields    any                   `json:"fields"`
	Relations map[string]AIRelation `json:"relations,omitempty"`
	Computes  map[string]AICompute  `json:"computes,omitempty"`
}

// DescribeForAI returns a prompt-safe schema summary. It never emits indexes,
// datasource, database or physical schema details. Errors from core permission
// decisions are returned, not converted into an empty/open schema.
func (s *Store) DescribeForAI(actx *Context) ([]AISchema, error) {
	names, err := s.ListSchemas()
	if err != nil {
		return nil, err
	}
	out := make([]AISchema, 0, len(names))
	for _, name := range names {
		if strings.HasSuffix(name, "Deleted") {
			continue
		}
		defn, err := s.SchemaDefinition(name)
		if err != nil {
			return nil, err
		}
		summary, include, err := s.describeModel(name, defn, actx)
		if err != nil {
			return nil, err
		}
		if include {
			out = append(out, summary)
		}
	}
	return out, nil
}

func (s *Store) describeModel(name string, defn map[string]any, actx *Context) (AISchema, bool, error) {
	if actx == nil {
		// No-identity summaries use the original host definition mirror:
		// core-added timestamp fields are an implementation detail here.
		return AISchema{Name: name, Fields: s.SchemaFieldsKeys(name)}, true, nil
	}
	fieldNames := sortedMapKeys(definitionMap(defn, "fields"))
	allowed, err := s.RbacCan(name, "read", actx)
	if err != nil {
		return AISchema{}, false, err
	}
	if !allowed {
		return AISchema{}, false, nil
	}
	readable, err := s.RbacReadableFields(name, actx)
	if err != nil {
		return AISchema{}, false, err
	}
	fieldTypes := map[string]any{}
	allowedSet := optionalStringSet(readable)
	for _, field := range fieldNames {
		if allowedSet != nil {
			if _, ok := allowedSet[field]; !ok {
				continue
			}
		}
		fieldTypes[field] = aiFieldType(definitionMap(defn, "fields")[field])
	}
	for _, field := range readable {
		if _, exists := fieldTypes[field]; !exists {
			fieldTypes[field] = nil
		}
	}
	relations, err := s.aiRelations(name, defn, actx)
	if err != nil {
		return AISchema{}, false, err
	}
	computes, err := s.aiComputes(name, defn, actx)
	if err != nil {
		return AISchema{}, false, err
	}
	return AISchema{Name: name, Fields: fieldTypes, Relations: relations, Computes: computes}, true, nil
}

func (s *Store) aiRelations(name string, defn map[string]any, actx *Context) (map[string]AIRelation, error) {
	readable, err := s.RbacReadableRelations(name, actx)
	if err != nil {
		return nil, err
	}
	allowed := optionalStringSet(readable)
	out := map[string]AIRelation{}
	for relationName, raw := range definitionMap(defn, "relations") {
		if allowed != nil {
			if _, ok := allowed[relationName]; !ok {
				continue
			}
		}
		relation, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("关系定义 %s.%s 不是对象", name, relationName)
		}
		model, _ := relation["model"].(string)
		typ, _ := relation["type"].(string)
		out[relationName] = AIRelation{Model: model, Type: typ}
	}
	return out, nil
}

func (s *Store) aiComputes(name string, defn map[string]any, actx *Context) (map[string]AICompute, error) {
	readable, err := s.RbacReadableComputes(name, actx)
	if err != nil {
		return nil, err
	}
	allowed := optionalStringSet(readable)
	out := map[string]AICompute{}
	for computeName, raw := range definitionMap(defn, "computes") {
		if allowed != nil {
			if _, ok := allowed[computeName]; !ok {
				continue
			}
		}
		compute, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("计算列定义 %s.%s 不是对象", name, computeName)
		}
		entry := AICompute{}
		if agg, exists := compute["agg"]; exists && agg != nil {
			entry.Agg = agg
		}
		if typ, exists := compute["type"]; exists && typ != nil {
			entry.Type = typ
		}
		out[computeName] = entry
	}
	return out, nil
}

func aiFieldType(raw any) any {
	switch typed := raw.(type) {
	case string:
		return typed
	case map[string]any:
		return typed["type"]
	default:
		return nil
	}
}

func definitionMap(defn map[string]any, key string) map[string]any {
	object, _ := defn[key].(map[string]any)
	return object
}

func sortedMapKeys(object map[string]any) []string {
	keys := make([]string, 0, len(object))
	for key := range object {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func optionalStringSet(values []string) map[string]struct{} {
	if values == nil {
		return nil
	}
	set := make(map[string]struct{}, len(values))
	for _, value := range values {
		set[value] = struct{}{}
	}
	return set
}
