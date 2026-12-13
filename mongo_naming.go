package gostore

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// MongoNamingSnapshot is the schema information needed to translate a logical
// command to MongoDB physical names and map returned documents back.
type MongoNamingSnapshot struct {
	Name       string
	Collection string
	Fields     []string
	Computes   []string
	Relations  map[string]string
}

// MongoNaming accepts either the logical schema name or logical collection.
// Relation targets use model names, while command collections use collection.
func (s *Store) MongoNaming(identifier string) (MongoNamingSnapshot, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	def, ok := s.definitions[identifier]
	name := identifier
	if !ok {
		names := make([]string, 0, len(s.definitions))
		for candidate := range s.definitions {
			names = append(names, candidate)
		}
		sort.Strings(names)
		for _, candidate := range names {
			collection, _ := s.definitions[candidate]["collection"].(string)
			if collection == "" {
				collection = candidate
			}
			if collection == identifier {
				name, def = candidate, s.definitions[candidate]
				ok = true
				break
			}
		}
	}
	if !ok {
		return MongoNamingSnapshot{}, false
	}
	collection, _ := def["collection"].(string)
	if collection == "" {
		collection = name
	}
	snapshot := MongoNamingSnapshot{Name: name, Collection: collection, Relations: map[string]string{}}
	if fields, ok := def["fields"].(map[string]any); ok {
		for field := range fields {
			snapshot.Fields = append(snapshot.Fields, field)
		}
	}
	if computes, ok := def["computes"].(map[string]any); ok {
		for field := range computes {
			snapshot.Computes = append(snapshot.Computes, field)
		}
	}
	if relations, ok := def["relations"].(map[string]any); ok {
		for relation, raw := range relations {
			if rel, ok := raw.(map[string]any); ok {
				model, _ := rel["model"].(string)
				snapshot.Relations[relation] = model
			}
		}
	}
	return snapshot, true
}

func mongoReserved(name string) bool {
	return name == "_id" || name == "_score" || strings.HasPrefix(name, "__") || strings.HasPrefix(name, "^__")
}

func mongoPhysical(name string) (string, error) {
	if name == "" || mongoReserved(name) {
		return name, nil
	}
	return PhysicalName("mongodb", name)
}

func mongoKey(key string, relations map[string]string) (string, error) {
	if key == "" || strings.HasPrefix(key, "$") || mongoReserved(key) {
		return key, nil
	}
	if _, ok := relations[key]; ok {
		return key, nil
	}
	parts := strings.Split(key, ".")
	for i, part := range parts {
		if _, ok := relations[part]; ok || mongoReserved(part) {
			continue
		}
		physical, err := mongoPhysical(part)
		if err != nil {
			return "", err
		}
		parts[i] = physical
	}
	return strings.Join(parts, "."), nil
}

// ToMongoCommand translates data identifiers only. database/source/options and
// variable names remain untouched, matching nodejs-store/src/naming.js.
func (s *Store) ToMongoCommand(raw json.RawMessage) (map[string]any, error) {
	var cmd map[string]any
	if err := json.Unmarshal(raw, &cmd); err != nil {
		return nil, err
	}
	collection, _ := cmd["collection"].(string)
	info, known := s.MongoNaming(collection)
	relations := map[string]string{}
	if known {
		relations = info.Relations
	}
	if pipeline, ok := cmd["pipeline"]; ok {
		collectMongoLookupAliases(pipeline, relations)
	}
	if known {
		physical, err := mongoPhysical(info.Collection)
		if err != nil {
			return nil, err
		}
		cmd["collection"] = physical
	}
	for _, key := range []string{"filter", "projection", "update", "doc", "docs"} {
		if value, ok := cmd[key]; ok && value != nil {
			translated, err := walkMongoValue(value, relations, false)
			if err != nil {
				return nil, fmt.Errorf("translate %s: %w", key, err)
			}
			cmd[key] = translated
		}
	}
	if pipeline, ok := cmd["pipeline"]; ok && pipeline != nil {
		translated, err := walkMongoValue(pipeline, relations, true)
		if err != nil {
			return nil, err
		}
		cmd["pipeline"] = translated
	}
	return cmd, nil
}

// FromMongoResult maps physical keys back using registered schema tables only.
func (s *Store) FromMongoResult(collection string, value any) any {
	info, ok := s.MongoNaming(collection)
	if !ok {
		return value
	}
	return mapMongoDoc(value, info, s.mongoInverse(info), s)
}

func mapMongoDoc(value any, info MongoNamingSnapshot, inverse map[string]string, store *Store) any {
	switch node := value.(type) {
	case []any:
		out := make([]any, len(node))
		for i, item := range node {
			out[i] = mapMongoDoc(item, info, inverse, store)
		}
		return out
	case []map[string]any:
		out := make([]any, len(node))
		for i, item := range node {
			out[i] = mapMongoDoc(item, info, inverse, store)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(node))
		for key, child := range node {
			if targetName, ok := info.Relations[key]; ok {
				if target, found := store.MongoNaming(targetName); found {
					out[key] = mapMongoDoc(child, target, store.mongoInverse(target), store)
					continue
				}
			}
			logical, ok := inverse[key]
			if !ok {
				logical = key
			}
			out[logical] = child
		}
		return out
	default:
		return value
	}
}

func (s *Store) mongoInverse(info MongoNamingSnapshot) map[string]string {
	inverse := map[string]string{"_id": "_id", "createdAt": "createdAt", "updatedAt": "updatedAt"}
	for _, field := range append(append([]string{}, info.Fields...), info.Computes...) {
		if physical, err := mongoPhysical(field); err == nil {
			inverse[physical] = field
		}
	}
	return inverse
}
