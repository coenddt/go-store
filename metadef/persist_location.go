package metadef

// corePersistedDefn mirrors nodejs-store schema/mirror._toCoreDefn: database
// and schema are registration Location, not persisted core definition keys.
// The input map and its nested values are never mutated.
func corePersistedDefn(defn map[string]any) map[string]any {
	out := make(map[string]any, len(defn))
	for key, value := range defn {
		if key == "database" || key == "schema" {
			continue
		}
		out[key] = value
	}
	return out
}
