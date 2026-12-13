// Package vector implements source-hash based embedding backfill and vector
// scan planning. Similarity scoring remains a core responsibility.
package vector

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"unicode/utf16"
)

const separator = "\x1e"

// HashText implements Node reindex.hashText: sorted field names, UTF-8 byte
// lengths, null/undefined as empty, newline-delimited records.
func HashText(sourceFields []string, doc map[string]any) string {
	fields := append([]string(nil), sourceFields...)
	sort.Slice(fields, func(i, j int) bool { return compareUTF16(fields[i], fields[j]) < 0 })
	parts := make([]string, 0, len(fields))
	for _, field := range fields {
		value := ""
		if raw, ok := doc[field]; ok && raw != nil {
			value = fmt.Sprint(raw)
		}
		parts = append(parts, fmt.Sprintf("%s:%d:%s", field, len([]byte(value)), value))
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "\n")))
	return hex.EncodeToString(sum[:])
}

// compareUTF16 matches JavaScript's default string sort: code-unit order,
// including surrogate-pair characters before U+E000.
func compareUTF16(a, b string) int {
	left, right := utf16.Encode([]rune(a)), utf16.Encode([]rune(b))
	for i := 0; i < len(left) && i < len(right); i++ {
		if left[i] < right[i] {
			return -1
		}
		if left[i] > right[i] {
			return 1
		}
	}
	switch {
	case len(left) < len(right):
		return -1
	case len(left) > len(right):
		return 1
	default:
		return 0
	}
}

func sourceText(fields []string, doc map[string]any) string {
	values := make([]string, len(fields))
	for i, field := range fields {
		if raw, ok := doc[field]; ok && raw != nil {
			values[i] = fmt.Sprint(raw)
		}
	}
	return strings.Join(values, separator)
}
