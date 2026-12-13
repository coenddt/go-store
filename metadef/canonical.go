// Package metadef implements append-only schema/workflow definition history
// and restores persisted definitions into a go-store host.
package metadef

import (
	"crypto/sha1" // #nosec G505 -- SHA-1 is the cross-store definition fingerprint contract.
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"unicode/utf16"
)

// MetaDefError identifies definition validation/history failures.
type MetaDefError struct{ Message string }

func (e *MetaDefError) Error() string { return e.Message }

func metaErrorf(format string, args ...any) error {
	return &MetaDefError{Message: fmt.Sprintf(format, args...)}
}

// StableStringify serializes pure JSON with sorted object keys and the family's
// canonical number format. It rejects non-JSON values instead of silently
// dropping callbacks, NaN channels or unsupported types.
func StableStringify(value any) (string, error) {
	var b strings.Builder
	if err := appendCanonical(&b, reflect.ValueOf(value)); err != nil {
		return "", err
	}
	return b.String(), nil
}

// Fingerprint returns the lowercase SHA-1 hex of StableStringify output.
func Fingerprint(value any) (string, error) {
	text, err := StableStringify(value)
	if err != nil {
		return "", err
	}
	sum := sha1.Sum([]byte(text)) // #nosec G401 -- compatibility hash, not a security primitive.
	return hex.EncodeToString(sum[:]), nil
}

// AssertSerializable rejects functions and other non-JSON values before any
// normalization can remove them.
func AssertSerializable(value any) error {
	_, err := StableStringify(value)
	return err
}

func appendCanonical(b *strings.Builder, value reflect.Value) error {
	if !value.IsValid() || (value.Kind() == reflect.Interface && value.IsNil()) {
		b.WriteString("null")
		return nil
	}
	value = indirectValue(value)
	switch value.Kind() {
	case reflect.Bool:
		b.WriteString(strconv.FormatBool(value.Bool()))
	case reflect.String:
		if value.Type() == reflect.TypeOf(json.Number("")) {
			number := value.String()
			parsed, err := strconv.ParseFloat(number, 64)
			if err != nil {
				// JavaScript JSON.parse("1e400") yields Infinity and
				// JSON.stringify canonicalizes it to null; underflow yields 0.
				var numErr *strconv.NumError
				if !errors.As(err, &numErr) || !errors.Is(numErr.Err, strconv.ErrRange) {
					return metaErrorf("metadef: 非法 JSON 数字 %q", number)
				}
			}
			writeCanonicalFloat(b, parsed, 64)
			return nil
		}
		appendJSString(b, value.String())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		b.WriteString(strconv.FormatInt(value.Int(), 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		b.WriteString(strconv.FormatUint(value.Uint(), 10))
	case reflect.Float32:
		writeCanonicalFloat(b, value.Float(), 32)
	case reflect.Float64:
		writeCanonicalFloat(b, value.Float(), 64)
	case reflect.Slice, reflect.Array:
		if value.Kind() == reflect.Slice && value.IsNil() {
			b.WriteString("null")
			return nil
		}
		b.WriteByte('[')
		for i := 0; i < value.Len(); i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			if err := appendCanonical(b, value.Index(i)); err != nil {
				return err
			}
		}
		b.WriteByte(']')
	case reflect.Map:
		if value.IsNil() {
			b.WriteString("null")
			return nil
		}
		if value.Type().Key().Kind() != reflect.String {
			return metaErrorf("metadef: 定义含非字符串 map 键（%s），不可持久化", value.Type().Key())
		}
		keys := value.MapKeys()
		sort.Slice(keys, func(i, j int) bool { return utf16Less(keys[i].String(), keys[j].String()) })
		b.WriteByte('{')
		for i, key := range keys {
			if i > 0 {
				b.WriteByte(',')
			}
			appendJSString(b, key.String())
			b.WriteByte(':')
			if err := appendCanonical(b, value.MapIndex(key)); err != nil {
				return fmt.Errorf("%s: %w", key.String(), err)
			}
		}
		b.WriteByte('}')
	default:
		return metaErrorf("metadef: 定义含不可持久化值（%s）；回调类定义禁止经控制面发布", value.Kind())
	}
	return nil
}

func appendJSString(b *strings.Builder, value string) {
	encoded, _ := json.Marshal(value)
	text := string(encoded)
	// encoding/json escapes HTML and U+2028/U+2029 by default; JavaScript
	// JSON.stringify leaves them literal (control characters still escaped).
	replacer := strings.NewReplacer(`\u003c`, "<", `\u003e`, ">", `\u0026`, "&", `\u2028`, "\u2028", `\u2029`, "\u2029")
	b.WriteString(replacer.Replace(text))
}

func utf16Less(left, right string) bool {
	lr, rr := utf16.Encode([]rune(left)), utf16.Encode([]rune(right))
	for i := 0; i < len(lr) && i < len(rr); i++ {
		if lr[i] != rr[i] {
			return lr[i] < rr[i]
		}
	}
	return len(lr) < len(rr)
}

func indirectValue(value reflect.Value) reflect.Value {
	for value.Kind() == reflect.Interface || value.Kind() == reflect.Pointer {
		if value.IsNil() {
			return reflect.ValueOf(nil)
		}
		value = value.Elem()
	}
	return value
}

func writeCanonicalFloat(b *strings.Builder, number float64, bits int) {
	if math.IsNaN(number) || math.IsInf(number, 0) {
		b.WriteString("null")
		return
	}
	if number == 0 {
		b.WriteByte('0')
		return
	}
	// Use shortest round-trip formatting, then apply the family's fixed/exp
	// thresholds and exponent layout.
	text := strconv.FormatFloat(number, 'g', -1, bits)
	if strings.Contains(text, "e") {
		parts := strings.SplitN(text, "e", 2)
		exponent, _ := strconv.Atoi(parts[1])
		if exponent >= -6 && exponent < 21 {
			text = strconv.FormatFloat(number, 'f', -1, 64)
		} else {
			text = parts[0] + "e" + strconv.Itoa(exponent)
		}
	} else if number == math.Trunc(number) && math.Abs(number) < 1e21 {
		text = strconv.FormatFloat(number, 'f', 0, 64)
	}
	b.WriteString(text)
}
