package gostore

import (
	"errors"
	"strings"
)

// StableStoreCode parses the cross-host ERR_* prefix contract shared with
// nodejs-store/src/errors.js and store-api/src/errors.js. A semantic segment
// after a second colon wins; otherwise the class's machine code is returned.
func StableStoreCode(text string) (string, bool) {
	prefixes := []struct {
		prefix string
		class  string
	}{
		{"ERR_PERMISSION:", "ERR_PERMISSION"},
		{"ERR_NO_CONTEXT:", "no_context"},
		{"ERR_TEXT2QUERY:", "ERR_TEXT2QUERY"},
		{"ERR_GQL_PARSE:", "GQL_PARSE"},
		{"ERR_NOT_FOUND:", "not_found"},
	}
	for _, item := range prefixes {
		if text == strings.TrimSuffix(item.prefix, ":") {
			return item.class, true
		}
		if !strings.HasPrefix(text, item.prefix) {
			continue
		}
		rest := strings.TrimPrefix(text, item.prefix)
		if index := strings.IndexByte(rest, ':'); index >= 0 && rest[:index] != "" {
			return rest[:index], true
		}
		return item.class, true
	}
	return "", false
}

// StoreErrorCode mirrors Node storeCode: stable prefixes in err.code and
// err.message take precedence, followed by the host code and error name.
func StoreErrorCode(err error) string {
	if err == nil {
		return "STORE_ERROR"
	}
	// Node reads only the outer err.code before err.message. Keep that order;
	// errors.As is used only afterwards for Go wrapper compatibility.
	if coded, ok := err.(interface{ ErrorCode() string }); ok {
		if code := coded.ErrorCode(); code != "" {
			if stable, ok := StableStoreCode(code); ok {
				return stable
			}
		}
	}
	if code, ok := StableStoreCode(err.Error()); ok {
		return code
	}
	var coded interface{ ErrorCode() string }
	if errors.As(err, &coded) && coded.ErrorCode() != "" {
		return coded.ErrorCode()
	}
	var named interface{ ErrorName() string }
	if errors.As(err, &named) && named.ErrorName() != "" {
		return named.ErrorName()
	}
	return "STORE_ERROR"
}
