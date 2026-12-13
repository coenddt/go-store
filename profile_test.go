package gostore

import (
	"errors"
	"strings"
	"testing"
)

func TestProfileViolationStablePrefixAndEventKeys(t *testing.T) {
	cause := errors.New("ERR_TEXT2QUERY:深度超限 [关系嵌套深度]（功能收缩）")
	violation, ok := AsProfileViolation(cause)
	if !ok || strings.HasPrefix(violation.Error(), "ERR_TEXT2QUERY:") || !strings.Contains(violation.Error(), "深度超限") {
		t.Fatalf("violation=%+v ok=%v", violation, ok)
	}
	event, ok := ProfileEventFrom(cause, "core")
	if !ok || event.Code != "profileBlocked" || event.Type != "profile_blocked" || event.Layer != "core" || event.Profile != "text2query" {
		t.Fatalf("event=%+v", event)
	}
	if _, ok := ProfileEventFrom(errors.New("ordinary"), "core"); ok {
		t.Fatal("ordinary errors must not be labeled profileBlocked")
	}
}
