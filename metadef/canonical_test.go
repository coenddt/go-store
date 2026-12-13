package metadef

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

type parityCase struct {
	JSON      string `json:"json"`
	Canonical string `json:"canonical"`
	SHA1      string `json:"sha1"`
}

func TestStableStringifyParityFixture(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate test file")
	}
	path := filepath.Join(filepath.Dir(file), "..", "..", "nodejs-store", "tests", "fixtures", "stable-stringify-parity.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read shared parity fixture: %v", err)
	}
	var fixture struct {
		Cases []parityCase `json:"cases"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if len(fixture.Cases) != 25 {
		t.Fatalf("parity case count = %d, want 25", len(fixture.Cases))
	}
	for i, tc := range fixture.Cases {
		t.Run(tc.SHA1, func(t *testing.T) {
			// Decode with float64 deliberately: JavaScript Number rounds large
			// integers before canonicalization (see 9007199254740993 case).
			var value any
			if tc.JSON == "1e400" {
				value = math.Inf(1) // JS JSON.parse yields Infinity and stringify -> null.
			} else if err := json.Unmarshal([]byte(tc.JSON), &value); err != nil {
				t.Fatalf("invalid fixture JSON: %v", err)
			}
			got, err := StableStringify(value)
			if err != nil {
				t.Fatalf("stringify: %v", err)
			}
			if got != tc.Canonical {
				t.Fatalf("case %d canonical:\n got %s\nwant %s", i, got, tc.Canonical)
			}
			sum, err := Fingerprint(value)
			if err != nil {
				t.Fatal(err)
			}
			if sum != tc.SHA1 {
				t.Fatalf("case %d sha1 = %s, want %s", i, sum, tc.SHA1)
			}
		})
	}
}

func TestStableStringifyJSONNumberMatchesFloat64(t *testing.T) {
	for _, raw := range []string{"1", "1.0", "1e0", "9007199254740993"} {
		number := json.Number(raw)
		got, err := StableStringify(map[string]any{"n": number})
		if err != nil {
			t.Fatalf("%s: %v", raw, err)
		}
		var decoded any
		if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
			t.Fatal(err)
		}
		want, err := StableStringify(map[string]any{"n": decoded})
		if err != nil || got != want {
			t.Fatalf("%s: got %s want %s err=%v", raw, got, want, err)
		}
	}
}

func TestStableStringifyJSONNumberOverflowBecomesNull(t *testing.T) {
	got, err := StableStringify(map[string]any{"n": json.Number("1e400")})
	if err != nil {
		t.Fatal(err)
	}
	if got != `{"n":null}` {
		t.Fatalf("overflow number canonical = %s, want null", got)
	}
}

func TestStableStringifyRejectsCallbacksAndNonStringKeys(t *testing.T) {
	if _, err := StableStringify(map[string]any{"fn": func() {}}); err == nil {
		t.Fatal("function must be rejected before persistence")
	}
	if _, err := StableStringify(map[int]any{1: "x"}); err == nil {
		t.Fatal("non-string map key must be rejected")
	}
	if _, err := StableStringify(make(chan int)); err == nil {
		t.Fatal("channel must be rejected")
	}
}

func TestStableStringifyUnicodeOrderAndHTMLEscaping(t *testing.T) {
	value := map[string]any{"\uE000": 1, "😀": 2, "é": 3, "html": "<>&\u2028\u2029"}
	got, err := StableStringify(value)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"html":"<>&` + "\u2028\u2029" + `","é":3,"😀":2,"` + "\uE000" + `":1}`
	if got != want {
		t.Fatalf("canonical:\n got %q\nwant %q", got, want)
	}
}

func TestDefIDUsesUnitSeparator(t *testing.T) {
	got := DefID("t", "e", "User", 3)
	want := "t\x1fe\x1fUser\x1f3"
	if got != want {
		t.Fatalf("DefID = %q, want %q", got, want)
	}
}
