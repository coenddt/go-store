package scheduler

import (
	"encoding/json"
	"os"
	"testing"
	"time"
)

type cronFixture struct {
	Cron string `json:"cron"`
	At   struct {
		Y  int `json:"y"`
		MO int `json:"mo"`
		D  int `json:"d"`
		H  int `json:"h"`
		MI int `json:"mi"`
	} `json:"at"`
	Expect bool `json:"expect"`
}

func TestCronSharedFixtures(t *testing.T) {
	raw, err := os.ReadFile("../../rust-store/fixtures/triggers/cases.json")
	if err != nil {
		t.Skipf("[环境依赖] cron fixture unavailable: %v", err)
	}
	var fixture struct {
		Cases []cronFixture `json:"cronCases"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	if len(fixture.Cases) == 0 {
		t.Fatal("no cron cases")
	}
	for _, tc := range fixture.Cases {
		at := time.Date(tc.At.Y, time.Month(tc.At.MO), tc.At.D, tc.At.H, tc.At.MI, 0, 0, time.Local)
		got, err := CronMatches(tc.Cron, at)
		if err != nil || got != tc.Expect {
			t.Fatalf("%s @ %+v: got=%v err=%v want=%v", tc.Cron, tc.At, got, err, tc.Expect)
		}
	}
}

func TestCronInvalidExpressions(t *testing.T) {
	for _, expr := range []string{"* * * *", "a * * * *", "99 * * * *", "0 0 * * 8", "5-1 * * * *", "*/0 * * * *", "1/2/3 * * * *"} {
		if _, err := ParseCron(expr); err == nil {
			t.Fatalf("%q must fail", expr)
		}
	}
}

func TestCronDOMAndDOWUseVixieOr(t *testing.T) {
	// 2026-01-05 is Monday and not day 1; both restricted => DOM OR DOW.
	at := time.Date(2026, 1, 5, 0, 0, 0, 0, time.Local)
	got, err := CronMatches("0 0 1 * 1", at)
	if err != nil || !got {
		t.Fatalf("DOM/DOW OR: got=%v err=%v", got, err)
	}
}
