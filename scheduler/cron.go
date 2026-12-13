// Package scheduler implements the five-field cron matching and minute loop.
package scheduler

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

var cronRanges = [5][2]int{{0, 59}, {0, 23}, {1, 31}, {1, 12}, {0, 7}}

// Schedule is a parsed cron expression. DOM/Dow preserve whether each field was
// exactly '*' for Vixie OR semantics.
type Schedule struct {
	Sets   [5]map[int]struct{}
	AnyDOM bool
	AnyDOW bool
}

func cronError(format string, args ...any) error {
	return fmt.Errorf("ERR_CRON:"+format, args...)
}

// ParseCron parses minute hour day month weekday expressions. Lists, ranges,
// steps and weekday 7-as-Sunday match the Node/Python implementation.
func ParseCron(expr string) (Schedule, error) {
	fields := strings.Fields(strings.TrimSpace(expr))
	if len(fields) != 5 {
		return Schedule{}, cronError("必须为 5 段（分 时 日 月 周）：「%s」", expr)
	}
	schedule := Schedule{AnyDOM: fields[2] != "*", AnyDOW: fields[4] != "*"}
	for i, field := range fields {
		values, err := parseField(field, i)
		if err != nil {
			return Schedule{}, err
		}
		schedule.Sets[i] = values
	}
	return schedule, nil
}

func parseField(spec string, index int) (map[int]struct{}, error) {
	result := map[int]struct{}{}
	min, max := cronRanges[index][0], cronRanges[index][1]
	for _, part := range strings.Split(spec, ",") {
		if part == "" {
			return nil, cronError("第 %d 段存在空项：「%s」", index+1, spec)
		}
		slash := strings.Split(part, "/")
		if len(slash) > 2 {
			return nil, cronError("步长段非法：「%s」", part)
		}
		step := 1
		if len(slash) == 2 {
			value, err := strconv.Atoi(slash[1])
			if err != nil || value < 1 || slash[1] != strconv.Itoa(value) {
				return nil, cronError("步长非法：「%s」", part)
			}
			step = value
		}
		lo, hi, err := parseBase(slash[0], len(slash) == 2, part, min, max)
		if err != nil {
			return nil, err
		}
		if lo < min || hi > max {
			return nil, cronError("超出范围（%d-%d）：「%s」", min, max, part)
		}
		for value := lo; value <= hi; value += step {
			key := value
			if index == 4 && value == 7 {
				key = 0
			}
			result[key] = struct{}{}
		}
	}
	return result, nil
}

func parseBase(base string, hasStep bool, part string, min, max int) (int, int, error) {
	if base == "*" {
		return min, max, nil
	}
	if strings.Contains(base, "-") {
		bounds := strings.Split(base, "-")
		if len(bounds) != 2 || !digits(bounds[0]) || !digits(bounds[1]) {
			return 0, 0, cronError("范围非法：「%s」", part)
		}
		lo, _ := strconv.Atoi(bounds[0])
		hi, _ := strconv.Atoi(bounds[1])
		if lo > hi {
			return 0, 0, cronError("范围起点大于终点：「%s」", part)
		}
		return lo, hi, nil
	}
	if !digits(base) {
		return 0, 0, cronError("非法字符：「%s」", part)
	}
	lo, _ := strconv.Atoi(base)
	hi := lo
	if hasStep {
		hi = max
	}
	return lo, hi, nil
}

func digits(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// CronMatches parses expr on every call, matching the Node public contract.
func CronMatches(expr string, at time.Time) (bool, error) {
	schedule, err := ParseCron(expr)
	if err != nil {
		return false, err
	}
	return schedule.Matches(at), nil
}

// Matches reports whether local-time components match the schedule.
func (s Schedule) Matches(at time.Time) bool {
	if !containsValue(s.Sets[0], at.Minute()) || !containsValue(s.Sets[1], at.Hour()) ||
		!containsValue(s.Sets[3], int(at.Month())) {
		return false
	}
	domOK := containsValue(s.Sets[2], at.Day())
	dowOK := containsValue(s.Sets[4], int(at.Weekday()))
	if s.AnyDOM && s.AnyDOW {
		return domOK || dowOK
	}
	return domOK && dowOK
}

func containsValue(values map[int]struct{}, target int) bool {
	_, ok := values[target]
	return ok
}
