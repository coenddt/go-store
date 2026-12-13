package gostore

import (
	"context"
	"errors"
	"strings"
)

// ProfileViolation marks a core text2query/profile guard rejection.
type ProfileViolation struct {
	Profile string
	Feature string
	Message string
	Cause   error
}

func (e *ProfileViolation) Error() string { return e.Message }
func (e *ProfileViolation) Unwrap() error { return e.Cause }

// AsProfileViolation exposes a typed profile error when err carries the
// stable ERR_TEXT2QUERY prefix. The prefix is removed from Message, matching
// Node/Python; the original cause remains available through errors.Unwrap.
func AsProfileViolation(err error) (*ProfileViolation, bool) {
	var violation *ProfileViolation
	if errors.As(err, &violation) {
		return violation, true
	}
	if err == nil {
		return nil, false
	}
	message := err.Error()
	const prefix = "ERR_TEXT2QUERY:"
	if !strings.HasPrefix(message, prefix) {
		return nil, false
	}
	message = strings.TrimPrefix(message, prefix)
	feature := ""
	if open := strings.Index(message, "["); open >= 0 {
		if close := strings.Index(message[open+1:], "]"); close > 0 {
			feature = message[open+1 : open+1+close]
		}
	}
	return &ProfileViolation{Profile: "text2query", Feature: feature, Message: message, Cause: err}, true
}

// ProfileEvent is the host/core feedback shape shared with Node/Python.
type ProfileEvent struct {
	Code    string `json:"code"`
	Type    string `json:"type"`
	Layer   string `json:"layer"`
	Profile string `json:"profile"`
	Feature string `json:"feature"`
	Message string `json:"message"`
	Hint    string `json:"hint"`
}

func (s *Store) normalizeProfileError(ctx context.Context, err error) error {
	violation, ok := AsProfileViolation(err)
	if !ok {
		return err
	}
	if event, ok := ProfileEventFrom(violation, "core"); ok {
		s.emitStructured(ctx, event)
		if s.ProfileFeedback != nil {
			s.ProfileFeedback(event)
		}
	}
	return violation
}

// ProfileEventFrom converts a profile rejection to the shared event shape.
func ProfileEventFrom(err error, layer string) (ProfileEvent, bool) {
	violation, ok := AsProfileViolation(err)
	if !ok {
		return ProfileEvent{}, false
	}
	return ProfileEvent{
		Code: "profileBlocked", Type: "profile_blocked", Layer: layer,
		Profile: violation.Profile, Feature: violation.Feature,
		Message: violation.Message,
		Hint:    "检查 text2query 档位限制与生成的 GQL；不要绕过守卫或降级为任意查询",
	}, true
}
