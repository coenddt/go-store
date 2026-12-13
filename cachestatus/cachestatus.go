// Package cachestatus resolves the x-cache annotation only. It deliberately
// does not implement a data cache; BYPASS is truthful when no provider exists.
package cachestatus

import (
	"context"
	"log"
	"sync"
)

// Status is one of HIT/MISS/BYPASS.
type Status string

const (
	HIT    Status = "HIT"
	MISS   Status = "MISS"
	BYPASS Status = "BYPASS"
)

// Provider returns the cache status for one request. Errors and unknown values
// degrade to BYPASS with a structured feedback event, never a fabricated HIT.
type Provider func(ctx context.Context) (Status, error)

// Event is emitted on provider failure or invalid status.
type Event struct {
	Code    string `json:"code"`
	Type    string `json:"type"`
	Layer   string `json:"layer"`
	Message string `json:"message"`
	Hint    string `json:"hint"`
}

// Feedback receives degradation events. Default logs them.
var Feedback = func(event Event) {
	log.Printf("cache status feedback code=%s message=%s", event.Code, event.Message)
}

var (
	providerMu     sync.RWMutex
	globalProvider Provider
)

// SetCacheStatus installs the process-wide provider. Nil restores the truthful
// default BYPASS. This mirrors Node cache.setCacheStatus.
func SetCacheStatus(provider Provider) {
	providerMu.Lock()
	globalProvider = provider
	providerMu.Unlock()
}

// CacheStatus resolves the process-wide provider for one request.
func CacheStatus(ctx context.Context) Status {
	providerMu.RLock()
	provider := globalProvider
	providerMu.RUnlock()
	status, _ := Resolve(ctx, provider)
	return status
}

// Resolve validates provider output and reports whether it fell back.
func Resolve(ctx context.Context, provider Provider) (Status, *Event) {
	if provider == nil {
		return BYPASS, nil
	}
	status, err := provider(ctx)
	if err != nil {
		event := &Event{
			Code: "cacheStatusFailed", Type: "cache_status_failed", Layer: "host",
			Message: "缓存状态 provider 抛错: " + err.Error(),
			Hint:    "检查注入的 provider；异常时回落 BYPASS",
		}
		emit(*event)
		return BYPASS, event
	}
	if status != HIT && status != MISS && status != BYPASS {
		event := &Event{
			Code: "cacheStatusInvalid", Type: "cache_status_invalid", Layer: "host",
			Message: "缓存状态取值非法: " + string(status) + "（值域 HIT|MISS|BYPASS）",
			Hint:    "provider 返回值必须为 HIT/MISS/BYPASS 之一；非法值回落 BYPASS",
		}
		emit(*event)
		return BYPASS, event
	}
	return status, nil
}

// SetFeedback replaces the structured event sink. Nil disables the default
// log only when a composition layer deliberately installs another sink.
func SetFeedback(sink func(Event)) {
	Feedback = sink
}

func emit(event Event) {
	if Feedback != nil {
		Feedback(event)
	}
}
