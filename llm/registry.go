// Package llm provides a concurrency-safe named client registry.
package llm

import (
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/coenddt/go-store/ask"
)

// Client is the ask-compatible completion function.
type Client = ask.Client

// Config aliases the OpenAI-compatible client configuration.
type Config = ask.LLMConfig

var (
	mu       sync.RWMutex
	registry = map[string]Client{}
)

// Register adds a uniquely named client. Duplicate names fail explicitly.
func Register(name string, client Client) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("registerLlm(name, client) 需要非空字符串注册名")
	}
	if client == nil {
		return fmt.Errorf("LLM 客户端必须符合 Client 协议")
	}
	mu.Lock()
	defer mu.Unlock()
	if _, exists := registry[name]; exists {
		return fmt.Errorf("LLM 客户端重复注册: %s", name)
	}
	registry[name] = client
	return nil
}

// Get returns a named client and never falls back to a default vendor.
func Get(name string) (Client, error) {
	mu.RLock()
	defer mu.RUnlock()
	client, ok := registry[name]
	if !ok {
		names := make([]string, 0, len(registry))
		for key := range registry {
			names = append(names, key)
		}
		sort.Strings(names)
		joined := "（无）"
		if len(names) > 0 {
			joined = strings.Join(names, ", ")
		}
		return nil, fmt.Errorf("LLM 客户端未注册: %s（已注册: %s）", name, joined)
	}
	return client, nil
}

// OpenAICompat constructs an OpenAI-compatible client without registering it.
func OpenAICompat(cfg Config) (Client, error) { return ask.OpenAICompat(cfg) }

// ResetForTest clears process registry. Production code should not call it.
func ResetForTest() {
	mu.Lock()
	registry = map[string]Client{}
	mu.Unlock()
}
