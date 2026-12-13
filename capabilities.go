package gostore

import (
	"context"
	"fmt"
)

// VectorCapability is core's fixed capability matrix.
type VectorCapability struct {
	Supported bool     `json:"supported"`
	Native    bool     `json:"native"`
	Backend   string   `json:"backend"`
	Metrics   []string `json:"metrics"`
	MaxDim    int      `json:"maxDim"`
}

// Capabilities reports per-source vector support after environment probing.
type Capabilities struct {
	Source string           `json:"source"`
	Vector VectorCapability `json:"vector"`
}

// CapabilityFeedback reports failed/unknown environment probes.
type CapabilityFeedback func(event CapabilityEvent)

// CapabilityEvent follows nodejs-store capability event names.
type CapabilityEvent struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Layer   string `json:"layer"`
	Backend string `json:"backend,omitempty"`
	Source  string `json:"source"`
	Message string `json:"message"`
	Hint    string `json:"hint"`
}

func (s *Store) vectorCapability(backend string, nativeReady, atlasIndex bool) (VectorCapability, error) {
	backendP, err := rawCFor(backend)
	if err != nil {
		return VectorCapability{}, err
	}
	defer freeCArg(backendP)
	var out VectorCapability
	err = callFFIInto(rcoreVectorCapability(backendP, boolInt(nativeReady), boolInt(atlasIndex)), &out)
	return out, err
}

// Capabilities probes pgvector through raw SQL and detects Atlas declarations
// from registered index options. Probe failure is reported and returns false,
// never a guessed native-ready result.
func (s *Store) Capabilities(ctx context.Context, source string) (*Capabilities, error) {
	if source == "" {
		source = DefaultSource
	}
	resolved, ok := s.source(source)
	if !ok {
		if source == DefaultSource && s.db != nil {
			sqlSource, err := NewSQLSource(s, s.backend, s.db)
			if err != nil {
				return nil, err
			}
			resolved = sqlSource
			ok = true
		}
	}
	if !ok {
		s.emitCapability(ctx, CapabilityEvent{
			Type: "capability_unknown_source", Code: "capabilityUnknownSource", Layer: "host", Source: source,
			Message: fmt.Sprintf("能力探测请求的数据源 %s 未配置", source),
			Hint:    "先注册该数据源，或改用已配置的 source",
		})
		vector, err := s.vectorCapability("unknown", false, false)
		return &Capabilities{Source: source, Vector: vector}, err
	}
	backend := ""
	if kinded, ok := resolved.(KindedSource); ok {
		backend = kinded.Kind()
	}
	if backend == "mongo" {
		backend = "mongodb"
	}
	nativeReady := false
	if backend == "postgres" {
		result, err := s.ExecuteRawOn(ctx, source, "SELECT 1 AS present FROM pg_extension WHERE extname = 'vector'", nil, boolPointer(false))
		if err != nil {
			s.emitCapability(ctx, CapabilityEvent{
				Type: "capability_probe_failed", Code: "capabilityProbeFailed", Layer: "host",
				Backend: "postgres", Source: source,
				Message: fmt.Sprintf("探测 pgvector 扩展失败：%v", err),
				Hint:    "检查数据源连接权限；探测失败按未安装处理，不猜、不放行",
			})
		} else {
			nativeReady = len(result.Rows) > 0
		}
	}
	atlasIndex := false
	if backend == "mongodb" {
		s.mu.RLock()
		for _, defn := range s.definitions {
			if definitionSource(defn) != source { // includes archive mirrors, matching schema.list()
				continue
			}
			for _, index := range definitionIndexes(defn) {
				options, _ := index["options"].(map[string]any)
				if name, ok := options["indexName"].(string); ok && name != "" {
					atlasIndex = true
					break
				}
			}
		}
		s.mu.RUnlock()
	}
	vector, err := s.vectorCapability(backend, nativeReady, atlasIndex)
	if err != nil {
		return nil, err
	}
	return &Capabilities{Source: source, Vector: vector}, nil
}

func boolPointer(value bool) *bool { return &value }

func (s *Store) emitCapability(ctx context.Context, event CapabilityEvent) {
	s.emitStructured(ctx, event)
	if s.CapabilityFeedback != nil {
		s.CapabilityFeedback(event)
	}
}
