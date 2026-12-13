package resource

import (
	"fmt"
	"log"

	gostore "github.com/coenddt/go-store"
)

// DefaultSchemaNames returns canonical model names.
func DefaultSchemaNames() SchemaNames {
	return SchemaNames{Resource: "Resource", Location: "ResourceLocation", Binding: "ResourceBinding"}
}

// DefaultFields returns canonical physical field mappings.
func DefaultFields() FieldMap {
	return FieldMap{
		Resource: ResourceFields{SHA1: "sha1", FileName: "fileName", MIME: "mime", Size: "size", Kind: "kind"},
		Location: LocationFields{ResourceID: "resourceId", Backend: "backend", Key: "key", Status: "status", Priority: "priority"},
		Binding:  BindingFields{ResourceID: "resourceId", BusinessTable: "businessTable", BusinessID: "businessId", UserID: "userId"},
	}
}

// NormalizeConfig applies defaults and validates required mappings.
func NormalizeConfig(cfg Config) (Config, error) {
	defaults := DefaultSchemaNames()
	if cfg.Schema.Resource == "" {
		cfg.Schema.Resource = defaults.Resource
	}
	if cfg.Schema.Location == "" {
		cfg.Schema.Location = defaults.Location
	}
	if cfg.Schema.Binding == "" {
		cfg.Schema.Binding = defaults.Binding
	}
	fields := DefaultFields()
	mergeResourceFields(&cfg.Fields.Resource, fields.Resource)
	mergeLocationFields(&cfg.Fields.Location, fields.Location)
	mergeBindingFields(&cfg.Fields.Binding, fields.Binding)
	if cfg.Fields.Resource.SHA1 == "" || cfg.Fields.Location.ResourceID == "" ||
		cfg.Fields.Location.Backend == "" || cfg.Fields.Location.Key == "" ||
		cfg.Fields.Binding.ResourceID == "" || cfg.Fields.Binding.BusinessTable == "" ||
		cfg.Fields.Binding.BusinessID == "" {
		return Config{}, fmt.Errorf("configureResource: 必填字段映射不得为空")
	}
	if cfg.Feedback == nil {
		cfg.Feedback = func(event Event) {
			log.Printf("resource feedback code=%s backend=%s id=%s message=%s err=%s",
				event.Code, event.Backend, event.ResourceID, event.Message, event.Err)
		}
	}
	return cfg, nil
}

func mergeResourceFields(target *ResourceFields, fallback ResourceFields) {
	if target.SHA1 == "" {
		target.SHA1 = fallback.SHA1
	}
	if target.FileName == "" {
		target.FileName = fallback.FileName
	}
	if target.MIME == "" {
		target.MIME = fallback.MIME
	}
	if target.Size == "" {
		target.Size = fallback.Size
	}
	if target.Kind == "" {
		target.Kind = fallback.Kind
	}
}

func mergeLocationFields(target *LocationFields, fallback LocationFields) {
	if target.ResourceID == "" {
		target.ResourceID = fallback.ResourceID
	}
	if target.Backend == "" {
		target.Backend = fallback.Backend
	}
	if target.Key == "" {
		target.Key = fallback.Key
	}
	if target.Status == "" {
		target.Status = fallback.Status
	}
	if target.Priority == "" {
		target.Priority = fallback.Priority
	}
}

func mergeBindingFields(target *BindingFields, fallback BindingFields) {
	if target.ResourceID == "" {
		target.ResourceID = fallback.ResourceID
	}
	if target.BusinessTable == "" {
		target.BusinessTable = fallback.BusinessTable
	}
	if target.BusinessID == "" {
		target.BusinessID = fallback.BusinessID
	}
	if target.UserID == "" {
		target.UserID = fallback.UserID
	}
}

// Factory constructs a provider from a validated spec.
type Factory func(spec ProviderSpec) (Provider, error)

// Service holds a provider pool and metadata configuration.
type Service struct {
	host      Host
	cfg       Config
	providers map[string]Provider
	priority  map[string]int
	context   *gostore.Context
}

// New builds a resource service and instantiates all providers through factory.
// Unsupported kinds fail explicitly; no silent in-memory substitute is used.
func New(host Host, cfg Config, factory Factory) (*Service, error) {
	if host == nil {
		return nil, fmt.Errorf("resource: host 必填")
	}
	normalized, err := NormalizeConfig(cfg)
	if err != nil {
		return nil, err
	}
	if factory == nil {
		factory = DefaultFactory
	}
	svc := &Service{host: host, cfg: normalized, providers: map[string]Provider{}, priority: map[string]int{}}
	for i, spec := range normalized.Providers {
		if spec.Kind == "" {
			return nil, fmt.Errorf("resource: providers[%d].kind 必填", i)
		}
		if _, exists := svc.providers[spec.Kind]; exists {
			return nil, fmt.Errorf("resource: provider kind %q 重复（同池须唯一）", spec.Kind)
		}
		provider, err := factory(spec)
		if err != nil {
			return nil, fmt.Errorf("resource: 创建 provider %s: %w", spec.Kind, err)
		}
		if provider == nil {
			return nil, fmt.Errorf("resource: provider factory 返回空实现 %q", spec.Kind)
		}
		svc.providers[spec.Kind] = provider
		if spec.Priority == 0 {
			svc.priority[spec.Kind] = i
		} else {
			svc.priority[spec.Kind] = spec.Priority
		}
	}
	return svc, nil
}

func (s *Service) emit(event Event) { s.cfg.Feedback(event) }

func internalContext() *gostore.Context { return &gostore.Context{Internal: true} }

// WithContext sets the identity used for metadata CRUD. Nil restores the
// internal system context (used by bootstrap/control-plane operations).
func (s *Service) WithContext(ctx *gostore.Context) *Service {
	s.context = ctx
	return s
}

func (s *Service) actx() *gostore.Context {
	if s.context != nil {
		return s.context
	}
	return internalContext()
}
