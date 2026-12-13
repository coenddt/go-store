// Package resource implements content-addressed file storage and resource
// metadata. Byte IO crosses Provider only; metadata uses the host store.
package resource

import (
	"context"

	gostore "github.com/coenddt/go-store"
)

// Provider is one byte-storage backend.
type Provider interface {
	Put(ctx context.Context, key string, data []byte, mime string) error
	Get(ctx context.Context, key string) ([]byte, error)
	Remove(ctx context.Context, key string) error
}

// ProviderSpec configures one backend.
type ProviderSpec struct {
	Kind     string         `json:"kind"`
	Options  map[string]any `json:"options,omitempty"`
	Priority int            `json:"priority,omitempty"`
}

// Host is the CRUD surface used for the three resource metadata schemas.
type Host interface {
	Query(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) ([]map[string]any, error)
	QueryOne(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) (map[string]any, error)
	Insert(ctx context.Context, schema string, data map[string]any, actx *gostore.Context) (map[string]any, error)
	Update(ctx context.Context, schema string, condition, data map[string]any, actx *gostore.Context) (map[string]any, error)
	Remove(ctx context.Context, schema string, condition map[string]any, actx *gostore.Context) (map[string]any, error)
	Register(defn map[string]any) error
	EnsureTables(defn map[string]any) error
}

// Feedback receives degraded/failed-copy events. Implementations must not
// silently discard them; the default logger writes through log.Printf.
type Feedback func(Event)

// Event is a structured resource degradation report.
type Event struct {
	Code       string `json:"code"`
	Type       string `json:"type"`
	Layer      string `json:"layer,omitempty"`
	Backend    string `json:"backend,omitempty"`
	ResourceID string `json:"resourceId,omitempty"`
	Message    string `json:"message"`
	Err        string `json:"err,omitempty"`
}

// Signer optionally supplies signed URL query parameters.
type Signer func(ctx context.Context, reference string, opts URLOptions) (map[string]any, error)

// Config controls table names, physical field mapping, providers and URL.
type Config struct {
	Schema    SchemaNames
	Fields    FieldMap
	Providers []ProviderSpec
	URL       map[string]any
	Sign      Signer
	Feedback  Feedback
}

// SchemaNames selects the three metadata models.
type SchemaNames struct {
	Resource string
	Location string
	Binding  string
}

// FieldMap maps logical roles to physical fields. Empty optional roles skip
// that column; required roles are validated by ParseConfig.
type FieldMap struct {
	Resource ResourceFields
	Location LocationFields
	Binding  BindingFields
}

// ResourceFields maps Resource columns.
type ResourceFields struct {
	SHA1, FileName, MIME, Size, Kind string
}

// LocationFields maps ResourceLocation columns.
type LocationFields struct {
	ResourceID, Backend, Key, Status, Priority string
}

// BindingFields maps ResourceBinding columns.
type BindingFields struct {
	ResourceID, BusinessTable, BusinessID, UserID string
}

// PutInput is an upload request.
type PutInput struct {
	Bytes    []byte
	FileName string
	MIME     string
	Kind     string
	Pool     string
	Bind     *Binding
}

// Binding associates a resource with a business record.
type Binding struct {
	BusinessTable string
	BusinessID    any
	UserID        any
}

// Location describes one provider copy after Put.
type Location struct {
	ResourceID string `json:"resourceId"`
	Backend    string `json:"backend"`
	Key        string `json:"key"`
	Status     string `json:"status"`
	Priority   int    `json:"priority"`
}

// PutResult is returned after fan-out and metadata persistence.
type PutResult struct {
	ResourceID string     `json:"resourceId"`
	SHA1       string     `json:"sha1"`
	Locations  []Location `json:"locations"`
}

// OpenOptions controls copy selection.
type OpenOptions struct {
	Pool  string
	Order []string
}

// OpenedResource is the host-neutral metadata shape consumed by bootstrap.
type OpenedResource struct {
	Bytes    []byte
	Mime     string
	FileName string
}

// Opened is a successfully read resource and its metadata.
type Opened struct {
	Bytes      []byte
	ResourceID string
	Backend    string
	Key        string
	FileName   any
	MIME       any
}

// RemoveOptions selects the provider pool.
type RemoveOptions struct{ Pool string }

// RemoveResult lists backends whose bytes were removed.
type RemoveResult struct {
	Removed []string `json:"removed"`
}

// URLOptions carries URL variable overrides and pool selection.
type URLOptions struct {
	Pool string
	Vars map[string]any
}
