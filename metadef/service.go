package metadef

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"sync"

	gostore "github.com/coenddt/go-store"
	"strings"
)

// Row is one append-only definition version.
type Row struct {
	ID        string         `json:"_id,omitempty"`
	Tenant    string         `json:"tenant"`
	Env       string         `json:"env"`
	Name      string         `json:"name"`
	Version   int            `json:"version"`
	Defn      map[string]any `json:"defn"`
	Status    string         `json:"status,omitempty"`
	CreatedBy any            `json:"createdBy,omitempty"`
	CreatedAt any            `json:"createdAt,omitempty"`
	UpdatedAt any            `json:"updatedAt,omitempty"`
}

// Options carries scope and actor metadata for a publish.
type Options struct {
	Tenant string
	Env    string
	Actor  any
}

// ListQuery scopes List. Empty Name means all definition names.
type ListQuery struct {
	Tenant string
	Env    string
	Name   string
	// ActiveOnly is set by Load, matching Node's status:"active" query filter.
	ActiveOnly bool
}

// RollbackQuery identifies a historical version without rewriting it.
type RollbackQuery struct {
	Tenant  string
	Env     string
	Name    string
	Version int
	Actor   any
}

// Registrar applies a definition to the runtime registry.
type Registrar func(defn map[string]any) error

// Service persists one definition kind and restores it through Registrar.
type Service struct {
	host      Host
	kind      Kind
	registrar Registrar
	mu        sync.Mutex
	applied   map[string]struct{}
}

// NewService creates a definition service. A nil registrar defaults to
// host.Register for schema kind; workflow must supply its own registrar.
func NewService(host Host, kind Kind, registrar Registrar) (*Service, error) {
	if host == nil {
		return nil, fmt.Errorf("metadef: host 必填")
	}
	if _, _, err := tableInfo(kind); err != nil {
		return nil, err
	}
	if registrar == nil && kind == KindSchema {
		registrar = host.Register
	}
	return &Service{host: host, kind: kind, registrar: registrar, applied: map[string]struct{}{}}, nil
}

// DefID builds the storage-level natural key.
func DefID(tenant, env, name string, version int) string {
	return strings.Join([]string{tenant, env, name, strconv.Itoa(version)}, "\x1f")
}

// List returns versions in descending version order.
func (s *Service) List(ctx context.Context, query ListQuery) ([]Row, error) {
	table, _, err := tableInfo(s.kind)
	if err != nil {
		return nil, err
	}
	condition := map[string]any{"tenant": query.Tenant, "env": query.Env}
	if query.Name != "" {
		condition["name"] = query.Name
	}
	if query.ActiveOnly {
		condition["status"] = "active"
	}
	gql := table + "($condition:@c0,$sort:@s0){_id,tenant,env,name,version,defn,status,createdBy,createdAt,updatedAt}"
	docs, err := s.host.Query(ctx, gql, map[string]any{
		"c0": condition, "s0": map[string]any{"version": -1},
	}, &gostoreContextInternal)
	if err != nil {
		return nil, err
	}
	rows := make([]Row, 0, len(docs))
	for _, doc := range docs {
		row, err := rowFromDoc(doc)
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// Load returns the latest active row for every definition name.
func (s *Service) Load(ctx context.Context, query ListQuery) ([]Row, error) {
	query.Name = ""
	query.ActiveOnly = true
	rows, err := s.List(ctx, query)
	if err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	out := make([]Row, 0)
	for _, row := range rows {
		if row.Status != "" && row.Status != "active" {
			continue
		}
		if _, exists := seen[row.Name]; exists {
			continue
		}
		seen[row.Name] = struct{}{}
		out = append(out, row)
	}
	return out, nil
}

// Persist creates v1 or appends v+1 when the canonical definition differs.
// An identical latest definition returns that row without an insert.
func (s *Service) Persist(ctx context.Context, defn map[string]any, opts Options) (*Row, error) {
	if defn == nil || defn["name"] == "" {
		return nil, metaErrorf("metadef: defn.name 必填")
	}
	if _, ok := defn["name"].(string); !ok {
		return nil, metaErrorf("metadef: defn.name 必须是字符串")
	}
	if err := AssertSerializable(defn); err != nil {
		return nil, err
	}
	defn = corePersistedDefn(defn)
	rows, err := s.List(ctx, ListQuery{Tenant: opts.Tenant, Env: opts.Env, Name: defn["name"].(string)})
	if err != nil {
		return nil, err
	}
	if len(rows) > 0 {
		same, err := sameDefinition(rows[0].Defn, defn)
		if err != nil {
			return nil, err
		}
		if same {
			return &rows[0], nil
		}
	}
	version := 1
	for _, row := range rows {
		if row.Version >= version {
			version = row.Version + 1
		}
	}
	actor := opts.Actor
	if actor == nil {
		actor = ""
	}
	row := Row{
		ID:     DefID(opts.Tenant, opts.Env, defn["name"].(string), version),
		Tenant: opts.Tenant, Env: opts.Env, Name: defn["name"].(string),
		Version: version, Defn: defn, Status: "active", CreatedBy: actor,
	}
	data, err := rowToDoc(row)
	if err != nil {
		return nil, err
	}
	table, _, _ := tableInfo(s.kind)
	if _, err := s.host.Insert(ctx, table, data, &gostoreContextInternal); err != nil {
		return nil, err
	}
	return &row, nil
}

// Rollback appends the historical definition as a new version and registers it.
func (s *Service) Rollback(ctx context.Context, query RollbackQuery) (*Row, error) {
	rows, err := s.List(ctx, ListQuery{Tenant: query.Tenant, Env: query.Env, Name: query.Name})
	if err != nil {
		return nil, err
	}
	var historical *Row
	for i := range rows {
		if rows[i].Version == query.Version {
			historical = &rows[i]
			break
		}
	}
	if historical == nil {
		return nil, metaErrorf("metadef: 版本不存在 %s@%d", query.Name, query.Version)
	}
	persisted, err := s.Persist(ctx, historical.Defn, Options{
		Tenant: query.Tenant, Env: query.Env, Actor: query.Actor,
	})
	if err != nil {
		return nil, err
	}
	if err := s.apply(historical.Defn); err != nil {
		return nil, err
	}
	return persisted, nil
}

func sameDefinition(a, b map[string]any) (bool, error) {
	left, err := StableStringify(a)
	if err != nil {
		return false, err
	}
	right, err := StableStringify(b)
	if err != nil {
		return false, err
	}
	return left == right, nil
}

func rowFromDoc(doc map[string]any) (Row, error) {
	version, err := jsonInt(doc["version"])
	if err != nil {
		return Row{}, err
	}
	defn, ok := doc["defn"].(map[string]any)
	if !ok {
		return Row{}, metaErrorf("metadef: 定义行 defn 不是对象（%T）", doc["defn"])
	}
	row := Row{
		ID: stringValue(doc["_id"]), Tenant: stringValue(doc["tenant"]),
		Env: stringValue(doc["env"]), Name: stringValue(doc["name"]),
		Version: version, Defn: defn, Status: stringValue(doc["status"]),
		CreatedBy: doc["createdBy"], CreatedAt: doc["createdAt"], UpdatedAt: doc["updatedAt"],
	}
	return row, nil
}

func rowToDoc(row Row) (map[string]any, error) {
	encoded, err := json.Marshal(row)
	if err != nil {
		return nil, err
	}
	var doc map[string]any
	if err := json.Unmarshal(encoded, &doc); err != nil {
		return nil, err
	}
	// Insert expects integer metadata; JSON round-trip makes it float64, which
	// is accepted by core. Remove absent optional values to avoid null writes.
	for _, key := range []string{"createdAt", "updatedAt"} {
		delete(doc, key)
	}
	return doc, nil
}

func jsonInt(value any) (int, error) {
	switch typed := value.(type) {
	case int:
		return typed, nil
	case int64:
		return int(typed), nil
	case float64:
		if math.Trunc(typed) != typed || typed > math.MaxInt || typed < math.MinInt {
			return 0, metaErrorf("metadef: version 不是合法整数（%v）", value)
		}
		return int(typed), nil
	case json.Number:
		return strconv.Atoi(typed.String())
	default:
		return 0, metaErrorf("metadef: version 类型非法（%T）", value)
	}
}

func stringValue(value any) string {
	text, _ := value.(string)
	return text
}

var gostoreContextInternal = gostore.Context{Internal: true}
