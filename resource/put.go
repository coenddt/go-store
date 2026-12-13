package resource

import (
	"context"
	"crypto/sha1" // #nosec G505 -- resource addressing contract, not password storage.
	"encoding/hex"
	"fmt"
	"sort"

	gostore "github.com/coenddt/go-store"
)

// Put writes all configured copies, records each location and optionally
// inserts a binding. Copy failures are reported per location and through
// Feedback; if every copy fails, metadata is still not claimed as readable.
func (s *Service) Put(ctx context.Context, input PutInput) (*PutResult, error) {
	if input.Bytes == nil {
		return nil, fmt.Errorf("resource.put 需要 bytes")
	}
	digest := sha1.Sum(input.Bytes) // #nosec G401 -- content ID compatibility.
	resourceID := hex.EncodeToString(digest[:])
	key, err := gostore.ResourceContentPath(resourceID)
	if err != nil {
		return nil, err
	}
	if len(s.providers) == 0 {
		return nil, fmt.Errorf("resource: 未配置 provider")
	}
	result := &PutResult{ResourceID: resourceID, SHA1: resourceID, Locations: []Location{}}
	locationRows := []map[string]any{}
	backends := make([]string, 0, len(s.providers))
	for backend := range s.providers {
		backends = append(backends, backend)
	}
	sort.Slice(backends, func(i, j int) bool {
		if s.priority[backends[i]] != s.priority[backends[j]] {
			return s.priority[backends[i]] < s.priority[backends[j]]
		}
		return backends[i] < backends[j]
	})
	for _, backend := range backends {
		provider := s.providers[backend]
		priority := s.priority[backend]
		location := Location{ResourceID: resourceID, Backend: backend, Key: key, Priority: priority}
		if err := provider.Put(ctx, key, input.Bytes, input.MIME); err != nil {
			location.Status = "failed"
			s.emit(Event{
				Type: "resource_location_write_failed", Code: "resourceLocationWriteFailed",
				Layer: "resource", Backend: backend, ResourceID: resourceID,
				Message: fmt.Sprintf("资源副本写入失败（backend=%s, id=%s）", backend, resourceID), Err: err.Error(),
			})
		} else {
			location.Status = "ok"
		}
		result.Locations = append(result.Locations, location)
		locationRows = append(locationRows, s.locationRow(location))
	}
	if err := s.ensureResourceRow(ctx, input, resourceID); err != nil {
		return nil, err
	}
	if err := s.insertMissingLocations(ctx, resourceID, locationRows); err != nil {
		return nil, err
	}
	if input.Bind != nil {
		if _, err := s.host.Insert(ctx, s.cfg.Schema.Binding, s.bindingRow(resourceID, *input.Bind), s.actxFor(ctx)); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (s *Service) ensureResourceRow(ctx context.Context, input PutInput, id string) error {
	existing, err := s.host.QueryOne(ctx,
		s.cfg.Schema.Resource+"($condition:@c0){_id}",
		map[string]any{"c0": map[string]any{"_id": id}}, s.actxFor(ctx))
	if err != nil {
		return err
	}
	if existing != nil {
		return nil
	}
	row := map[string]any{"_id": id}
	fields := s.cfg.Fields.Resource
	setIf(row, fields.SHA1, id)
	setIf(row, fields.FileName, defaultString(input.FileName, "unnamed"))
	setIf(row, fields.MIME, defaultString(input.MIME, "application/octet-stream"))
	setIf(row, fields.Size, len(input.Bytes))
	setIf(row, fields.Kind, defaultString(input.Kind, "file"))
	_, err = s.host.Insert(ctx, s.cfg.Schema.Resource, row, s.actxFor(ctx))
	return err
}

func (s *Service) insertMissingLocations(ctx context.Context, resourceID string, rows []map[string]any) error {
	fields := s.cfg.Fields.Location
	gql := fmt.Sprintf("%s($condition:@c0){_id,%s,%s}", s.cfg.Schema.Location, fields.ResourceID, fields.Backend)
	existing, err := s.host.Query(ctx, gql, map[string]any{
		"c0": map[string]any{fields.ResourceID: resourceID},
	}, s.actxFor(ctx))
	if err != nil {
		return err
	}
	have := map[string]bool{}
	for _, row := range existing {
		have[stringValue(row[fields.Backend])] = true
	}
	for _, row := range rows {
		backend := stringValue(row[fields.Backend])
		if have[backend] {
			continue
		}
		if _, err := s.host.Insert(ctx, s.cfg.Schema.Location, row, s.actxFor(ctx)); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) locationRow(location Location) map[string]any {
	fields := s.cfg.Fields.Location
	row := map[string]any{}
	setIf(row, fields.ResourceID, location.ResourceID)
	setIf(row, fields.Backend, location.Backend)
	setIf(row, fields.Key, location.Key)
	setIf(row, fields.Status, location.Status)
	setIf(row, fields.Priority, location.Priority)
	return row
}

func (s *Service) bindingRow(resourceID string, bind Binding) map[string]any {
	fields := s.cfg.Fields.Binding
	row := map[string]any{}
	setIf(row, fields.ResourceID, resourceID)
	setIf(row, fields.BusinessTable, bind.BusinessTable)
	setIf(row, fields.BusinessID, fmt.Sprint(bind.BusinessID))
	if bind.UserID != nil {
		setIf(row, fields.UserID, fmt.Sprint(bind.UserID))
	} else {
		setIf(row, fields.UserID, nil)
	}
	return row
}

func setIf(row map[string]any, field string, value any) {
	if field != "" {
		row[field] = value
	}
}

func defaultString(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func stringValue(value any) string { text, _ := value.(string); return text }

// Layer is included in feedback events without importing host internals.
const Layer = "resource"
