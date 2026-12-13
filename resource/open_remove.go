package resource

import (
	"context"
	"fmt"
	"sort"
)

// ErrNotFound marks zero readable location rows. Provider IO errors are
// returned unchanged after all copies have failed, not converted to 404.
type NotFoundError struct{ ResourceID string }

func (e *NotFoundError) Error() string {
	return "ERR_RESOURCE_NOT_FOUND:资源不存在或无可读副本: " + e.ResourceID
}

type locationRecord struct {
	backend  string
	key      string
	status   string
	priority int
}

// Open tries copies in explicit order (unknown backends last), then priority.
// Failed status rows and missing providers are skipped with explicit events.
func (s *Service) Open(ctx context.Context, resourceID string, opts OpenOptions) (*Opened, error) {
	if len(s.providers) == 0 {
		return nil, fmt.Errorf("resource: 未配置 provider")
	}
	locations, err := s.loadLocations(ctx, resourceID)
	if err != nil {
		return nil, err
	}
	sortLocations(locations, opts.Order, s.priority)
	var lastErr error
	for _, loc := range locations {
		if loc.status == "failed" {
			continue
		}
		provider, exists := s.providers[loc.backend]
		if !exists {
			s.emit(Event{
				Type: "resource_location_provider_missing", Code: "resourceLocationProviderMissing",
				Layer: Layer, Backend: loc.backend, ResourceID: resourceID,
				Message: fmt.Sprintf("副本 backend %q 未配置 provider，跳过", loc.backend),
			})
			continue
		}
		bytes, err := provider.Get(ctx, loc.key)
		if err != nil {
			lastErr = err
			s.emit(Event{
				Type: "resource_location_degraded", Code: "resourceLocationDegraded",
				Layer: Layer, Backend: loc.backend, ResourceID: resourceID,
				Message: fmt.Sprintf("资源副本读取失败，降级到下一副本（backend=%s）", loc.backend), Err: err.Error(),
			})
			continue
		}
		fileName, mime, err := s.readMetadata(ctx, resourceID)
		if err != nil {
			return nil, err
		}
		return &Opened{Bytes: bytes, ResourceID: resourceID, Backend: loc.backend, Key: loc.key, FileName: fileName, MIME: mime}, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, &NotFoundError{ResourceID: resourceID}
}

func (s *Service) loadLocations(ctx context.Context, resourceID string) ([]locationRecord, error) {
	fields := s.cfg.Fields.Location
	gql := fmt.Sprintf("%s($condition:@c0){_id,%s,%s,%s,%s,%s}",
		s.cfg.Schema.Location, fields.ResourceID, fields.Backend, fields.Key, fields.Status, fields.Priority)
	rows, err := s.host.Query(ctx, gql, map[string]any{
		"c0": map[string]any{fields.ResourceID: resourceID},
	}, s.actxFor(ctx))
	if err != nil {
		return nil, err
	}
	out := make([]locationRecord, 0, len(rows))
	for _, row := range rows {
		out = append(out, locationRecord{
			backend: stringValue(row[fields.Backend]), key: stringValue(row[fields.Key]),
			status: stringValue(row[fields.Status]), priority: intValue(row[fields.Priority]),
		})
	}
	return out, nil
}

func (s *Service) readMetadata(ctx context.Context, resourceID string) (any, any, error) {
	fields := s.cfg.Fields.Resource
	gql := fmt.Sprintf("%s($condition:@c0){_id,%s,%s}", s.cfg.Schema.Resource, fields.FileName, fields.MIME)
	meta, err := s.host.QueryOne(ctx, gql, map[string]any{"c0": map[string]any{"_id": resourceID}}, s.actxFor(ctx))
	if err != nil {
		return nil, nil, err
	}
	if meta == nil {
		s.emit(Event{Type: "resource_meta_missing", Code: "resourceMetaMissing", Layer: Layer,
			ResourceID: resourceID, Message: "资源元数据缺失；open 仍返回字节，fileName/mime 为 null"})
		return nil, nil, nil
	}
	return meta[fields.FileName], meta[fields.MIME], nil
}

// Remove removes each available byte copy and then all location/resource rows.
// Byte deletion failures are reported; metadata cleanup still proceeds to
// match Node semantics. Failed backends are not included in Removed.
func (s *Service) Remove(ctx context.Context, resourceID string, _ RemoveOptions) (*RemoveResult, error) {
	locations, err := s.loadLocations(ctx, resourceID)
	if err != nil {
		return nil, err
	}
	result := &RemoveResult{Removed: []string{}}
	for _, loc := range locations {
		provider, exists := s.providers[loc.backend]
		if !exists {
			continue
		}
		if err := provider.Remove(ctx, loc.key); err != nil {
			s.emit(Event{Type: "resource_location_remove_failed", Code: "resourceLocationRemoveFailed",
				Layer: Layer, Backend: loc.backend, ResourceID: resourceID,
				Message: "资源副本删除失败，可能遗留孤儿文件", Err: err.Error()})
			continue
		}
		result.Removed = append(result.Removed, loc.backend)
	}
	locationFields := s.cfg.Fields.Location
	if _, err := s.host.Remove(ctx, s.cfg.Schema.Location, map[string]any{locationFields.ResourceID: resourceID}, s.actxFor(ctx)); err != nil {
		return nil, err
	}
	if _, err := s.host.Remove(ctx, s.cfg.Schema.Resource, map[string]any{"_id": resourceID}, s.actxFor(ctx)); err != nil {
		return nil, err
	}
	return result, nil
}

func sortLocations(locations []locationRecord, order []string, defaults map[string]int) {
	rank := map[string]int{}
	for i, backend := range order {
		rank[backend] = i
	}
	orderRank := func(backend string) int {
		if len(order) == 0 {
			return 0
		}
		if value, ok := rank[backend]; ok {
			return value
		}
		return int(^uint(0) >> 1)
	}
	sort.SliceStable(locations, func(i, j int) bool {
		left, right := orderRank(locations[i].backend), orderRank(locations[j].backend)
		if left != right {
			return left < right
		}
		if locations[i].priority != locations[j].priority {
			return locations[i].priority < locations[j].priority
		}
		return defaults[locations[i].backend] < defaults[locations[j].backend]
	})
}

func intValue(value any) int {
	switch typed := value.(type) {
	case int:
		return typed
	case int64:
		return int(typed)
	case float64:
		return int(typed)
	default:
		return 0
	}
}
