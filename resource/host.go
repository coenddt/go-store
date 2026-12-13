package resource

import (
	"context"
	"fmt"
)

// ResourceOpen implements the host-neutral resourcebootstrap opener shape.
// ref is the resource ID string; options may contain {"order":[]string}.
func (s *Service) ResourceOpen(ctx context.Context, ref any, opts map[string]any) (*OpenedResource, error) {
	resourceID, ok := ref.(string)
	if !ok || resourceID == "" {
		return nil, fmt.Errorf("resourceOpen: ref 必须是非空字符串，实际 %T", ref)
	}
	openOpts := OpenOptions{}
	if rawOrder, exists := opts["order"]; exists && rawOrder != nil {
		items, ok := rawOrder.([]any)
		if ok {
			openOpts.Order = make([]string, 0, len(items))
			for _, item := range items {
				name, ok := item.(string)
				if !ok || name == "" {
					return nil, fmt.Errorf("resourceOpen: order 必须是字符串数组")
				}
				openOpts.Order = append(openOpts.Order, name)
			}
		} else if names, ok := rawOrder.([]string); ok {
			openOpts.Order = append([]string(nil), names...)
		} else {
			return nil, fmt.Errorf("resourceOpen: order 必须是字符串数组")
		}
	}
	opened, err := s.Open(ctx, resourceID, openOpts)
	if err != nil {
		return nil, err
	}
	return &OpenedResource{Bytes: opened.Bytes, Mime: stringValue(opened.MIME), FileName: stringValue(opened.FileName)}, nil
}

// ResourcePut accepts the transport-neutral map contract used by resource
// bootstrap: bytes, fileName, mime, kind, pool and optional bind map.
func (s *Service) ResourcePut(ctx context.Context, input map[string]any) (any, error) {
	bytes, ok := input["bytes"].([]byte)
	if !ok || len(bytes) == 0 {
		return nil, fmt.Errorf("resourcePut: bytes 必须是非空 []byte")
	}
	put := PutInput{Bytes: bytes}
	put.FileName, _ = input["fileName"].(string)
	put.MIME, _ = input["mime"].(string)
	put.Kind, _ = input["kind"].(string)
	put.Pool, _ = input["pool"].(string)
	if rawBind, exists := input["bind"]; exists && rawBind != nil {
		bind, err := bindingFromMap(rawBind)
		if err != nil {
			return nil, err
		}
		put.Bind = &bind
	}
	return s.Put(ctx, put)
}

func bindingFromMap(raw any) (Binding, error) {
	var data map[string]any
	switch value := raw.(type) {
	case map[string]any:
		data = value
	case Binding:
		return value, nil
	case *Binding:
		if value == nil {
			return Binding{}, fmt.Errorf("resourcePut: bind 不能为 nil 指针")
		}
		return *value, nil
	default:
		return Binding{}, fmt.Errorf("resourcePut: bind 必须是对象，实际 %T", raw)
	}
	bind := Binding{}
	bind.BusinessTable, _ = data["businessTable"].(string)
	bind.BusinessID = data["businessId"]
	bind.UserID = data["userId"]
	if bind.BusinessTable == "" || bind.BusinessID == nil {
		return Binding{}, fmt.Errorf("resourcePut: bind 需要 businessTable/businessId")
	}
	return bind, nil
}
