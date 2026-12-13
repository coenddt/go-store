package resource

import (
	"context"
	"errors"
	"sync"
	"testing"
)

type memoryProvider struct {
	mu        sync.Mutex
	objects   map[string][]byte
	putErr    error
	getErr    error
	removeErr error
}

func (p *memoryProvider) Put(_ context.Context, key string, data []byte, _ string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.putErr != nil {
		return p.putErr
	}
	if p.objects == nil {
		p.objects = map[string][]byte{}
	}
	p.objects[key] = append([]byte(nil), data...)
	return nil
}

func (p *memoryProvider) Get(_ context.Context, key string) ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.getErr != nil {
		return nil, p.getErr
	}
	data, ok := p.objects[key]
	if !ok {
		return nil, errors.New("missing object")
	}
	return data, nil
}

func (p *memoryProvider) Remove(_ context.Context, key string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.removeErr != nil {
		return p.removeErr
	}
	delete(p.objects, key)
	return nil
}

func TestOpenFallsBackAndEmitsDegradation(t *testing.T) {
	svc, _, _ := newNativeService(t)
	events := []Event{}
	svc.cfg.Feedback = func(event Event) { events = append(events, event) }
	first := &memoryProvider{getErr: errors.New("disk unavailable")}
	second := &memoryProvider{}
	svc.providers = map[string]Provider{"first": first, "second": second}
	svc.priority = map[string]int{"first": 1, "second": 2}
	result, err := svc.Put(context.Background(), PutInput{Bytes: []byte("abc")})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Locations) != 2 {
		t.Fatalf("locations = %+v", result.Locations)
	}
	opened, err := svc.Open(context.Background(), result.ResourceID, OpenOptions{Order: []string{"first", "second"}})
	if err != nil {
		t.Fatal(err)
	}
	if opened.Backend != "second" || string(opened.Bytes) != "abc" {
		t.Fatalf("opened = %+v", opened)
	}
	if len(events) == 0 || events[0].Code != "resourceLocationDegraded" {
		t.Fatalf("degradation events = %+v", events)
	}
}

func TestAllCopiesFailReturnsIOErrorAndPutFailureIsVisible(t *testing.T) {
	svc, _, _ := newNativeService(t)
	events := []Event{}
	svc.cfg.Feedback = func(event Event) { events = append(events, event) }
	broken := &memoryProvider{putErr: errors.New("quota"), getErr: errors.New("offline")}
	svc.providers = map[string]Provider{"broken": broken}
	svc.priority = map[string]int{"broken": 1}
	result, err := svc.Put(context.Background(), PutInput{Bytes: []byte("abc")})
	if err != nil {
		t.Fatalf("metadata put should report failed location, not claim bytes: %v", err)
	}
	if result.Locations[0].Status != "failed" {
		t.Fatalf("locations = %+v", result.Locations)
	}
	_, err = svc.Open(context.Background(), result.ResourceID, OpenOptions{})
	var notFound *NotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("failed copy must be skipped as unreadable, got %v", err)
	}
	if len(events) != 1 || events[0].Code != "resourceLocationWriteFailed" {
		t.Fatalf("expected write failure event: %+v", events)
	}
	// A previously healthy location whose backend later fails must surface the
	// provider IO error and emit a read-degradation event.
	if _, err := svc.host.Update(context.Background(), svc.cfg.Schema.Location,
		map[string]any{svc.cfg.Fields.Location.ResourceID: result.ResourceID},
		map[string]any{svc.cfg.Fields.Location.Status: "ok"}, svc.actx()); err != nil {
		t.Fatal(err)
	}
	_, err = svc.Open(context.Background(), result.ResourceID, OpenOptions{})
	if err == nil || err.Error() != "offline" {
		t.Fatalf("open error = %v", err)
	}
	if len(events) != 2 || events[1].Code != "resourceLocationDegraded" {
		t.Fatalf("expected write and read failure events: %+v", events)
	}
}
