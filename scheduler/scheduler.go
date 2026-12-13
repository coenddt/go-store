package scheduler

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Entry is one expanded schedule trigger step. Step is passed opaquely to the
// host trigger executor; cron adjudication stays in this package.
type Entry struct {
	Cron   string         `json:"cron"`
	Schema string         `json:"schema"`
	Name   string         `json:"name"`
	Step   map[string]any `json:"step"`
}

// Fired identifies one successful execution.
type Fired struct {
	Schema string `json:"schema"`
	Name   string `json:"name"`
}

// Runner executes one trigger step. nowMS is the scheduled tick's epoch millis.
type Runner func(ctx context.Context, entry Entry, nowMS int64) error

// Source enumerates core-expanded schedule entries.
type Source func(ctx context.Context) ([]Entry, error)

// Event is the automatic feedback emitted when a minute tick fails.
type Event struct {
	Code    string `json:"code"`
	Type    string `json:"type"`
	Layer   string `json:"layer"`
	Message string `json:"message"`
	Hint    string `json:"hint"`
}

// Scheduler runs schedule entries and an optional aligned minute loop.
type Scheduler struct {
	source   Source
	runner   Runner
	feedback func(Event)
	now      func() time.Time

	mu      sync.Mutex
	running bool
	stopCh  chan struct{}
	doneCh  chan struct{}
}

// New creates a scheduler. Source and Runner are required for TickOnce.
func New(source Source, runner Runner, feedback func(Event)) (*Scheduler, error) {
	if source == nil || runner == nil {
		return nil, fmt.Errorf("scheduler: source 与 runner 必填")
	}
	if feedback == nil {
		feedback = func(event Event) { /* host may inject logging sink */ }
	}
	return &Scheduler{source: source, runner: runner, feedback: feedback, now: time.Now}, nil
}

// TickOnce enumerates entries and executes matching ones in source order. Any
// execution error aborts the tick and is returned; no error is swallowed.
func (s *Scheduler) TickOnce(ctx context.Context, now time.Time) ([]Fired, error) {
	entries, err := s.source(ctx)
	if err != nil {
		return nil, err
	}
	fired := []Fired{}
	for _, entry := range entries {
		schedule, err := ParseCron(entry.Cron)
		if err != nil {
			return nil, fmt.Errorf("%s.%s: %w", entry.Schema, entry.Name, err)
		}
		if !schedule.Matches(now) {
			continue
		}
		if err := s.runner(ctx, entry, now.UnixMilli()); err != nil {
			return fired, fmt.Errorf("schedule %s.%s 执行失败: %w", entry.Schema, entry.Name, err)
		}
		fired = append(fired, Fired{Schema: entry.Schema, Name: entry.Name})
	}
	return fired, nil
}

// Start launches the minute-aligned loop. Calls while running are no-ops.
func (s *Scheduler) Start(ctx context.Context) {
	s.mu.Lock()
	if s.running {
		s.mu.Unlock()
		return
	}
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	s.running = true
	s.stopCh, s.doneCh = stopCh, doneCh
	s.mu.Unlock()
	go s.loop(ctx, stopCh, doneCh)
}

// Stop requests termination and waits for the loop goroutine to exit.
func (s *Scheduler) Stop() {
	s.mu.Lock()
	if !s.running {
		s.mu.Unlock()
		return
	}
	close(s.stopCh)
	done := s.doneCh
	s.mu.Unlock()
	<-done
}

// Running reports loop state.
func (s *Scheduler) Running() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running
}

func (s *Scheduler) loop(ctx context.Context, stopCh <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	defer func() {
		s.mu.Lock()
		s.running = false
		s.mu.Unlock()
	}()
	for {
		now := s.now()
		delay := time.Until(now.Truncate(time.Minute).Add(time.Minute))
		if delay <= 0 {
			delay = time.Minute
		}
		timer := time.NewTimer(delay)
		select {
		case <-stopCh:
			timer.Stop()
			return
		case <-ctx.Done():
			timer.Stop()
			s.report(ctx.Err())
			return
		case <-timer.C:
			if _, err := s.TickOnce(ctx, s.now()); err != nil {
				s.report(err)
			}
		}
	}
}

func (s *Scheduler) report(err error) {
	s.feedback(Event{
		Code: "scheduleTickFailed", Type: "schedule_tick_failed", Layer: "host",
		Message: "定时触发器执行失败：" + err.Error(),
		Hint:    "修复触发器声明、source 或 runner；下一分钟循环会继续，错过的执行不补跑",
	})
}
