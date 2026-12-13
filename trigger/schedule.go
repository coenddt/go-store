package trigger

import (
	"context"

	gostore "github.com/coenddt/go-store"
	"github.com/coenddt/go-store/scheduler"
)

// ScheduleRunner adapts the shared trigger chain to cron entries. Scheduled
// scope has root=nil/before=nil and a fresh per-entry execution set.
func (r *Runner) ScheduleRunner(actx *gostore.Context) scheduler.Runner {
	return func(ctx context.Context, entry scheduler.Entry, nowMS int64) error {
		return r.RunTriggers(ctx, []map[string]any{entry.Step}, gostore.TriggerScope{NowMS: nowMS, Actx: actx})
	}
}
