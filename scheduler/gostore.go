package scheduler

import (
	"context"
	"fmt"

	gostore "github.com/coenddt/go-store"
)

// StoreSource adapts go-store's core-expanded schedule registry.
type StoreSource struct {
	Store   *gostore.Store
	Context *gostore.Context
}

// Entries implements Source.
func (s StoreSource) Entries(context.Context) ([]Entry, error) {
	rows, err := s.Store.ExpandScheduleTriggers(s.Context)
	if err != nil {
		return nil, err
	}
	entries := make([]Entry, 0, len(rows))
	for _, row := range rows {
		entry := Entry{}
		entry.Schema, _ = row["schema"].(string)
		entry.Name, _ = row["name"].(string)
		entry.Cron, _ = row["cron"].(string)
		entry.Step, _ = row["step"].(map[string]any)
		if entry.Cron == "" || entry.Step == nil {
			return nil, fmt.Errorf("schedule core 返回非法 entry: %+v", row)
		}
		entries = append(entries, entry)
	}
	return entries, nil
}
