package gostore

import (
	"context"
	"encoding/json"
	"fmt"
)

// ExecuteTriggerCommand executes a core-expanded command trigger directly.
// It deliberately bypasses write planning and trigger expansion: trigger chains
// run only one level, matching Node's direct _exec(step.command). The ambient
// transaction carried by ctx keeps the command atomic with the originating write.
func (s *Store) ExecuteTriggerCommand(ctx context.Context, command map[string]any) error {
	if len(command) == 0 {
		return fmt.Errorf("ERR_TRIGGER_BAD_STEP:command 不能为空")
	}
	raw, err := json.Marshal(command)
	if err != nil {
		return fmt.Errorf("ERR_TRIGGER_COMMAND_INVALID: %w", err)
	}
	_, err = s.executeWriteWithPre(ctx, raw)
	return err
}
