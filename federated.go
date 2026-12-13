package gostore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
)

// FederatedUnit is one source-scoped command group in a federation plan.
type FederatedUnit struct {
	Source   string            `json:"source"`
	Mode     string            `json:"mode"`
	Commands []json.RawMessage `json:"commands"`
	Sort     json.RawMessage   `json:"sort"`
}

type federatedPlan struct {
	Sources     []FederatedUnit `json:"sources"`
	Postprocess json.RawMessage `json:"postprocess"`
	Degraded    []any           `json:"degraded"`
}

// QueryFederated plans a cross-source relation query in core, executes each
// source unit concurrently, merges in core, then runs normal read finalize.
func (s *Store) QueryFederated(ctx context.Context, gql string, params map[string]any, actx *Context) ([]map[string]any, error) {
	if _, present := routeFrom(ctx); present {
		return nil, fmt.Errorf("FEDERATION_ROUTE_OVERRIDE_UNSUPPORTED: 联邦查询按各 schema 的 source 规划，不能用单一 routeOverride 覆盖全部源")
	}
	dsConfig, err := s.federatedDSConfig()
	if err != nil {
		return nil, err
	}
	gqlP, err := rawCFor(gql)
	if err != nil {
		return nil, err
	}
	defer freeCArg(gqlP)
	paramsP, err := cArgFor(orEmptyParams(params))
	if err != nil {
		return nil, err
	}
	defer freeCArg(paramsP)
	ctxP, err := cArgFor(actx)
	if err != nil {
		return nil, err
	}
	defer freeCArg(ctxP)
	dsP, err := cArgFor(dsConfig)
	if err != nil {
		return nil, err
	}
	defer freeCArg(dsP)
	ret := rcorePlanFederated(s.currentHandle(), gqlP, paramsP, ctxP, dsP)
	var plan federatedPlan
	if err := callFFIInto(ret, &plan); err != nil {
		return nil, err
	}
	for _, rawEvent := range plan.Degraded {
		event, ok := rawEvent.(map[string]any)
		if !ok {
			continue
		}
		event["type"] = "federation_degraded"
		s.MarkDegraded(ctx, event)
		if s.FederationFeedback != nil {
			s.FederationFeedback(ctx, event)
		}
	}
	results := make([][]map[string]any, len(plan.Sources))
	if err := s.executeFederatedUnits(ctx, plan.Sources, results); err != nil {
		return nil, err
	}
	planJSON, err := json.Marshal(plan)
	if err != nil {
		return nil, err
	}
	resultsJSON, err := json.Marshal(results)
	if err != nil {
		return nil, err
	}
	planP, err := cArgFor(json.RawMessage(planJSON))
	if err != nil {
		return nil, err
	}
	defer freeCArg(planP)
	resultsP, err := cArgFor(json.RawMessage(resultsJSON))
	if err != nil {
		return nil, err
	}
	defer freeCArg(resultsP)
	var merged []map[string]any
	if err := callFFIInto(rcoreMergeFederated(planP, resultsP), &merged); err != nil {
		return nil, err
	}
	return s.finalize(ctx, plan.Postprocess, merged, actx)
}

func (s *Store) federatedDSConfig() (map[string]any, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sources := map[string]any{DefaultSource: s.backend}
	for name, source := range s.sources {
		kinded, ok := source.(KindedSource)
		if !ok || kinded.Kind() == "" {
			return nil, fmt.Errorf("数据源 %q 未声明 Kind()，无法进行联邦下推规划", name)
		}
		sources[name] = kinded.Kind()
	}
	return map[string]any{"sources": sources}, nil
}

func (s *Store) executeFederatedUnits(ctx context.Context, units []FederatedUnit, results [][]map[string]any) error {
	if len(units) == 0 {
		return fmt.Errorf("联邦计划缺少 sources")
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var mu sync.Mutex
	var errs []error
	for i := range units {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			docs, err := s.executeFederatedUnit(runCtx, units[index])
			if err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("联邦数据源 %s: %w", units[index].Source, err))
				mu.Unlock()
				cancel()
				return
			}
			results[index] = docs
		}(i)
	}
	wg.Wait()
	return errors.Join(errs...)
}

func (s *Store) executeFederatedUnit(ctx context.Context, unit FederatedUnit) ([]map[string]any, error) {
	if len(unit.Commands) == 0 {
		return nil, fmt.Errorf("联邦单元缺少 commands")
	}
	first, err := s.executeRawCommand(ctx, unit.Commands[0])
	if err != nil {
		return nil, err
	}
	if unit.Mode != "two_phase" {
		return first.Docs, nil
	}
	if len(unit.Commands) < 2 {
		return nil, fmt.Errorf("联邦 two_phase 单元缺少第二条命令")
	}
	ids := idArray(first.Docs)
	if len(ids) == 0 {
		return []map[string]any{}, nil
	}
	var second map[string]any
	if err := json.Unmarshal(unit.Commands[1], &second); err != nil {
		return nil, err
	}
	substituted := substituteIDs(second, phase1IDsPlaceholder, first.Docs)
	raw, err := json.Marshal(substituted)
	if err != nil {
		return nil, err
	}
	secondOutcome, err := s.executeRawCommand(ctx, raw)
	if err != nil {
		return nil, err
	}
	sortJSON := unit.Sort
	if len(sortJSON) == 0 {
		sortJSON = json.RawMessage("null")
	}
	return s.restoreSortOrder(secondOutcome.Docs, ids, sortJSON)
}
