package gostore

import (
	"context"
	"fmt"
	"strings"
)

// execAtomicCommand handles backend-specific atomic command envelopes. In
// particular MySQL/PG claim and MySQL CAS can contain a SELECT ID lock followed
// by an UPDATE whose SQL text has the literal ___claimed_ids___ token.
// The token expands to backend bind marks and IDs are appended to params.
func (s *Store) execAtomicCommand(ctx context.Context, raw []byte) (*execOutcome, error) {
	if name, err := commandSource(raw); err != nil {
		return nil, err
	} else if name != DefaultSource {
		return s.executeRawCommand(ctx, raw)
	}
	t, err := s.translateCommand(raw)
	if err != nil {
		return nil, err
	}
	conn, release, err := s.executor(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	if len(t.Stmts) < 2 || !strings.Contains(t.Stmts[1].Text, "___claimed_ids___") {
		return s.execTranslated(ctx, conn, t)
	}
	if len(t.Stmts) != 2 {
		return nil, fmt.Errorf("两步并发原语应有 2 条 SQL，实际 %d", len(t.Stmts))
	}
	return s.execAtomicTranslated(ctx, conn, t)
}

func (s *Store) execAtomicTranslated(ctx context.Context, conn sqlExecutor, t *translated) (*execOutcome, error) {
	ids, err := s.execIDLockSelect(ctx, conn, &t.Stmts[0])
	if err != nil {
		return nil, err
	}
	firstOutcome := &execOutcome{Changes: int64(len(ids)), Matched: int64(len(ids)), HasMatched: true}
	if len(ids) == 0 {
		return firstOutcome, nil
	}
	second := t.Stmts[1]
	placeholder := "?"
	if s.backend == "postgres" {
		start := len(second.Params) + 1
		marks := make([]string, len(ids))
		for i := range ids {
			marks[i] = fmt.Sprintf("$%d", start+i)
		}
		placeholder = strings.Join(marks, ",")
	} else {
		placeholder = strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	}
	second.Text = strings.Replace(second.Text, "___claimed_ids___", placeholder, 1)
	for _, id := range ids {
		second.Params = append(second.Params, id)
	}
	secondOutcome, err := s.execTranslated(ctx, conn, &translated{Stmts: []translatedStmt{second}})
	if err != nil {
		return nil, err
	}
	firstOutcome.Docs = secondOutcome.Docs
	firstOutcome.Changes += secondOutcome.Changes
	return firstOutcome, nil
}

func (s *Store) execIDLockSelect(ctx context.Context, conn sqlExecutor, stmt *translatedStmt) ([]any, error) {
	args, err := bindParams(stmt.Params)
	if err != nil {
		return nil, err
	}
	rows, err := conn.QueryContext(ctx, stmt.Text, args...)
	if err != nil {
		return nil, fmt.Errorf("SQL 执行失败: %w\n语句: %s", err, stmt.Text)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	ids := []any{}
	for rows.Next() {
		values := make([]any, len(columns))
		ptrs := make([]any, len(columns))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		for i, column := range columns {
			if strings.EqualFold(column, "_id") || strings.EqualFold(column, "id") {
				ids = append(ids, normalizeCell(values[i]))
				break
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ids, nil
}
