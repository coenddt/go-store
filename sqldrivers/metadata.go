package sqldrivers

import (
	"context"
	"fmt"

	gostore "github.com/coenddt/go-store"
)

func normalizeIndexDirection(raw any) any {
	switch value := raw.(type) {
	case string:
		if value == "D" || value == "DESC" {
			return int64(-1)
		}
		if value == "A" || value == "ASC" {
			return int64(1)
		}
	case int64:
		// PostgreSQL indoption bit 0 means DESC; MySQL uses text collation.
		if value&1 == 1 {
			return int64(-1)
		}
		return int64(1)
	case int:
		return normalizeIndexDirection(int64(value))
	}
	return nil
}

func queryInto(ctx context.Context, db gostore.MetadataQuerier, query string, args []any, emit func(map[string]any)) error {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("introspect 查询失败: %w\n语句: %s", err, query)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	for rows.Next() {
		values := make([]any, len(columns))
		ptrs := make([]any, len(columns))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		row := make(map[string]any, len(columns))
		for i, name := range columns {
			switch value := values[i].(type) {
			case []byte:
				row[name] = string(value)
			default:
				row[name] = value
			}
		}
		emit(row)
	}
	return rows.Err()
}

func groupIndexes(rows []map[string]any, uniqueKey string, invert bool) []map[string]any {
	type grouped struct {
		table      string
		name       string
		unique     int
		columns    []any
		directions []any
		hasDirs    bool
	}
	order := []string{}
	groups := map[string]*grouped{}
	for _, row := range rows {
		table := fmt.Sprint(row["table"])
		name := fmt.Sprint(row["name"])
		key := table + "\x00" + name
		g, ok := groups[key]
		if !ok {
			unique := metadataInt(row[uniqueKey])
			if invert {
				unique = 1 - unique
			}
			g = &grouped{table: table, name: name, unique: unique, columns: []any{}}
			groups[key] = g
			order = append(order, key)
		}
		if column := row["column"]; column != nil {
			g.columns = append(g.columns, column)
			if raw, exists := row["direction"]; exists {
				g.hasDirs = true
				g.directions = append(g.directions, normalizeIndexDirection(raw))
			}
		} else if _, exists := row["direction"]; exists {
			g.hasDirs = true
			g.directions = append(g.directions, nil)
		}
	}
	out := []map[string]any{}
	for _, key := range order {
		g := groups[key]
		item := map[string]any{
			"table": g.table, "name": g.name, "columns": g.columns, "unique": g.unique,
		}
		if g.hasDirs {
			item["directions"] = g.directions
		}
		out = append(out, item)
	}
	return out
}
