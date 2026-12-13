package gostore

import (
	"context"
	"testing"
)

func TestExecuteRawNamedParamsAndWriteInference(t *testing.T) {
	s := freshStore(t)
	ctx := context.Background()
	if _, err := s.ExecuteRaw(ctx, `INSERT INTO user (_id, name) VALUES (:id, :name)`, map[string]any{
		"id": "raw1", "name": "Raw",
	}, nil); err != nil {
		t.Fatal(err)
	}
	result, err := s.ExecuteRaw(ctx, `SELECT _id, name FROM user WHERE _id = :id AND name = :name`, map[string]any{
		"id": "raw1", "name": "Raw",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Rows) != 1 || result.Rows[0]["name"] != "Raw" {
		t.Fatalf("rows=%+v", result.Rows)
	}
	if _, err := s.ExecuteRaw(ctx, `SELECT :missing`, map[string]any{"other": 1}, nil); err == nil {
		t.Fatal("缺少命名参数必须报错")
	}
}

func TestCompileRawSkipsColonInsideString(t *testing.T) {
	stmt, err := compileRawStatement("sqlite", `SELECT ':notAParam' AS value`, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if stmt.Text != `SELECT ':notAParam' AS value` || len(stmt.Params) != 0 {
		t.Fatalf("compiled=%+v", stmt)
	}
}
