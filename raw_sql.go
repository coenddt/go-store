package gostore

import (
	"context"
	"fmt"
)

// RawResult mirrors Node executeRaw: rows is null for writes, affectedRows is
// zero for statements without a write result.
type RawResult struct {
	Rows         []map[string]any
	AffectedRows int64
}

// ExecuteRaw compiles positional/named params in core and executes native SQL
// on the default source. isWrite=nil uses core's first-keyword inference.
func (s *Store) ExecuteRaw(ctx context.Context, statement string, params any, isWrite *bool) (*RawResult, error) {
	compiled, err := compileRawStatement(s.backend, statement, params, isWrite)
	if err != nil {
		return nil, err
	}
	conn, release, err := s.executor(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return executeRawCompiled(ctx, conn, compiled)
}

func compileRawStatement(backend, statement string, params any, isWrite *bool) (*translatedStmt, error) {
	// nil stays JSON null: positional empty mode, not an empty named object.
	backendP, err := rawCFor(backend)
	if err != nil {
		return nil, err
	}
	defer freeCArg(backendP)
	sqlP, err := rawCFor(statement)
	if err != nil {
		return nil, err
	}
	defer freeCArg(sqlP)
	paramsP, err := cArgFor(params)
	if err != nil {
		return nil, err
	}
	defer freeCArg(paramsP)
	writeValue := any(nil)
	if isWrite != nil {
		writeValue = *isWrite
	}
	writeP, err := cArgFor(writeValue)
	if err != nil {
		return nil, err
	}
	defer freeCArg(writeP)
	var compiled struct {
		SQL     string `json:"sql"`
		Params  []any  `json:"params"`
		IsWrite bool   `json:"isWrite"`
	}
	if err := callFFIInto(rcoreRawStmtCompile(backendP, sqlP, paramsP, writeP), &compiled); err != nil {
		return nil, err
	}
	return &translatedStmt{Text: compiled.SQL, Params: compiled.Params, IsWrite: compiled.IsWrite}, nil
}

func executeRawCompiled(ctx context.Context, conn sqlExecutor, stmt *translatedStmt) (*RawResult, error) {
	args, err := bindParams(stmt.Params)
	if err != nil {
		return nil, err
	}
	if stmt.IsWrite {
		result, err := conn.ExecContext(ctx, stmt.Text, args...)
		if err != nil {
			return nil, fmt.Errorf("原生 SQL 写执行失败: %w\n语句: %s", err, stmt.Text)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("读取 affectedRows 失败: %w", err)
		}
		return &RawResult{AffectedRows: affected}, nil
	}
	rows, err := queryMetadataRows(ctx, conn, stmt.Text, args...)
	if err != nil {
		return nil, err
	}
	return &RawResult{Rows: rows}, nil
}

// ExecuteRawOn executes native SQL on a named SQL source.
func (s *Store) ExecuteRawOn(ctx context.Context, source, statement string, params any, isWrite *bool) (*RawResult, error) {
	if source == "" || source == DefaultSource {
		return s.ExecuteRaw(ctx, statement, params, isWrite)
	}
	registered, ok := s.source(source)
	if !ok {
		return nil, fmt.Errorf("ERR_DATASOURCE_NOT_REGISTERED: 数据源 %q 未注册", source)
	}
	sqlSource, ok := registered.(*SQLSource)
	if !ok {
		return nil, fmt.Errorf("RAW_SQL_SOURCE_UNSUPPORTED: 数据源 %q 不是 SQL source", source)
	}
	return sqlSource.ExecuteRaw(ctx, statement, params, isWrite)
}

// NativeResult mirrors Node executeNative's {rows} envelope.
type NativeResult struct {
	Rows []map[string]any `json:"rows"`
}

// ExecuteNative executes a raw MongoDB aggregation pipeline on a registered
// Mongo source. Collection and pipeline names are passed through unchanged.
func (s *Store) ExecuteNative(ctx context.Context, source, collection string, pipeline []any, options map[string]any) (*NativeResult, error) {
	registered, ok := s.source(source)
	if !ok {
		return nil, fmt.Errorf("ERR_DATASOURCE_NOT_REGISTERED: 数据源 %q 未注册", source)
	}
	native, ok := registered.(NativeMongoSource)
	if !ok {
		return nil, fmt.Errorf("NATIVE_COMMAND_SOURCE_UNSUPPORTED: 数据源 %q 不是 Mongo；SQL 请使用 ExecuteRaw", source)
	}
	if transactionFrom(ctx) != nil && pipelineWrites(pipeline) {
		return nil, fmt.Errorf("ERR_CROSS_SOURCE_ATOMIC_WRITE: default SQL 事务中不能执行 Mongo 写管道")
	}
	if state := sourceTxFrom(ctx); state != nil && state.source != source && pipelineWrites(pipeline) {
		return nil, fmt.Errorf("ERR_CROSS_SOURCE_ATOMIC_WRITE: 事务 %q 中不能在数据源 %q 执行写管道", state.source, source)
	}
	if state := sourceTxFrom(ctx); state != nil && state.source == source {
		if binder, ok := registered.(interface {
			BindTransaction(context.Context, SourceTransaction) context.Context
		}); ok {
			ctx = binder.BindTransaction(ctx, state.tx)
		}
	}
	result, err := native.ExecuteNative(ctx, collection, pipeline, options)
	if err != nil {
		return nil, err
	}
	return &NativeResult{Rows: result.Docs}, nil
}

func pipelineWrites(pipeline []any) bool {
	for _, raw := range pipeline {
		stage, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if _, merge := stage["$merge"]; merge {
			return true
		}
		if _, out := stage["$out"]; out {
			return true
		}
	}
	return false
}
