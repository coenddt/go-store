package gostore

import (
	"context"
	"testing"
)

func TestIntrospectSQLiteAndSchemaFromRows(t *testing.T) {
	s := newAPISchemaStore(t, []map[string]any{introspectOrderSchema(), introspectItemSchema()})
	ctx := context.Background()
	if _, err := s.db.Exec(`CREATE INDEX IF NOT EXISTS "idx_intro_status" ON "intro_orders" ("status")`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`CREATE TABLE "fk_orders" ("_id" TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`CREATE TABLE "fk_items" ("_id" TEXT PRIMARY KEY, "order_id" TEXT REFERENCES "fk_orders"("_id"))`); err != nil {
		t.Fatal(err)
	}
	rows, err := s.Introspect(ctx, "", "")
	if err != nil {
		t.Fatal(err)
	}
	foundTable := false
	foundColumn := false
	foundIndex := false
	for _, table := range rows.Tables {
		if table["name"] == "intro_orders" {
			foundTable = true
		}
	}
	for _, column := range rows.Columns {
		if column["table"] == "intro_orders" && column["name"] == "status" {
			foundColumn = true
		}
	}
	for _, index := range rows.Indexes {
		if index["name"] == "idx_intro_status" {
			foundIndex = true
		}
	}
	if !foundTable || !foundColumn || !foundIndex {
		t.Fatalf("tables=%d columns=%d indexes=%+v", len(rows.Tables), len(rows.Columns), rows.Indexes)
	}
	defs, err := SchemaFromRows(rows)
	if err != nil {
		t.Fatal(err)
	}
	byCollection := map[string]map[string]any{}
	for _, defn := range defs {
		byCollection[defn["collection"].(string)] = defn
	}
	order := byCollection["intro_orders"]
	if order == nil || order["primaryKey"] != "_id" || order["timestamps"] != false {
		t.Fatalf("order def=%+v", order)
	}
	fields := order["fields"].(map[string]any)
	if fields["status"] == nil || fields["amount"] == nil {
		t.Fatalf("fields=%+v", fields)
	}
	fkOrder := byCollection["fk_orders"]
	fkRelations := fkOrder["relations"].(map[string]any)
	reverse, _ := fkRelations["fk_items"].(map[string]any)
	if reverse == nil || reverse["type"] != "many" || reverse["localField"] != "_id" || reverse["foreignField"] != "order_id" {
		t.Fatalf("reverse relation=%+v", fkRelations)
	}
	fkItem := byCollection["fk_items"]
	forward := fkItem["relations"].(map[string]any)["fk_orders"].(map[string]any)
	if forward["type"] != "one" || forward["localField"] != "order_id" {
		t.Fatalf("forward relation=%+v", forward)
	}
	if _, err := s.Introspect(ctx, "missing_attached_db", ""); err == nil {
		t.Fatal("unknown attached database must fail")
	}
}

func introspectOrderSchema() map[string]any {
	return map[string]any{"name": "IntroOrder", "collection": "intro_orders", "idPrefix": "io", "timestamps": false, "ownerKey": "_owner",
		"fields": map[string]any{"status": "string", "amount": "int"}}
}

func introspectItemSchema() map[string]any {
	return map[string]any{"name": "IntroItem", "collection": "intro_items", "idPrefix": "ii", "timestamps": false, "ownerKey": "_owner",
		"fields": map[string]any{"orderId": "string", "title": "string"}}
}
