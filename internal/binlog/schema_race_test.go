package binlog

import (
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"binlogviz/internal/schemacatalog"
)

func TestParallelParseWithSchemaDefinition(t *testing.T) {
	const fixture = "testdata/mysql-8.0.46-hot-rows-minimal.binlog"
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	second := filepath.Join(t.TempDir(), "second.binlog")
	if err := os.WriteFile(second, data, 0o600); err != nil {
		t.Fatal(err)
	}
	compressed := compressFixturePayload(t, fixture)
	catalog := schemacatalog.New("")
	catalog.LoadFile(`
		CREATE TABLE Shop.Counters (label VARCHAR(32), id INT UNSIGNED PRIMARY KEY, n INT);
		CREATE TABLE shop.inventory (sku VARCHAR(16), wh INT, qty INT, PRIMARY KEY (sku, wh));
	`)
	p := &parser{}
	p.SetFlashSchemaResolver(catalog)

	start := make(chan struct{})
	var workers sync.WaitGroup
	for _, path := range []string{fixture, second, compressed} {
		workers.Go(func() {
			<-start
			keys := make(map[string][]string)
			err := p.ParseFilesWithProgress([]string{path}, nil, func(raw RawEvent) error {
				if raw.EventType != kindUpdateRows && raw.EventType != kindDeleteRows {
					return nil
				}
				if fromSchema := raw.Table != "heap"; raw.RowKeysFromSchema != fromSchema {
					t.Errorf("%s %s %s keys = %v (from schema: %v), want schema attribution %v", path, raw.Table, raw.EventType, raw.RowKeys, raw.RowKeysFromSchema, fromSchema)
				}
				keys[raw.EventType] = append(keys[raw.EventType], raw.RowKeys...)
				return nil
			})
			if err != nil {
				t.Errorf("parse %s: %v", path, err)
			}
			if updates := keys[kindUpdateRows]; !slices.Contains(updates, "id=7") || !slices.Contains(updates, "sku=BOLT, wh=1") {
				t.Errorf("%s update keys = %v, want keys for counters and inventory", path, updates)
			}
			if deletes := keys[kindDeleteRows]; !slices.Equal(deletes, []string{"id=9"}) {
				t.Errorf("%s delete keys = %v, want [id=9]", path, deletes)
			}
		})
	}
	close(start)
	workers.Wait()

	if res := catalog.Peek("shop", "counters"); res.Kind != schemacatalog.Fold || res.FileTable != "Shop.Counters" {
		t.Errorf("case-folded definition = %+v, want Shop.Counters", res)
	}
}
