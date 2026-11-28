// Package detailstore verifies the DuckDB constructor contract with and without CGO.
package detailstore

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestNewDuckDBStoreCGOContract(t *testing.T) {
	path := filepath.Join(t.TempDir(), "analysis.duckdb")
	store, err := NewDuckDBStore(path, DefaultBatchFlushRows)
	if err == nil {
		t.Cleanup(func() { _ = store.Close() })
		return
	}
	if !errors.Is(err, ErrDuckDBRequiresCGO) {
		t.Fatalf("NewDuckDBStore: %v, want success or ErrDuckDBRequiresCGO", err)
	}
}
