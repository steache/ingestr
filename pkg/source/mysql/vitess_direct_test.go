package mysql

import (
	"testing"
	"time"
)

// The direct driver path returns zero rows for wide projections on Vitess in the
// OLAP workload, so a Vitess source must always fall back to database/sql. The
// fallback must happen before any connection is touched (db is nil here).
func TestReadQueryDirectSkipsVitess(t *testing.T) {
	t.Parallel()

	s := &MySQLSource{vitessBackend: true}
	used, err := s.readQueryDirect(t.Context(), "SELECT 1", nil, nil, 0, 0, time.Now(), nil)
	if used || err != nil {
		t.Fatalf("readQueryDirect on Vitess = (%v, %v), want (false, nil)", used, err)
	}
}
