package runtime

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/creova-gif/chronos-sched/internal/store"
	"github.com/creova-gif/chronos-sched/internal/store/sqlite"
)

func newRollupTestCoordinator(t *testing.T) (*Coordinator, *sqlite.Store) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "rollup-http.db")
	st, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return NewCoordinator(st, CoordinatorConfig{}), st
}

func doTenantAnalytics(t *testing.T, handler http.Handler, tenant, callerTenant string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/v1/tenants/"+tenant+"/analytics", nil)
	if callerTenant != "" {
		req.Header.Set(HeaderTenant, callerTenant)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestHandleTenantAnalyticsSelfScope(t *testing.T) {
	coord, st := newRollupTestCoordinator(t)
	seedTerminalRun(t, st, "run-acme-rollup", "acme", "COMPLETED")

	rec := doTenantAnalytics(t, coord.Handler(), "acme", "acme")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var rollup store.TenantRunRollup
	if err := json.Unmarshal(rec.Body.Bytes(), &rollup); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if rollup.TenantID != "acme" || rollup.RunsTotal != 1 || rollup.RunsByStatus["COMPLETED"] != 1 {
		t.Fatalf("unexpected rollup: %+v", rollup)
	}
}

func TestHandleTenantAnalyticsCrossTenantDenied(t *testing.T) {
	coord, _ := newRollupTestCoordinator(t)

	rec := doTenantAnalytics(t, coord.Handler(), "acme", "globex")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestHandleTenantAnalyticsDefaultSelfScope(t *testing.T) {
	coord, st := newRollupTestCoordinator(t)
	seedTerminalRun(t, st, "run-default-rollup", "default", "COMPLETED")

	// No X-Chronos-Tenant header → caller is "default".
	rec := doTenantAnalytics(t, coord.Handler(), "default", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var rollup store.TenantRunRollup
	if err := json.Unmarshal(rec.Body.Bytes(), &rollup); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if rollup.TenantID != "default" || rollup.RunsTotal != 1 {
		t.Fatalf("unexpected rollup: %+v", rollup)
	}
}
