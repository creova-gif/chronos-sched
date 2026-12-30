package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/creova-gif/chronos-sched/internal/engine"
	"github.com/creova-gif/chronos-sched/internal/store"
	"github.com/creova-gif/chronos-sched/internal/store/sqlite"
)

const deleteTestYAML = `name: delete-test
tasks:
  - id: step1
    handler: sim
`

func seedTerminalRun(t *testing.T, st *sqlite.Store, runID, tenant string, status engine.RunStatus) {
	t.Helper()
	ctx := context.Background()
	err := st.CreateRun(ctx, store.RunRecord{
		RunID:        runID,
		WorkflowName: "delete-test",
		WorkflowHash: "hash-x",
		WorkflowYAML: deleteTestYAML,
		Status:       status,
		CreatedAtNs:  time.Now().UnixNano(),
	}, []engine.Event{{
		RunID: runID, Seq: 1, TimestampNs: time.Now().UnixNano(), Type: engine.EventRunStarted,
	}})
	if err != nil {
		t.Fatalf("CreateRun(%s): %v", runID, err)
	}
	if err := st.SetRunTenant(ctx, runID, tenant); err != nil {
		t.Fatalf("SetRunTenant(%s): %v", runID, err)
	}
}

func newDeleteTestCoordinator(t *testing.T) (*Coordinator, *sqlite.Store) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "delete-http.db")
	st, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return NewCoordinator(st, CoordinatorConfig{}), st
}

func doDelete(t *testing.T, handler http.Handler, path, tenant string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodDelete, path, nil)
	if tenant != "" {
		req.Header.Set(HeaderTenant, tenant)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestDeleteRunEndpoint(t *testing.T) {
	coord, st := newDeleteTestCoordinator(t)
	handler := coord.Handler()

	seedTerminalRun(t, st, "run-done", "alpha", engine.RunStatusCompleted)
	seedTerminalRun(t, st, "run-live", "alpha", engine.RunStatusRunning)

	t.Run("deletes terminal run with cascade report", func(t *testing.T) {
		rec := doDelete(t, handler, "/v1/runs/run-done", "alpha")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (%s)", rec.Code, rec.Body.String())
		}
		var report store.RunDeletionReport
		if err := json.NewDecoder(rec.Body).Decode(&report); err != nil {
			t.Fatalf("decode report: %v", err)
		}
		if report.RunID != "run-done" || report.DeletedRuns != 1 || report.DeletedEvents != 1 {
			t.Fatalf("unexpected report: %+v", report)
		}
	})

	t.Run("non-terminal run returns 409", func(t *testing.T) {
		rec := doDelete(t, handler, "/v1/runs/run-live", "alpha")
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409 (%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("cross-tenant delete returns 404", func(t *testing.T) {
		rec := doDelete(t, handler, "/v1/runs/run-live", "beta")
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404 (%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("deleted run is gone", func(t *testing.T) {
		rec := doDelete(t, handler, "/v1/runs/run-done", "alpha")
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404 (%s)", rec.Code, rec.Body.String())
		}
	})
}

func TestDeleteTenantEndpoint(t *testing.T) {
	coord, st := newDeleteTestCoordinator(t)
	handler := coord.Handler()

	seedTerminalRun(t, st, "run-a1", "acme", engine.RunStatusCompleted)
	seedTerminalRun(t, st, "run-a2", "acme", engine.RunStatusFailed)
	seedTerminalRun(t, st, "run-b1", "globex", engine.RunStatusCompleted)

	t.Run("rejects missing confirm", func(t *testing.T) {
		rec := doDelete(t, handler, "/v1/tenants/acme", "acme")
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("rejects cross-tenant dissolve", func(t *testing.T) {
		rec := doDelete(t, handler, "/v1/tenants/acme?confirm=acme", "globex")
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403 (%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("dissolves tenant and leaves others intact", func(t *testing.T) {
		rec := doDelete(t, handler, "/v1/tenants/acme?confirm=acme", "acme")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (%s)", rec.Code, rec.Body.String())
		}
		var report store.TenantDeletionReport
		if err := json.NewDecoder(rec.Body).Decode(&report); err != nil {
			t.Fatalf("decode report: %v", err)
		}
		if report.DeletedRuns != 2 || report.DeletedEvents != 2 {
			t.Fatalf("unexpected report: %+v", report)
		}
		// globex run still reachable.
		req := httptest.NewRequest(http.MethodGet, "/v1/runs/run-b1", nil)
		req.Header.Set(HeaderTenant, "globex")
		get := httptest.NewRecorder()
		handler.ServeHTTP(get, req)
		if get.Code != http.StatusOK {
			t.Fatalf("globex run after acme dissolve = %d, want 200 (%s)", get.Code, get.Body.String())
		}
	})

	t.Run("refuses dissolve while runs are active", func(t *testing.T) {
		seedTerminalRun(t, st, "run-live", "initech", engine.RunStatusRunning)
		rec := doDelete(t, handler, "/v1/tenants/initech?confirm=initech", "initech")
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409 (%s)", rec.Code, rec.Body.String())
		}
	})
}
