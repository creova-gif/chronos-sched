package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/creova-gif/chronos-sched/internal/engine"
	"github.com/creova-gif/chronos-sched/internal/store"
	"github.com/creova-gif/chronos-sched/internal/store/sqlite"
)

func TestReadyz_HealthySQLiteStore(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "readyz.db")
	st, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	coord := NewCoordinator(st, CoordinatorConfig{})

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	coord.handleReadyz(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d (body=%s)", rec.Code, rec.Body.String())
	}

	var resp ReadyzResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode ReadyzResponse: %v", err)
	}
	if resp.Status != "ready" {
		t.Fatalf("expected status %q, got %q", "ready", resp.Status)
	}
	if resp.ActiveRuns != 0 || resp.Workers != 0 {
		t.Fatalf("expected active_runs=0 workers=0, got active_runs=%d workers=%d", resp.ActiveRuns, resp.Workers)
	}
	if resp.Error != "" {
		t.Fatalf("expected empty error, got %q", resp.Error)
	}
}

func TestReadyz_ClosedSQLiteStoreReturns503(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "readyz-closed.db")
	st, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("st.Close: %v", err)
	}

	coord := NewCoordinator(st, CoordinatorConfig{})

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	coord.handleReadyz(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable, got %d (body=%s)", rec.Code, rec.Body.String())
	}

	var resp ReadyzResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode ReadyzResponse: %v", err)
	}
	if resp.Status != "not_ready" {
		t.Fatalf("expected status %q, got %q", "not_ready", resp.Status)
	}
	if resp.Error == "" {
		t.Fatalf("expected non-empty error when store is closed")
	}
}

type failingListRunsStore struct {
	store.JournalStore
	err error
}

func (s failingListRunsStore) ListRuns(_ context.Context, _ ...engine.RunStatus) ([]store.RunRecord, error) {
	return nil, s.err
}

func TestReadyz_StoreErrorReturns503(t *testing.T) {
	coord := NewCoordinator(failingListRunsStore{err: errors.New("db unavailable")}, CoordinatorConfig{})

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	coord.handleReadyz(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable, got %d (body=%s)", rec.Code, rec.Body.String())
	}

	var resp ReadyzResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode ReadyzResponse: %v", err)
	}
	if resp.Status != "not_ready" {
		t.Fatalf("expected status %q, got %q", "not_ready", resp.Status)
	}
	if resp.Error != "db unavailable" {
		t.Fatalf("expected error %q, got %q", "db unavailable", resp.Error)
	}
}

type failingPingStore struct {
	store.JournalStore
	err error
}

func (s failingPingStore) Ping(_ context.Context) error {
	return s.err
}

func TestReadyz_HealthCheckerErrorReturns503(t *testing.T) {
	coord := NewCoordinator(failingPingStore{err: errors.New("ping failed")}, CoordinatorConfig{})

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	coord.handleReadyz(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable, got %d (body=%s)", rec.Code, rec.Body.String())
	}

	var resp ReadyzResponse
	if err := json.NewDecoder(rec.Body).Decode(&resp); err != nil {
		t.Fatalf("decode ReadyzResponse: %v", err)
	}
	if resp.Status != "not_ready" {
		t.Fatalf("expected status %q, got %q", "not_ready", resp.Status)
	}
	if resp.Error != "ping failed" {
		t.Fatalf("expected error %q, got %q", "ping failed", resp.Error)
	}
}

// TestReadyz_ActiveRunsCountsOnlyNonTerminal verifies that the /readyz
// active_runs metric excludes terminal runs (COMPLETED, FAILED, CANCELLED)
// that remain in the coordinator's in-memory run registry.
func TestReadyz_ActiveRunsCountsOnlyNonTerminal(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "readyz.db")
	st, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	coord := NewCoordinator(st, CoordinatorConfig{
		LeaseTTL:   engine.DefaultLeaseTTL,
		ReaperTick: engine.DefaultReaperTick,
	})

	coord.mu.Lock()
	coord.runs["run-completed"] = &activeRun{state: &engine.RunState{Status: engine.RunStatusCompleted}}
	coord.runs["run-failed"] = &activeRun{state: &engine.RunState{Status: engine.RunStatusFailed}}
	coord.runs["run-cancelled"] = &activeRun{state: &engine.RunState{Status: engine.RunStatusCancelled}}
	coord.runs["run-running"] = &activeRun{state: &engine.RunState{Status: engine.RunStatusRunning}}
	coord.runs["run-paused"] = &activeRun{state: &engine.RunState{Status: engine.RunStatusPaused}}
	coord.runs["run-pending"] = &activeRun{state: &engine.RunState{Status: engine.RunStatusPending}}
	coord.mu.Unlock()

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()
	coord.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /readyz status = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	var payload ReadyzResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal /readyz: %v", err)
	}
	if payload.Status != "ready" {
		t.Fatalf("readyz status = %q, want %q", payload.Status, "ready")
	}
	if payload.ActiveRuns != 3 {
		t.Fatalf("readyz active_runs = %d, want 3 (only PENDING/RUNNING/PAUSED)", payload.ActiveRuns)
	}
}
