package runtime

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/creova-gif/chronos-sched/internal/export"
	"github.com/creova-gif/chronos-sched/internal/store/sqlite"
)

const verifyTestYAML = `name: verify-test
tasks:
  - id: step1
    handler: sim
`

func newVerifyTestCoordinator(t *testing.T) *Coordinator {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "verify-http.db")
	st, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("sqlite.Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return NewCoordinator(st, CoordinatorConfig{})
}

func doVerify(t *testing.T, handler http.Handler, runID, tenant string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/v1/runs/"+runID+"/verify", nil)
	if tenant != "" {
		req.Header.Set(HeaderTenant, tenant)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestHandleVerifyRunValidJournal(t *testing.T) {
	coord := newVerifyTestCoordinator(t)
	resp, err := coord.SubmitWorkflow(t.Context(), SubmitWorkflowRequest{WorkflowYAML: verifyTestYAML})
	if err != nil {
		t.Fatalf("SubmitWorkflow: %v", err)
	}

	rec := doVerify(t, coord.Handler(), resp.RunID, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var report export.VerificationReport
	if err := json.Unmarshal(rec.Body.Bytes(), &report); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if !report.ChecksumValid || !report.WorkflowHashValid || !report.ReplayValid {
		t.Fatalf("expected all checks valid, got %+v", report)
	}
	if report.RunID != resp.RunID || report.FormatVersion != export.FormatVersionV1 {
		t.Fatalf("unexpected report identity: %+v", report)
	}
	if report.SignatureChecked {
		t.Fatalf("journal holds no signature; signature_checked must be false")
	}
	if len(report.Errors) != 0 {
		t.Fatalf("unexpected errors: %v", report.Errors)
	}
}

func TestHandleVerifyRunFailedCheckReturnsReport(t *testing.T) {
	coord, st := newDeleteTestCoordinator(t)
	// A stored workflow_hash that disagrees with the parsed DAG must surface as
	// workflow_hash_valid=false in the report, not an HTTP error.
	seedTerminalRun(t, st, "run-badhash", "default", "COMPLETED")

	rec := doVerify(t, coord.Handler(), "run-badhash", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var report export.VerificationReport
	if err := json.Unmarshal(rec.Body.Bytes(), &report); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if report.WorkflowHashValid {
		t.Fatalf("expected workflow_hash_valid=false, got %+v", report)
	}
	if len(report.Errors) == 0 {
		t.Fatalf("expected errors to describe the failed check")
	}
}

func TestHandleVerifyRunNotFound(t *testing.T) {
	coord := newVerifyTestCoordinator(t)
	rec := doVerify(t, coord.Handler(), "run-missing", "")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestHandleVerifyRunCrossTenant(t *testing.T) {
	coord, st := newDeleteTestCoordinator(t)
	seedTerminalRun(t, st, "run-tenant-x", "tenant-x", "COMPLETED")

	// A different tenant must see 404 — identical to a missing run.
	rec := doVerify(t, coord.Handler(), "run-tenant-x", "tenant-y")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	// The owning tenant gets the report (checksum fails on the synthetic hash
	// but the endpoint still returns the report).
	rec = doVerify(t, coord.Handler(), "run-tenant-x", "tenant-x")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
}
