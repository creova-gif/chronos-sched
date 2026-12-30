package runtime

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/creova-gif/chronos-sched/internal/store"
)

// handleDeleteRun deletes a terminal run and all derived data (events,
// artifacts, dead letters, tenant assignment, idempotency keys). Tenant-scoped:
// a run owned by another tenant returns 404, identical to a missing run.
// Non-terminal runs and runs with lineage descendants return 409.
func (c *Coordinator) handleDeleteRun(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	if !c.authorizeRunTenant(w, r, runID) {
		return
	}
	ds, ok := c.store.(store.DeletionStore)
	if !ok {
		writeJSON(w, http.StatusNotImplemented, ErrorResponse{Error: "store does not support run deletion"})
		return
	}

	report, err := ds.DeleteRunCascade(r.Context(), runID)
	if err != nil {
		tenantID := TenantFromContext(r.Context())
		switch {
		case errors.Is(err, store.ErrRunNotFound):
			writeJSON(w, http.StatusNotFound, ErrorResponse{Error: store.ErrRunNotFound.Error()})
		case errors.Is(err, store.ErrRunNotDeletable):
			c.auditLog(r.Context(), "run_delete", "denied", tenantID, runID, "", err.Error())
			writeJSON(w, http.StatusConflict, ErrorResponse{Error: err.Error()})
		default:
			writeJSON(w, http.StatusInternalServerError, ErrorResponse{Error: err.Error()})
		}
		return
	}
	c.auditLog(r.Context(), "run_delete", "ok", TenantFromContext(r.Context()), runID, "",
		fmt.Sprintf("events=%d artifacts=%d dead_letters=%d", report.DeletedEvents, report.DeletedArtifacts, report.DeletedDeadLetters))
	writeJSON(w, http.StatusOK, report)
}

// handleDeleteTenant dissolves a tenant: cascade-deletes every run it owns
// plus its idempotency keys. A tenant may only dissolve itself — the path
// tenant must equal the request's X-Chronos-Tenant context — and must pass
// ?confirm=<tenant_id> to guard against accidental invocation. Refuses with
// 409 while non-terminal runs remain.
func (c *Coordinator) handleDeleteTenant(w http.ResponseWriter, r *http.Request) {
	target, err := ValidateTenantID(r.PathValue("id"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{Error: err.Error()})
		return
	}
	caller := TenantFromContext(r.Context())

	if target != caller {
		c.auditLog(r.Context(), "tenant_dissolve", "denied", caller, "", "",
			fmt.Sprintf("target=%s reason=cross-tenant", target))
		writeJSON(w, http.StatusForbidden, ErrorResponse{Error: "a tenant may only dissolve itself"})
		return
	}
	if confirm := r.URL.Query().Get("confirm"); confirm != target {
		writeJSON(w, http.StatusBadRequest, ErrorResponse{
			Error: fmt.Sprintf("tenant dissolution requires ?confirm=%s", target),
		})
		return
	}

	ds, ok := c.store.(store.DeletionStore)
	if !ok {
		writeJSON(w, http.StatusNotImplemented, ErrorResponse{Error: "store does not support tenant deletion"})
		return
	}
	report, err := ds.DeleteTenantData(r.Context(), target)
	if err != nil {
		if errors.Is(err, store.ErrTenantHasActiveRuns) {
			c.auditLog(r.Context(), "tenant_dissolve", "denied", caller, "", "", err.Error())
			writeJSON(w, http.StatusConflict, ErrorResponse{Error: err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, ErrorResponse{Error: err.Error()})
		return
	}
	c.auditLog(r.Context(), "tenant_dissolve", "ok", caller, "", "",
		fmt.Sprintf("runs=%d events=%d artifacts=%d", report.DeletedRuns, report.DeletedEvents, report.DeletedArtifacts))
	writeJSON(w, http.StatusOK, report)
}
