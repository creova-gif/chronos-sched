package runtime

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/creova-gif/chronos-sched/internal/store"
)

// handleTenantAnalytics returns the per-tenant run-intelligence rollup:
// run-status distribution, task-outcome failure taxonomy, retry pressure,
// and dead-letter reasons — computed locally over the journal. Self-scoped:
// a tenant may only read its own rollup (403 on mismatch, same guard as
// tenant dissolution), and the response carries aggregates only — no event
// payloads or timestamps — so it is safe to consume without the run-level
// evidence export.
func (c *Coordinator) handleTenantAnalytics(w http.ResponseWriter, r *http.Request) {
	target := r.PathValue("id")
	caller := TenantFromContext(r.Context())
	if caller == "" {
		caller = store.DefaultTenant
	}
	if target != caller {
		c.auditLog(r.Context(), "tenant_analytics", "denied", caller, "", target, "tenant mismatch")
		writeJSON(w, http.StatusForbidden, ErrorResponse{
			Error: fmt.Sprintf("tenant %q cannot read analytics for tenant %q", caller, target),
		})
		return
	}
	as, ok := c.store.(store.AnalyticsStore)
	if !ok {
		writeJSON(w, http.StatusNotImplemented, ErrorResponse{Error: "store does not support tenant analytics"})
		return
	}
	rollup, err := as.TenantRunRollup(r.Context(), strings.TrimSpace(target))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, ErrorResponse{Error: err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, rollup)
}
