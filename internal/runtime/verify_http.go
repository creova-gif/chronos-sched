package runtime

import (
	"errors"
	"net/http"

	"github.com/creova-gif/chronos-sched/internal/export"
	"github.com/creova-gif/chronos-sched/internal/store"
)

// handleVerifyRun verifies the live journal of a run and returns a
// VerificationReport identical in shape to `chronos verify` output. The report
// is the verdict: the endpoint returns 200 whenever verification could run,
// and per-check booleans plus errors[] carry the result (matching the L0–L4
// layered contract in docs/spec/FLIGHT_BUNDLE_V1.md). The journal holds no
// signature, so signature_checked is always false here — provenance is a
// bundle-level property verified offline or via `chronos verify` on an
// exported, signed bundle.
func (c *Coordinator) handleVerifyRun(w http.ResponseWriter, r *http.Request) {
	runID := r.PathValue("id")
	if !c.authorizeRunTenant(w, r, runID) {
		return
	}
	bundle, err := export.ExportBundle(r.Context(), c.store, runID)
	if err != nil {
		if errors.Is(err, store.ErrRunNotFound) {
			writeJSON(w, http.StatusNotFound, ErrorResponse{Error: store.ErrRunNotFound.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, ErrorResponse{Error: err.Error()})
		return
	}
	report, err := export.InspectBundle(bundle, nil)
	if report == nil {
		writeJSON(w, http.StatusInternalServerError, ErrorResponse{Error: "verification produced no report"})
		return
	}
	_ = err // verdict is carried by the report, not the HTTP status
	writeJSON(w, http.StatusOK, report)
}
