package store

import (
	"context"
	"errors"
)

// ErrRunNotDeletable is returned when a run cannot be deleted because it is
// not in a terminal state or still has lineage descendants referencing it.
var ErrRunNotDeletable = errors.New("run not deletable")

// ErrTenantHasActiveRuns is returned when a tenant dissolution is attempted
// while the tenant still owns non-terminal runs. Cancel or finish them first.
var ErrTenantHasActiveRuns = errors.New("tenant has non-terminal runs")

// RunDeletionReport summarizes the rows removed by a DeleteRunCascade call.
type RunDeletionReport struct {
	RunID                  string `json:"run_id"`
	DeletedEvents          int64  `json:"deleted_events"`
	DeletedArtifacts       int64  `json:"deleted_artifacts"`
	DeletedDeadLetters     int64  `json:"deleted_dead_letters"`
	DeletedIdempotencyKeys int64  `json:"deleted_idempotency_keys"`
	DeletedRuns            int    `json:"deleted_runs"`
}

// TenantDeletionReport summarizes the rows removed by a DeleteTenantData call.
type TenantDeletionReport struct {
	TenantID               string   `json:"tenant_id"`
	DeletedRuns            int      `json:"deleted_runs"`
	DeletedEvents          int64    `json:"deleted_events"`
	DeletedArtifacts       int64    `json:"deleted_artifacts"`
	DeletedDeadLetters     int64    `json:"deleted_dead_letters"`
	DeletedIdempotencyKeys int64    `json:"deleted_idempotency_keys"`
	DeletedRunIDs          []string `json:"deleted_run_ids,omitempty"`
}

// DeletionStore is an optional JournalStore extension for right-to-erasure and
// tenant offboarding. Implementations must delete atomically so a partially
// deleted run cannot leave orphaned events, artifacts, or dead letters.
type DeletionStore interface {
	// DeleteRunCascade removes a terminal run and all data derived from it:
	// events, task artifacts, dead letters, run-tenant assignment, and
	// idempotency records pointing at the run. It refuses runs that are not
	// terminal (ErrRunNotDeletable) and runs that still have lineage
	// descendants (ErrRunNotDeletable), matching retention pruning semantics.
	DeleteRunCascade(ctx context.Context, runID string) (RunDeletionReport, error)

	// DeleteTenantData dissolves a tenant: every run owned by tenantID is
	// cascade-deleted and the tenant's idempotency keys are removed. It
	// refuses while the tenant owns non-terminal runs (ErrTenantHasActiveRuns).
	DeleteTenantData(ctx context.Context, tenantID string) (TenantDeletionReport, error)
}
