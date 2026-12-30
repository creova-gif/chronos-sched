package store

import "context"

// FailureClassEntry is one outcome bucket in a tenant failure rollup: how many
// events of a given type hit the same task with the same normalized error
// class, and how many of those were retryable.
type FailureClassEntry struct {
	EventType  string `json:"event_type"`
	TaskID     string `json:"task_id"`
	ErrorClass string `json:"error_class"`
	Count      int64  `json:"count"`
	WillRetry  int64  `json:"will_retry"`
}

// TenantRunRollup is a per-tenant, local-only run-intelligence summary built
// from journal events: run status distribution, task-outcome classes
// (failures, lease expirations, ambiguous outcomes, stale fencing), retry
// pressure, and dead-letter reasons. It is deliberately aggregate-only — no
// payloads, no timestamps — so it can power per-tenant failure taxonomy
// research (MOAT-RUN-INTEL M1) without sharing raw execution data.
type TenantRunRollup struct {
	TenantID          string              `json:"tenant_id"`
	RunsTotal         int64               `json:"runs_total"`
	RunsByStatus      map[string]int64    `json:"runs_by_status"`
	FailureEvents     map[string]int64    `json:"failure_events"`
	FailureClasses    []FailureClassEntry `json:"failure_classes"`
	RetriedTasks      int64               `json:"retried_tasks"`
	MaxAttempt        int64               `json:"max_attempt"`
	DeadLetters       int64               `json:"dead_letters"`
	DeadLetterReasons map[string]int64    `json:"dead_letter_reasons,omitempty"`
}

// AnalyticsStore is an optional JournalStore extension for tenant-scoped
// run-intelligence rollups computed over the journal.
type AnalyticsStore interface {
	TenantRunRollup(ctx context.Context, tenantID string) (*TenantRunRollup, error)
}
