package sqlite

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/creova-gif/chronos-sched/internal/store"
)

const maxFailureClasses = 50

// failureOutcomeTypes are the event types that constitute the task-outcome
// taxonomy for run intelligence (failures plus the ambiguity/lease classes
// that describe *why* an outcome is uncertain, not just that it failed).
var failureOutcomeTypes = []string{
	"TASK_FAILED",
	"LEASE_EXPIRED",
	"TASK_OUTCOME_AMBIGUOUS",
	"STALE_FENCING_TOKEN",
}

// tenantJoin uses LEFT JOIN + COALESCE so runs created before tenancy (or
// without an explicit assignment) roll up under the default tenant — the
// same fallback semantics as GetRunTenant.
const tenantJoin = `
LEFT JOIN run_tenants rt ON %s.run_id = rt.run_id
WHERE COALESCE(rt.tenant_id, 'default') = ?`

// normalizeErrorClass reduces a free-form error/reason string to a stable
// bucket key: first line, trimmed, capped. Deterministic and payload-free.
func normalizeErrorClass(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if len(s) > 120 {
		s = s[:120]
	}
	return s
}

type outcomePayload struct {
	Error     string `json:"error"`
	Reason    string `json:"reason"`
	WillRetry bool   `json:"will_retry"`
}

// TenantRunRollup aggregates a tenant's journal into run-status counts and a
// failure taxonomy entirely in SQLite — no sharing, no network, tenant-local
// by construction.
func (s *Store) TenantRunRollup(ctx context.Context, tenantID string) (*store.TenantRunRollup, error) {
	if !s.readOnly {
		if err := s.ensureTenantSchema(ctx); err != nil {
			return nil, err
		}
		if err := s.ensureDLQSchema(ctx); err != nil {
			return nil, err
		}
	}
	if tenantID == "" {
		tenantID = store.DefaultTenant
	}

	rollup := &store.TenantRunRollup{
		TenantID:          tenantID,
		RunsByStatus:      map[string]int64{},
		FailureEvents:     map[string]int64{},
		FailureClasses:    nil,
		DeadLetterReasons: map[string]int64{},
	}

	// Runs by status.
	rows, err := s.reader.QueryContext(ctx,
		fmt.Sprintf(`SELECT r.status, COUNT(*) FROM runs r %s GROUP BY r.status`,
			fmt.Sprintf(tenantJoin, "r")), tenantID)
	if err != nil {
		return nil, fmt.Errorf("rollup runs by status: %w", err)
	}
	for rows.Next() {
		var status string
		var n int64
		if err := rows.Scan(&status, &n); err != nil {
			rows.Close()
			return nil, err
		}
		rollup.RunsByStatus[status] = n
		rollup.RunsTotal += n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Failure-taxonomy events (aggregated in Go to keep SQL a single pass).
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(failureOutcomeTypes)), ",")
	args := make([]any, 0, len(failureOutcomeTypes)+1)
	args = append(args, tenantID)
	for _, t := range failureOutcomeTypes {
		args = append(args, t)
	}
	rows, err = s.reader.QueryContext(ctx,
		fmt.Sprintf(`SELECT e.event_type, e.task_id, e.attempt, e.payload_json
			FROM events e %s AND e.event_type IN (%s)`,
			fmt.Sprintf(tenantJoin, "e"), placeholders), args...)
	if err != nil {
		return nil, fmt.Errorf("rollup failure events: %w", err)
	}
	type classKey struct{ eventType, taskID, errClass string }
	classes := map[classKey]*store.FailureClassEntry{}
	for rows.Next() {
		var eventType, taskID, payloadJSON string
		var attempt int64
		if err := rows.Scan(&eventType, &taskID, &attempt, &payloadJSON); err != nil {
			rows.Close()
			return nil, err
		}
		rollup.FailureEvents[eventType]++

		var p outcomePayload
		if payloadJSON != "" {
			_ = json.Unmarshal([]byte(payloadJSON), &p)
		}
		errClass := p.Error
		if errClass == "" {
			errClass = p.Reason
		}
		if errClass == "" {
			errClass = eventType // ambiguity/stale-fencing events are their own class
		}
		errClass = normalizeErrorClass(errClass)

		k := classKey{eventType, taskID, errClass}
		entry, ok := classes[k]
		if !ok {
			entry = &store.FailureClassEntry{EventType: eventType, TaskID: taskID, ErrorClass: errClass}
			classes[k] = entry
		}
		entry.Count++
		if p.WillRetry {
			entry.WillRetry++
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	rollup.FailureClasses = make([]store.FailureClassEntry, 0, len(classes))
	for _, e := range classes {
		rollup.FailureClasses = append(rollup.FailureClasses, *e)
	}
	sort.Slice(rollup.FailureClasses, func(i, j int) bool {
		if rollup.FailureClasses[i].Count != rollup.FailureClasses[j].Count {
			return rollup.FailureClasses[i].Count > rollup.FailureClasses[j].Count
		}
		return rollup.FailureClasses[i].ErrorClass < rollup.FailureClasses[j].ErrorClass
	})
	if len(rollup.FailureClasses) > maxFailureClasses {
		rollup.FailureClasses = rollup.FailureClasses[:maxFailureClasses]
	}

	// Retry pressure: tasks leased more than once, and the deepest attempt.
	rows, err = s.reader.QueryContext(ctx,
		fmt.Sprintf(`SELECT e.run_id, e.task_id, MAX(e.attempt) FROM events e %s AND e.event_type = 'TASK_LEASED'
			GROUP BY e.run_id, e.task_id`,
			fmt.Sprintf(tenantJoin, "e")), tenantID)
	if err != nil {
		return nil, fmt.Errorf("rollup retries: %w", err)
	}
	for rows.Next() {
		var runID, taskID string
		var maxAttempt int64
		if err := rows.Scan(&runID, &taskID, &maxAttempt); err != nil {
			rows.Close()
			return nil, err
		}
		if maxAttempt > 1 {
			rollup.RetriedTasks++
		}
		if maxAttempt > rollup.MaxAttempt {
			rollup.MaxAttempt = maxAttempt
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	// Dead-letter reasons.
	rows, err = s.reader.QueryContext(ctx,
		fmt.Sprintf(`SELECT d.reason, COUNT(*) FROM dead_letters d %s GROUP BY d.reason`,
			fmt.Sprintf(tenantJoin, "d")), tenantID)
	if err != nil {
		return nil, fmt.Errorf("rollup dead letters: %w", err)
	}
	for rows.Next() {
		var reason string
		var n int64
		if err := rows.Scan(&reason, &n); err != nil {
			rows.Close()
			return nil, err
		}
		reason = normalizeErrorClass(reason)
		if reason == "" {
			reason = "(none)"
		}
		rollup.DeadLetterReasons[reason] += n
		rollup.DeadLetters += n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(rollup.DeadLetterReasons) == 0 {
		rollup.DeadLetterReasons = nil
	}

	return rollup, nil
}
