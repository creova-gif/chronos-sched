package sqlite_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/creova-gif/chronos-sched/internal/engine"
	"github.com/creova-gif/chronos-sched/internal/store"
	"github.com/creova-gif/chronos-sched/internal/store/sqlite"
)

func seedRollupRun(t *testing.T, st *sqlite.Store, runID, status, tenant string, events []engine.Event) {
	t.Helper()
	ctx := context.Background()
	err := st.CreateRun(ctx, store.RunRecord{
		RunID:        runID,
		WorkflowName: "wf-rollup",
		WorkflowHash: "hash-1",
		WorkflowYAML: "name: wf-rollup\n",
		Status:       engine.RunStatus(status),
		CreatedAtNs:  time.Now().UnixNano(),
	}, events)
	if err != nil {
		t.Fatalf("CreateRun(%s): %v", runID, err)
	}
	if tenant != "" {
		if err := st.SetRunTenant(ctx, runID, tenant); err != nil {
			t.Fatalf("SetRunTenant(%s): %v", runID, err)
		}
	}
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func TestTenantRunRollupTaxonomy(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "rollup.db")
	st, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	// acme run: one retry-then-fail task, one lease expiry, one dead letter.
	seedRollupRun(t, st, "run-a1", "FAILED", "acme", []engine.Event{
		{RunID: "run-a1", Seq: 1, TimestampNs: 1, Type: engine.EventRunStarted},
		{RunID: "run-a1", Seq: 2, TimestampNs: 2, Type: engine.EventTaskLeased, TaskID: "fetch", Attempt: 1, FencingToken: 1, WorkerID: "w1"},
		{RunID: "run-a1", Seq: 3, TimestampNs: 3, Type: engine.EventTaskFailed, TaskID: "fetch", Attempt: 1, Payload: mustJSON(map[string]any{"error": "upstream timeout: 30s", "will_retry": true})},
		{RunID: "run-a1", Seq: 4, TimestampNs: 4, Type: engine.EventTaskLeased, TaskID: "fetch", Attempt: 2, FencingToken: 2, WorkerID: "w1"},
		{RunID: "run-a1", Seq: 5, TimestampNs: 5, Type: engine.EventTaskFailed, TaskID: "fetch", Attempt: 2, Payload: mustJSON(map[string]any{"error": "upstream timeout: 30s", "will_retry": false})},
		{RunID: "run-a1", Seq: 6, TimestampNs: 6, Type: engine.EventLeaseExpired, TaskID: "push", Attempt: 1, Payload: mustJSON(map[string]any{"reason": "worker heartbeat lost", "will_retry": true})},
		{RunID: "run-a1", Seq: 7, TimestampNs: 7, Type: engine.EventRunFailed, Payload: mustJSON(map[string]any{"reason": "task fetch exhausted retries"})},
	})
	// acme run 2: ambiguous outcome + stale fencing.
	seedRollupRun(t, st, "run-a2", "RUNNING", "acme", []engine.Event{
		{RunID: "run-a2", Seq: 1, TimestampNs: 1, Type: engine.EventRunStarted},
		{RunID: "run-a2", Seq: 2, TimestampNs: 2, Type: engine.EventTaskOutcomeAmbiguous, TaskID: "etl", Attempt: 1},
		{RunID: "run-a2", Seq: 3, TimestampNs: 3, Type: engine.EventStaleFencingToken, TaskID: "etl", Attempt: 1, Payload: mustJSON(map[string]any{"reason": "stale worker write rejected"})},
	})
	// globex run — must not leak into acme's rollup.
	seedRollupRun(t, st, "run-g1", "COMPLETED", "globex", []engine.Event{
		{RunID: "run-g1", Seq: 1, TimestampNs: 1, Type: engine.EventRunStarted},
		{RunID: "run-g1", Seq: 2, TimestampNs: 2, Type: engine.EventTaskFailed, TaskID: "x", Attempt: 1, Payload: mustJSON(map[string]any{"error": "globex-only error"})},
	})
	// unassigned run — rolls up under the default tenant.
	seedRollupRun(t, st, "run-d1", "COMPLETED", "", []engine.Event{
		{RunID: "run-d1", Seq: 1, TimestampNs: 1, Type: engine.EventRunStarted},
	})

	if err := st.RecordDeadLetter(ctx, store.DeadLetterEntry{
		RunID: "run-a1", TaskID: "fetch", WorkflowName: "wf-rollup", Attempt: 2,
		Reason: "task fetch exhausted retries", FailedAtNs: time.Now().UnixNano(),
	}); err != nil {
		t.Fatalf("RecordDeadLetter: %v", err)
	}

	rollup, err := st.TenantRunRollup(ctx, "acme")
	if err != nil {
		t.Fatalf("TenantRunRollup: %v", err)
	}

	if rollup.RunsTotal != 2 || rollup.RunsByStatus["FAILED"] != 1 || rollup.RunsByStatus["RUNNING"] != 1 {
		t.Fatalf("runs_by_status wrong: %+v", rollup.RunsByStatus)
	}
	if rollup.FailureEvents["TASK_FAILED"] != 2 || rollup.FailureEvents["LEASE_EXPIRED"] != 1 ||
		rollup.FailureEvents["TASK_OUTCOME_AMBIGUOUS"] != 1 || rollup.FailureEvents["STALE_FENCING_TOKEN"] != 1 {
		t.Fatalf("failure_events wrong: %+v", rollup.FailureEvents)
	}

	// The two identical "upstream timeout" failures group into one class.
	var timeoutClass *store.FailureClassEntry
	for i := range rollup.FailureClasses {
		if rollup.FailureClasses[i].ErrorClass == "upstream timeout: 30s" {
			timeoutClass = &rollup.FailureClasses[i]
		}
		if rollup.FailureClasses[i].ErrorClass == "globex-only error" {
			t.Fatalf("cross-tenant leak: %+v", rollup.FailureClasses[i])
		}
	}
	if timeoutClass == nil || timeoutClass.Count != 2 || timeoutClass.WillRetry != 1 || timeoutClass.TaskID != "fetch" {
		t.Fatalf("timeout class wrong: %+v", timeoutClass)
	}
	if rollup.RetriedTasks != 1 || rollup.MaxAttempt != 2 {
		t.Fatalf("retry stats wrong: retried=%d max=%d", rollup.RetriedTasks, rollup.MaxAttempt)
	}
	if rollup.DeadLetters != 1 || rollup.DeadLetterReasons["task fetch exhausted retries"] != 1 {
		t.Fatalf("dead letters wrong: %+v reasons=%+v", rollup.DeadLetters, rollup.DeadLetterReasons)
	}

	// Default tenant picks up the unassigned run only.
	def, err := st.TenantRunRollup(ctx, "default")
	if err != nil {
		t.Fatalf("TenantRunRollup(default): %v", err)
	}
	if def.RunsTotal != 1 || def.RunsByStatus["COMPLETED"] != 1 {
		t.Fatalf("default rollup wrong: %+v", def.RunsByStatus)
	}
}
