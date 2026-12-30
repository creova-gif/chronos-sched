package sqlite_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/creova-gif/chronos-sched/internal/engine"
	"github.com/creova-gif/chronos-sched/internal/store"
	"github.com/creova-gif/chronos-sched/internal/store/sqlite"
)

// seedRunScopedRows attaches one row per run-scoped table to runID so cascade
// deletes can be asserted across all of them.
func seedRunScopedRows(t *testing.T, st *sqlite.Store, runID, tenantID string) {
	t.Helper()
	ctx := context.Background()

	if err := st.SetRunTenant(ctx, runID, tenantID); err != nil {
		t.Fatalf("SetRunTenant(%s): %v", runID, err)
	}
	if _, err := st.PutArtifact(ctx, store.ArtifactRecord{
		RunID: runID, TaskID: "step1", Name: "report.bin",
		ContentType: "application/octet-stream", Data: []byte("payload"),
	}); err != nil {
		t.Fatalf("PutArtifact(%s): %v", runID, err)
	}
	if err := st.RecordDeadLetter(ctx, store.DeadLetterEntry{
		RunID: runID, TaskID: "step1", WorkflowName: "deletion-test",
		Reason: "boom", FailedAtNs: time.Now().UnixNano(),
	}); err != nil {
		t.Fatalf("RecordDeadLetter(%s): %v", runID, err)
	}
	if err := st.PutIdempotencyKey(ctx, store.IdempotencyRecord{
		TenantID: tenantID, Key: "idem-" + runID, RunID: runID,
		WorkflowHash: "hash-1", CreatedAtNs: time.Now().UnixNano(),
	}); err != nil {
		t.Fatalf("PutIdempotencyKey(%s): %v", runID, err)
	}
}

func countRows(t *testing.T, st *sqlite.Store, runID string) (events, artifacts, dlq, tenants int) {
	t.Helper()
	ctx := context.Background()

	evs, err := st.LoadRunEvents(ctx, runID)
	if err == nil {
		events = len(evs)
	}
	arts, err := st.ListRunArtifacts(ctx, runID)
	if err == nil {
		artifacts = len(arts)
	}
	dls, err := st.ListDeadLetters(ctx, true)
	if err == nil {
		for _, d := range dls {
			if d.RunID == runID {
				dlq++
			}
		}
	}
	// GetRunTenant falls back to DefaultTenant when no assignment row exists,
	// so a deleted row shows up as "default" rather than an error.
	if owner, err := st.GetRunTenant(ctx, runID); err == nil && owner != "" && owner != store.DefaultTenant {
		tenants = 1
	}
	return events, artifacts, dlq, tenants
}

func TestDeleteRunCascadeRemovesAllDerivedRows(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "deletion.db")
	st, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	seedTestRun(t, st, "run-del", "", 0, engine.RunStatusCompleted, time.Now().UnixNano(), 3)
	seedRunScopedRows(t, st, "run-del", "tenant-a")

	report, err := st.DeleteRunCascade(ctx, "run-del")
	if err != nil {
		t.Fatalf("DeleteRunCascade: %v", err)
	}
	if report.DeletedRuns != 1 || report.DeletedEvents != 3 || report.DeletedArtifacts != 1 ||
		report.DeletedDeadLetters != 1 || report.DeletedIdempotencyKeys != 1 {
		t.Fatalf("unexpected report: %+v", report)
	}

	ev, art, dlq, tenants := countRows(t, st, "run-del")
	if ev != 0 || art != 0 || dlq != 0 || tenants != 0 {
		t.Fatalf("orphan rows remain after delete: events=%d artifacts=%d dlq=%d tenants=%d", ev, art, dlq, tenants)
	}
	if _, found, err := st.GetIdempotencyKey(ctx, "tenant-a", "idem-run-del"); err != nil || found {
		t.Fatal("idempotency key for deleted run should be gone")
	}

	// Second delete is a clean 404-equivalent.
	if _, err := st.DeleteRunCascade(ctx, "run-del"); !errors.Is(err, store.ErrRunNotFound) {
		t.Fatalf("second delete error = %v, want ErrRunNotFound", err)
	}
}

func TestDeleteRunCascadeRefusesNonTerminalAndLineageParents(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "deletion-active.db")
	st, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	now := time.Now().UnixNano()
	seedTestRun(t, st, "run-live", "", 0, engine.RunStatusRunning, now, 2)
	if _, err := st.DeleteRunCascade(ctx, "run-live"); !errors.Is(err, store.ErrRunNotDeletable) {
		t.Fatalf("non-terminal delete error = %v, want ErrRunNotDeletable", err)
	}

	seedTestRun(t, st, "run-parent", "", 0, engine.RunStatusCompleted, now, 2)
	seedTestRun(t, st, "run-child", "run-parent", 1, engine.RunStatusCompleted, now, 2)
	if _, err := st.DeleteRunCascade(ctx, "run-parent"); !errors.Is(err, store.ErrRunNotDeletable) {
		t.Fatalf("lineage parent delete error = %v, want ErrRunNotDeletable", err)
	}
	// Child first, then parent succeeds.
	if _, err := st.DeleteRunCascade(ctx, "run-child"); err != nil {
		t.Fatalf("delete child: %v", err)
	}
	if _, err := st.DeleteRunCascade(ctx, "run-parent"); err != nil {
		t.Fatalf("delete parent after child: %v", err)
	}
}

func TestDeleteTenantDataDissolvesOnlyThatTenant(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "deletion-tenant.db")
	st, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	now := time.Now().UnixNano()
	seedTestRun(t, st, "run-a1", "", 0, engine.RunStatusCompleted, now, 2)
	seedTestRun(t, st, "run-a2", "", 0, engine.RunStatusFailed, now, 3)
	seedRunScopedRows(t, st, "run-a1", "acme")
	seedRunScopedRows(t, st, "run-a2", "acme")
	seedTestRun(t, st, "run-b1", "", 0, engine.RunStatusCompleted, now, 4)
	seedRunScopedRows(t, st, "run-b1", "other-co")

	report, err := st.DeleteTenantData(ctx, "acme")
	if err != nil {
		t.Fatalf("DeleteTenantData: %v", err)
	}
	if report.DeletedRuns != 2 || report.DeletedEvents != 5 || report.DeletedArtifacts != 2 ||
		report.DeletedDeadLetters != 2 || report.DeletedIdempotencyKeys != 2 {
		t.Fatalf("unexpected tenant report: %+v", report)
	}

	// acme data gone; other-co untouched.
	for _, id := range []string{"run-a1", "run-a2"} {
		ev, art, dlq, tenants := countRows(t, st, id)
		if ev+art+dlq+tenants != 0 {
			t.Fatalf("acme run %s left orphan rows", id)
		}
	}
	ev, art, dlq, tenants := countRows(t, st, "run-b1")
	if ev != 4 || art != 1 || dlq != 1 || tenants != 1 {
		t.Fatalf("other-co run damaged: events=%d artifacts=%d dlq=%d tenants=%d", ev, art, dlq, tenants)
	}
	owner, err := st.GetRunTenant(ctx, "run-b1")
	if err != nil || owner != "other-co" {
		t.Fatalf("other-co tenant assignment = %q, %v; want other-co", owner, err)
	}
}

func TestDeleteTenantDataRefusesActiveRuns(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "deletion-tenant-active.db")
	st, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	now := time.Now().UnixNano()
	seedTestRun(t, st, "run-live", "", 0, engine.RunStatusRunning, now, 2)
	seedTestRun(t, st, "run-done", "", 0, engine.RunStatusCompleted, now, 2)
	if err := st.SetRunTenant(ctx, "run-live", "acme"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetRunTenant(ctx, "run-done", "acme"); err != nil {
		t.Fatal(err)
	}

	if _, err := st.DeleteTenantData(ctx, "acme"); !errors.Is(err, store.ErrTenantHasActiveRuns) {
		t.Fatalf("active-run tenant dissolve error = %v, want ErrTenantHasActiveRuns", err)
	}
	// Nothing was deleted.
	if ev, _, _, _ := countRows(t, st, "run-done"); ev != 2 {
		t.Fatalf("refused dissolve still mutated store (events=%d)", ev)
	}
}

func TestRetentionPruneCascadesDerivedRows(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "deletion-gc.db")
	st, err := sqlite.Open(dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	base := time.Now().UnixNano()
	cutoff := base + int64(time.Hour)
	seedTestRun(t, st, "run-old", "", 0, engine.RunStatusCompleted, base, 2)
	seedRunScopedRows(t, st, "run-old", "acme")

	if _, err := st.PruneTerminalRuns(ctx, store.PruneOptions{CutoffNs: cutoff}); err != nil {
		t.Fatalf("PruneTerminalRuns: %v", err)
	}
	ev, art, dlq, tenants := countRows(t, st, "run-old")
	if ev != 0 || art != 0 || dlq != 0 || tenants != 0 {
		t.Fatalf("retention prune left orphans: events=%d artifacts=%d dlq=%d tenants=%d", ev, art, dlq, tenants)
	}
	if _, found, err := st.GetIdempotencyKey(ctx, "acme", "idem-run-old"); err != nil || found {
		t.Fatal("retention prune left idempotency key orphan")
	}
}
