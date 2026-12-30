package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/creova-gif/chronos-sched/internal/engine"
	"github.com/creova-gif/chronos-sched/internal/store"
)

var _ store.DeletionStore = (*Store)(nil)

// ensureDeletionSchemas materializes every lazily-created table the cascade
// touches so DELETE statements never hit a missing table on a fresh database.
func (s *Store) ensureDeletionSchemas(ctx context.Context) error {
	for _, ensure := range []func(context.Context) error{
		s.ensureTenantSchema,
		s.ensureArtifactsSchema,
		s.ensureDLQSchema,
		s.ensureIdempotencySchema,
	} {
		if err := ensure(ctx); err != nil {
			return err
		}
	}
	return nil
}

// deleteRunScopedRowsTx removes every row derived from runID across the
// run-scoped tables, then the run row itself. Returns per-table counts.
func deleteRunScopedRowsTx(ctx context.Context, tx *sql.Tx, runID string) (ev, art, dlq, idem int64, err error) {
	type stmt struct {
		query string
		dest  *int64
	}
	stmts := []stmt{
		{`DELETE FROM task_artifacts WHERE run_id = ?`, &art},
		{`DELETE FROM dead_letters WHERE run_id = ?`, &dlq},
		{`DELETE FROM idempotency_keys WHERE run_id = ?`, &idem},
		{`DELETE FROM events WHERE run_id = ?`, &ev},
		{`DELETE FROM run_tenants WHERE run_id = ?`, nil},
	}
	for _, st := range stmts {
		res, qerr := tx.ExecContext(ctx, st.query, runID)
		if qerr != nil {
			return 0, 0, 0, 0, fmt.Errorf("cascade delete run %q: %w", runID, qerr)
		}
		if st.dest != nil {
			n, qerr := res.RowsAffected()
			if qerr != nil {
				return 0, 0, 0, 0, qerr
			}
			*st.dest = n
		}
	}
	return ev, art, dlq, idem, nil
}

// DeleteRunCascade atomically removes a terminal run and all derived data.
// Non-terminal runs and runs with existing lineage descendants are refused.
func (s *Store) DeleteRunCascade(ctx context.Context, runID string) (store.RunDeletionReport, error) {
	if s.readOnly {
		return store.RunDeletionReport{}, store.ErrStoreReadOnly
	}
	if err := s.ensureDeletionSchemas(ctx); err != nil {
		return store.RunDeletionReport{}, err
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return store.RunDeletionReport{}, fmt.Errorf("begin delete tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var status string
	err = tx.QueryRowContext(ctx, `SELECT status FROM runs WHERE run_id = ?`, runID).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return store.RunDeletionReport{}, store.ErrRunNotFound
	}
	if err != nil {
		return store.RunDeletionReport{}, fmt.Errorf("load run %q for delete: %w", runID, err)
	}
	if !isTerminalStatus(engine.RunStatus(status)) {
		return store.RunDeletionReport{}, fmt.Errorf("%w: run %q has status %q; cancel or finish it first",
			store.ErrRunNotDeletable, runID, status)
	}

	var descendants int
	if err := tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM runs WHERE parent_run_id = ?`, runID).Scan(&descendants); err != nil {
		return store.RunDeletionReport{}, fmt.Errorf("check descendants of run %q: %w", runID, err)
	}
	if descendants > 0 {
		return store.RunDeletionReport{}, fmt.Errorf("%w: run %q has %d lineage descendants; delete them first",
			store.ErrRunNotDeletable, runID, descendants)
	}

	ev, art, dlq, idem, err := deleteRunScopedRowsTx(ctx, tx, runID)
	if err != nil {
		return store.RunDeletionReport{}, err
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM runs WHERE run_id = ?`, runID)
	if err != nil {
		return store.RunDeletionReport{}, fmt.Errorf("delete run %q: %w", runID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return store.RunDeletionReport{}, err
	}

	if err := tx.Commit(); err != nil {
		return store.RunDeletionReport{}, fmt.Errorf("commit delete tx: %w", err)
	}

	return store.RunDeletionReport{
		RunID:                  runID,
		DeletedEvents:          ev,
		DeletedArtifacts:       art,
		DeletedDeadLetters:     dlq,
		DeletedIdempotencyKeys: idem,
		DeletedRuns:            int(n),
	}, nil
}

// DeleteTenantData dissolves a tenant by cascade-deleting every run it owns
// plus its idempotency keys. It refuses while non-terminal runs remain so an
// in-flight execution cannot silently vanish mid-dissolve.
func (s *Store) DeleteTenantData(ctx context.Context, tenantID string) (store.TenantDeletionReport, error) {
	if s.readOnly {
		return store.TenantDeletionReport{}, store.ErrStoreReadOnly
	}
	if tenantID == "" {
		tenantID = store.DefaultTenant
	}
	if err := s.ensureDeletionSchemas(ctx); err != nil {
		return store.TenantDeletionReport{}, err
	}

	tx, err := s.writer.BeginTx(ctx, nil)
	if err != nil {
		return store.TenantDeletionReport{}, fmt.Errorf("begin tenant delete tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `
		SELECT r.run_id, r.status FROM runs r
		JOIN run_tenants t ON t.run_id = r.run_id
		WHERE t.tenant_id = ?`, tenantID)
	if err != nil {
		return store.TenantDeletionReport{}, fmt.Errorf("list runs for tenant %q: %w", tenantID, err)
	}
	var runIDs []string
	active := 0
	for rows.Next() {
		var id, status string
		if err := rows.Scan(&id, &status); err != nil {
			_ = rows.Close()
			return store.TenantDeletionReport{}, err
		}
		runIDs = append(runIDs, id)
		if !isTerminalStatus(engine.RunStatus(status)) {
			active++
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return store.TenantDeletionReport{}, err
	}
	_ = rows.Close()

	if active > 0 {
		return store.TenantDeletionReport{}, fmt.Errorf("%w: tenant %q owns %d non-terminal runs; cancel or finish them first",
			store.ErrTenantHasActiveRuns, tenantID, active)
	}

	report := store.TenantDeletionReport{TenantID: tenantID}
	for _, runID := range runIDs {
		ev, art, dlq, idem, err := deleteRunScopedRowsTx(ctx, tx, runID)
		if err != nil {
			return store.TenantDeletionReport{}, err
		}
		report.DeletedEvents += ev
		report.DeletedArtifacts += art
		report.DeletedDeadLetters += dlq
		report.DeletedIdempotencyKeys += idem
	}

	if len(runIDs) > 0 {
		placeholders := make([]string, len(runIDs))
		args := make([]any, len(runIDs))
		for i, id := range runIDs {
			placeholders[i] = "?"
			args[i] = id
		}
		res, err := tx.ExecContext(ctx,
			`DELETE FROM runs WHERE run_id IN (`+strings.Join(placeholders, ",")+`)`, args...)
		if err != nil {
			return store.TenantDeletionReport{}, fmt.Errorf("delete tenant %q runs: %w", tenantID, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return store.TenantDeletionReport{}, err
		}
		report.DeletedRuns = int(n)
	}

	res, err := tx.ExecContext(ctx, `DELETE FROM idempotency_keys WHERE tenant_id = ?`, tenantID)
	if err != nil {
		return store.TenantDeletionReport{}, fmt.Errorf("delete tenant %q idempotency keys: %w", tenantID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return store.TenantDeletionReport{}, err
	}
	report.DeletedIdempotencyKeys += n
	report.DeletedRunIDs = runIDs

	if err := tx.Commit(); err != nil {
		return store.TenantDeletionReport{}, fmt.Errorf("commit tenant delete tx: %w", err)
	}
	return report, nil
}
