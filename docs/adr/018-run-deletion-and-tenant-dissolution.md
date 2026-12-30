# ADR-018: Run Deletion, Tenant Dissolution & Privileged-Action Audit Coverage

- **Status:** Accepted
- **Owner:** Justin Mafie

## Context

The ISO 27001 readiness pass (`docs/compliance/GAP_ANALYSIS.md`) surfaced two
real product gaps in the data lifecycle:

1. **No erasure path.** Runs could be submitted, executed, exported, and
   retention-pruned by age — but there was no way to delete a specific run on
   demand, and no way to dissolve a tenant at all. Tenant creation was
   implicit (first `X-Chronos-Tenant` request), yet tenant *offboarding* had
   no counterpart, leaving orphaned journals, artifacts, dead letters, and
   idempotency keys indefinitely. Right-to-erasure and contractual
   data-residency obligations were unimplementable.
2. **Partial privilege audit.** Security-audit records (`audit=true` slog)
   covered only four actions: `tenant_access` denials, `task_approval`,
   `dlq_requeue`, and `auth_bearer` denials. Every other control-plane
   mutation — workflow submit, pause/resume/cancel, fork, merge, worker
   drain, artifact writes — was unaudited, so a forensics pass could not
   reconstruct who changed execution state.

Additionally, `PruneTerminalRuns` deleted only `events` and `runs` rows,
orphaning `task_artifacts`, `dead_letters`, `run_tenants`, and
`idempotency_keys` rows for pruned runs.

## Decision

**Store-level cascade deletion as a store extension, HTTP-exposed with
tenant scoping and explicit confirmation.**

- `store.DeletionStore` adds `DeleteRunCascade` and `DeleteTenantData`,
  implemented on the SQLite store inside a single writer transaction each —
  a partially-deleted run is impossible; either the full cascade (events,
  task_artifacts, dead_letters, idempotency_keys, run_tenants, runs)
  commits or nothing does.
- **Terminal-only deletion.** `DELETE /v1/runs/{id}` refuses non-terminal
  runs with 409 — an in-flight execution cannot be silently vaporized while
  workers still append events for it. Cancel first, then delete.
- **Lineage protection.** A run with existing `parent_run_id` descendants
  returns 409, matching `PruneTerminalRuns`'s fix-point protection: lineage
  is append-only from the journal's perspective and cannot be orphaned
  mid-chain.
- **Self-service tenant dissolution.** `DELETE /v1/tenants/{id}?confirm={id}`
  requires the path tenant to equal the request's `X-Chronos-Tenant` context
  (403 otherwise) and a matching `confirm` query parameter (400 otherwise).
  Refuses with 409 while the tenant owns non-terminal runs. Bearer-token
  auth has no admin role, so self-dissolution is the only safe authorization
  model; platform-level offboarding is performed out-of-band by the operator
  on the deployment (documented in the compliance evidence index).
- **Audit coverage of every privileged mutation.** `c.auditLog` now fires on
  `workflow_submit`, `run_pause`/`run_resume`/`run_cancel`, `run_fork`,
  `run_merge`, `worker_drain`, `artifact_put`, `run_delete`, and
  `tenant_dissolve` — including denied outcomes (`WARN` level) so refused
  attempts are themselves evidence. Dataplane worker calls (register,
  heartbeat, poll, task lifecycle) are deliberately unaudited: they are
  high-frequency protocol traffic, already behind bearer auth, and auditing
  them would drown the security signal.
- **Retention cascade fix.** `PruneTerminalRuns` now deletes the same
  run-scoped rows (artifacts, dead letters, tenant rows, idempotency keys),
  closing the orphan leak. Schema ensures run *before* the write transaction
  — the writer pool is a single connection, so `CREATE TABLE IF NOT EXISTS`
  inside the tx would deadlock.

## CLI

- `chronos workflow delete <run_id>` → `DELETE /v1/runs/{id}`; prints the
  per-table deletion report.
- `chronos tenant offboard --tenant <id> --confirm` →
  `DELETE /v1/tenants/{id}?confirm={id}`; refuses without `--confirm`.

## Consequences

- Right-to-erasure and tenant offboarding are implementable, tested, and
  audited end-to-end.
- Every privileged control-plane action now produces a security-audit
  record; `docs/compliance/EVIDENCE_INDEX.md` maps these to A.8.15/A.8.16.
- Deleted-run data is unrecoverable by design; operators needing a copy must
  `chronos export` first (documented in POLICIES data-retention section).
- The `default` tenant can dissolve itself like any other; nothing special
  protects it — acceptable because the coordinator is deployment-scoped and
  an operator who can delete `default` can equally delete the DB file.
