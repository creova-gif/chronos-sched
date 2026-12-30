# ISO 27001:2022 Gap Analysis — ChronosSched

- **Standard:** ISO/IEC 27001:2022 (clauses 4–10 + Annex A)
- **Scope evaluated:** the `chronos-sched` product and the team operating it
- **Date:** 2026-12-29
- **Method:** evidence-based — every claim cites a shipped artifact (file,
  endpoint, test, or CI job). Intent without an artifact is marked as a gap.

## Clause-by-clause findings

| Clause | Requirement | Status | Evidence / Gap |
|--------|-------------|--------|----------------|
| 4 Context of the organization | Understand org, interested parties, ISMS scope | ◐ | `ISMS_SCOPE.md` drafted; org context documented here. Interested-parties register is thin (investors, adopters, cert body not formally listed). |
| 5 Leadership | Top management commitment, ISMS policy, roles | ○ | `POLICIES.md` drafted but unsigned — paperwork is intent, not operating evidence. No formal role assignments. |
| 6 Planning | Risk assessment/treatment, objectives | ◐ | `RISK_REGISTER.md` seeded from `docs/THREAT_MODEL.md`; no treatment-plan sign-off cycle yet. |
| 7 Support | Resources, competence, awareness, communication, documented info | ◐ | Documented info is strong (ADRs, OpenAPI, README, AGENTS.md). Competence/awareness/communication processes don't exist as records. |
| 8 Operation | Operational planning, risk treatment execution | ◐ | Controls exist in code (see Annex A). No formal change-advisory or operating records beyond PR/CI history. |
| 9 Performance evaluation | Monitor/measure, internal audit, management review | ○ | No internal audit has been performed; no management review exists. Scheduled as external action. |
| 10 Improvement | Nonconformity handling, corrective action, continual improvement | ◐ | GitHub issues + PR review + CI act as informal corrective-action loop; no documented NCR process. |

## Annex A summary (93 controls — detail in `STATEMENT_OF_APPLICABILITY.md`)

| Section | ✅ Implemented | ◐ Partial | ○ Not implemented | N/A | Total |
|---------|----------------|-----------|-------------------|-----|-------|
| A.5 Organizational | 7 | 17 | 13 | 0 | 37 |
| A.6 People | 0 | 2 | 6 | 0 | 8 |
| A.7 Physical | 0 | 1 | 3 | 10 | 14 |
| A.8 Technological | 18 | 12 | 1 | 3 | 34 |
| **Total** | **25** | **32** | **23** | **13** | **93** |

## Gaps, bucketed

### (a) Code gaps — fixed in this pass

| Gap | Fix | Evidence |
|-----|-----|----------|
| No tenant/org deletion or offboarding path (#1 hidden gap) | `DELETE /v1/tenants/{id}?confirm={id}` + `DeleteTenantData` cascade | `internal/store/sqlite/deletion.go`, `internal/runtime/delete_http.go`, `delete_http_test.go` |
| No on-demand run/PII erasure | `DELETE /v1/runs/{id}` + `DeleteRunCascade` (events, artifacts, DLQ, tenant row, idempotency keys) | same files + `internal/store/sqlite/deletion_test.go` |
| Privileged actions not audit-logged | `workflow_submit`, `run_pause/resume/cancel`, `run_fork`, `run_merge`, `worker_drain`, `artifact_put`, `run_delete`, `tenant_dissolve` audit events | `internal/runtime/coordinator.go`, `drain.go`, `artifacts_http.go`, extended `audit_test.go` |
| Retention prune orphaned derived rows | `PruneTerminalRuns` now cascades the same run-scoped tables | `internal/store/sqlite/retention.go`, `TestRetentionPruneCascadesDerivedRows` |

### (b) Config / runbook gaps — drafted here, need operator adoption

| Gap | Artifact | Owner action |
|-----|----------|--------------|
| Ops runbooks now exist but are unexercised | `docs/OPERATIONS.md` (backup/restore/retention/deletion/key rotation/incident), `docs/DEPLOYMENT.md` (topology/flags/TLS/HA/tenancy/observability/upgrades) | Run the quarterly restore drill + record results; founder signature on `POLICIES.md` |
| No TLS in-process; relies on reverse proxy | documented in `POLICIES.md` §10 and `docker-compose.yml` pattern | Deploy behind TLS terminator (Caddy/nginx/ALB); record in deployment notes |
| Unsigned policies | `POLICIES.md` — all policies marked DRAFT | Founder review + signature block |

### (c) External / process gaps — honest list, no workaround claimed

| Gap | Why it's external | What closes it |
|-----|-------------------|----------------|
| Internal audit | Cannot self-certify | Trained internal auditor or third-party audit of this ISMS |
| Management review | Requires leadership cadence | Quarterly review minutes vs `RISK_REGISTER.md` |
| Certification body audit | Stage 1+2 by accredited body | Engage cert body after 3+ months of operating records |
| Operating-record accrual | ISO requires evidence over time | 90+ days of audit logs, access reviews, incident records, change tickets |
| Independent penetration test | Self-testing ≠ independent assurance | Third-party pentest of coordinator + worker surface |
| Security awareness program | HR/org process | Onboarding checklist in `POLICIES.md` §5 once staff exist |
