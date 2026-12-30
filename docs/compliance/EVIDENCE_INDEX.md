# Evidence Index — Auditor Request → Artifact

- **Date:** 2026-12-29
- **Purpose:** map each likely Stage-1/Stage-2 auditor question to the concrete
  artifact(s) that answer it. "Produce" means generate from the running
  product — not a doc claim.

## Access control & authorization

| Auditor asks | Evidence artifact |
|---|---|
| "Show me authentication on the API" | `internal/runtime/auth.go` (constant-time bearer compare, `AuthMiddlewareWithConfig`); `internal/runtime/oidc.go` (OIDC JWT validation via issuer JWKS, ADR-019); `--auth-token` / `--oidc-issuer` / `--oidc-audience`; `auth_test.go`, `oidc_test.go` |
| "Show me tenant authorization" | ADR-020 claim→tenant binding (`--oidc-tenant-claim`, `OIDCClaims.Tenants` allowlist → 403 `auth_tenant` denials); mTLS verified-identity passthrough (`--mtls-identity-header`/`--mtls-tenants-header`); `TestOIDCTenantClaimBinding`, `TestMTLSIdentityPassthrough` |
| "Prove one tenant cannot read another's data" | `internal/runtime/tenant_authz.go` (404 non-leak); `tenant_isolation_test.go`, `tenant_authz_test.go` |
| "Show privileged-action logging" | `internal/runtime/audit.go`; run any mutating op against a coordinator with `--auth-token` and capture `audit=true` JSON records; `audit_test.go` asserts the event set |
| "Show me how a user/tenant is removed" | `DELETE /v1/tenants/{id}?confirm={id}` (`internal/runtime/delete_http.go`); `store.DeletionStore`; `deletion_test.go` + `delete_http_test.go` |
| "Show data deletion actually cascades" | `internal/store/sqlite/deletion.go`; `TestDeleteRunCascadeRemovesAllDerivedRows`, `TestDeleteTenantDataDissolvesOnlyThatTenant` |
| "Show a data export path" | `chronos export <run_id>` → `internal/export/bundle.go`; `import`/`verify` round-trip tests |

## Logging, monitoring, evidence

| Auditor asks | Evidence artifact |
|---|---|
| "Show the security audit trail" | `audit=true` slog records — actions: `auth_bearer`, `tenant_access`, `task_approval`, `dlq_requeue`, `workflow_submit`, `run_pause|resume|cancel`, `run_fork`, `run_merge`, `worker_drain`, `artifact_put`, `run_delete`, `tenant_dissolve` |
| "Show monitoring" | `GET /metrics` (Prometheus, ADR-005), `/healthz`, `/readyz`; `chronos doctor` posture checks |
| "Show key custody / rotation" | `docs/OPERATIONS.md` §6 ceremony + `chronos keygen` `0600` writes; `RISK_REGISTER.md` R-04 |
| "Show tamper-evident records" | `internal/export/{bundle,attest}.go` — SHA-256 checksum + Ed25519 signature + deterministic replay proof; `attest_test.go` (tamper → fail); published spec `docs/spec/FLIGHT_BUNDLE_V1.md` + third-party verifier `tools/verify.py`; live-journal verification `GET /v1/runs/{id}/verify` (`internal/runtime/verify_http_test.go`) |
| "Show incident intake" | `SECURITY.md` — advisory channel, 48h SLA, scope list |
| "Show threat modeling" | `docs/THREAT_MODEL.md` + per-change ADRs (`docs/adr/`) |

## Vulnerability & change management

| Auditor asks | Evidence artifact |
|---|---|
| "Show vuln scanning" | `.github/workflows/ci.yml` `govulncheck` job + `.github/dependabot.yml` weekly updates |
| "Show code quality gates" | `ci.yml`: `gofmt -l`, `go vet ./...`, `go test -race ./...` on every PR |
| "Show security testing" | `auth_test.go`, `tenant_isolation_test.go`, `ratelimit_test.go`, `webhooks_test.go`, `security_headers_test.go`, `chaos_test.go`, `e2e_crash_test.go` |
| "Show change control" | GitHub PR history + `CHANGELOG.md` + `docs/adr/` trail |
| "Show dependency integrity" | `go.sum` pinning; release via `release.yml` |

## Data protection

| Auditor asks | Evidence artifact |
|---|---|
| "Show PII/secret handling in output" | `--redact` on `chronos history`/`export` (`cmd/chronos/main.go` scrubbing) |
| "Show secrets aren't logged" | Audit records carry outcome+IDs only (`audit.go`); panic→500 sanitization (`ObservabilityMiddleware`) |
| "Show crypto use" | `attest.go` (Ed25519/PKCS8/0600), `webhooks.go` (HMAC-SHA256), `bundle.go` (SHA-256), `auth.go` (subtle compare) |
| "Show retention control" | `chronos gc` — lineage-safe `PruneTerminalRuns` (ADR-008) + idempotency pruning; cascade-complete since ADR-018 |
| "Show backup story" | `docs/OPERATIONS.md` §§2–3 (snapshot, verify, restore drill) + `chronos export` portability — drill record still owed |

## Business continuity & resilience

| Auditor asks | Evidence artifact |
|---|---|
| "Show availability engineering" | ADR-004 HA leader lease (`internal/ha`); `e2e_crash_test.go` SIGKILL <5s recovery; `chaos_test.go` (50% fleet loss) |
| "Show capacity controls" | `RateLimitMiddleware` (ADR-014), `MaxActiveRunsPerTenant`, 2 MiB body cap, `maxArtifactBytes` |
| "Show API contract" | `docs/api/openapi.yaml` (all endpoints incl. DELETE operations) |

## Governance paperwork (draft until signed)

| Auditor asks | Evidence artifact |
|---|---|
| "Show the ISMS scope" | `docs/compliance/ISMS_SCOPE.md` |
| "Show the risk register" | `docs/compliance/RISK_REGISTER.md` |
| "Show the SoA" | `docs/compliance/STATEMENT_OF_APPLICABILITY.md` (93 controls) |
| "Show the policies" | `docs/compliance/POLICIES.md` — **DRAFT pending signature** |
| "Show internal audits / management review" | None yet — external gap, scheduled after record accrual (see GAP_ANALYSIS §c) |

## Not producible yet — say this out loud in the audit

- Signed policies (waiting on signature block)
- Internal audit report, management review minutes
- Backup/restore drill record, key-rotation exercise record
- Penetration test report
- 90 days of operating records
