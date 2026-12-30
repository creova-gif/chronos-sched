# Information Security Policy Set — ChronosSched

> **STATUS: DRAFT — PENDING FOUNDER SIGNATURE.**
> Every policy below is intent, not operating evidence. An auditor must treat
> these as unapproved until the signature block at the bottom is executed and
> each policy has a review date + owner recorded.

- **Version:** 0.1.0-draft
- **Date:** 2026-12-29
- **Applies to:** the ChronosSched product and the organization operating it (see `ISMS_SCOPE.md`)

## 1. Information Security Policy (top-level)

ChronosSched's ISMS exists to protect the confidentiality, integrity, and
availability of workflow execution data, tenant data, secrets, and execution
evidence. The product's trust model — deterministic replay, signed
attestations, tenant isolation — is itself a security control and must not be
weakened without a recorded ADR.

- Policy owner: Founder/CTO
- Review cycle: annual + on material change
- Non-negotiable invariants: `AGENTS.md` §5 (engine purity, bundle compat, no secrets/PII in commits)

## 2. Access Control Policy

- All `/v1/*` API traffic requires the deployment bearer token (`--auth-token` / `CHRONOS_AUTH_TOKEN`); `/healthz` is the sole exception.
- Every run-scoped operation is tenant-authorized (`X-Chronos-Tenant`); cross-tenant access is denied with 404 (no existence leak) and audit-logged.
- Destructive operations require explicit confirmation: tenant dissolution needs `?confirm=<id>`; CLI requires `--confirm`.
- Least privilege: tenants may dissolve only themselves; there is no product-level admin role — platform offboarding is an out-of-band operator action on the deployment.
- Credential hygiene: tokens via env or flag only; never committed, never logged (constant-time compare; audit logs record outcomes, not secrets).

## 3. Cryptography & Key Management Policy

- Approved algorithms: Ed25519 (attestation), HMAC-SHA256 (webhooks), SHA-256 (checksums), `crypto/subtle` for compares. No homegrown crypto.
- `chronos keygen` writes private keys `0600`; operators must store them in a secrets manager or encrypted volume — never in the repo or the journal.
- Key rotation: on suspected compromise, generate a new pair, re-sign bundles for runs still under evidentiary need, and update CI `--pubkey` pinning. Ceremony: `docs/OPERATIONS.md` §6 (RISK R-04).
- Webhook secrets are per-deployment; rotation requires consumer re-verification.

## 4. Data Classification & Handling Policy

| Class | Examples | Handling |
|-------|----------|----------|
| Public | Source code, docs, benchmarks | MIT-licensed repo |
| Internal | Deployment topology, metrics | Standard git hygiene |
| Confidential | Tenant workflow YAML, event payloads, artifacts, DLQ | Tenant-isolated; redact on export by convention; never in test fixtures |
| Secret | Bearer tokens, webhook secret, attestation keys | Env/flag custody only; constant-time compare; never logged |

- Workflow/task payloads MUST NOT contain raw secrets; `--redact` is a safety net, not the control of first resort.
- Flight bundles are Confidential; signed bundles additionally carry provenance — distribute only with `chronos verify --pubkey` instructions.

## 5. Personnel Security Policy *(activates at first hire — see ISMS_SCOPE Option B)*

- Pre-employment: reference check; signed confidentiality clause.
- Onboarding: least-privilege GitHub access; secrets handover via manager only; read `AGENTS.md` + `THREAT_MODEL.md` + this file.
- Offboarding: same-day revocation of repo access and any shared deployment credentials; token rotation if a shared token was used.

## 6. Secrets Management Policy

- Secrets live in environment variables, mounted files, or a secrets manager — never in workflow YAML, task payloads, git, or logs.
- Audit events log outcomes and identifiers, never credential material.
- Any secret printed to a terminal is treated as exposed and must be rotated.

## 7. Backup, Retention & Recovery Policy

- The SQLite WAL journal is the system of record — one file (`--db`); operators must snapshot it per their recovery objective (suggested: daily + pre-upgrade).
- `chronos export` produces portable per-run bundles for evidence retention independent of the journal file.
- `chronos gc` prunes terminal runs past the retention horizon; run with `--dry-run` first; export anything under evidentiary hold before pruning.
- Deletion is irreversible: `DELETE /v1/runs/{id}` and tenant dissolution have no undo — export first.
- Recovery drill: `docs/OPERATIONS.md` §3 (restore → `chronos doctor` → replay-verify a sampled run). Exercising and recording remains an ops duty.

## 8. Incident Response Policy

- Intake: `SECURITY.md` channel (GitHub Security Advisories); internal: audit log review (`audit=true` WARN records).
- Triage SLA: acknowledge within 48h (published in `SECURITY.md`).
- Steps: contain (revoke/rotate affected credential; `worker drain` to quiesce) → preserve evidence (`chronos export` + log capture before any `gc` or delete) → remediate → postmortem → feed findings into `RISK_REGISTER.md`.
- Evidence rule: no `gc`, run deletion, or tenant dissolution during an open incident involving those runs.

## 9. Endpoint & Remote Work Policy *(draft)*

- Full-disk encryption, screen lock ≤5 min, current OS/browser on any device holding repo or deployment access.
- Secrets never on personal devices; SSH keys passphrase-protected; no credentials in clipboard managers or chat.

## 10. Secure Operations Policy (deployment obligations)

- Terminate TLS at a reverse proxy; do not expose the coordinator over plain HTTP beyond localhost/VPN.
- Sync host clock via NTP — `ts_ns` ordering and lease TTLs depend on it.
- Ship stdout/stderr (incl. `audit=true` records) to a durable, access-controlled log sink with ≥90-day retention.
- Alert on: `chronos_auth_denied_total` spikes, `readyz` failures, WAL file growth anomalies.
- Restrict filesystem read of the `--db` file; the binary is the access boundary.

## 11. Change & Release Policy

- All changes land via branch → PR → green CI (`gofmt`, `go vet`, `go test -race`, `govulncheck`) → merge; no direct pushes to `main`.
- Non-trivial decisions require an ADR; security-relevant changes update `THREAT_MODEL.md` and this compliance suite.
- `CHANGELOG.md` is updated per release; release artifacts via `release.yml` only.

## 12. Supplier & Open-Source Policy

- Go dependencies only via `go.mod`/`go.sum`; Dependabot weekly; `govulncheck` gate.
- New dependency review: license (permissive), maintenance signal, necessity — recorded in PR description.
- No runtime plugins or remote code loading.

---

### Signature block

| Role | Name | Signature | Date |
|------|------|-----------|------|
| Founder / ISMS owner | _pending_ | _pending_ | _pending_ |
