# ISMS Scope Statement — ChronosSched

- **Date:** 2026-12-29
- **Status:** Draft v1 — pending founder approval

## What is being protected

| Asset | Type | Owner | Location |
|-------|------|-------|----------|
| Event journal (run history, lineage) | Primary data | Deployment operator | SQLite WAL file on host (`--db`) |
| Task artifacts (BLOB payloads) | Primary data | Tenant | `task_artifacts` table |
| Idempotency keys | Control data | Tenant | `idempotency_keys` table |
| Bearer auth token | Secret | Operator | Env var / flag, never persisted |
| Webhook signing secret | Secret | Operator | Env var / flag |
| Ed25519 attestation private key | Secret | Operator | PEM file, mode 0600 (`chronos keygen`) |
| Dead-letter queue contents | Operational data | Tenant | `dead_letters` table |
| Source code & ADR trail | IP | Org | GitHub repo (public) |
| Audit/security log stream | Evidence | Operator | `audit=true` slog records on stderr/stdout |

## Scope options

### Option A — Platform scope (recommended for now)

**In scope:** the ChronosSched product — engine, journal store, coordinator
HTTP API, worker protocol, CLI, web console, build/release pipeline, CI.

**Out of scope:** the operating organization's people/HR, physical premises,
business processes; each *deployment's* host hardening, TLS termination,
backup rotation, and on-call (these are the operator's ISMS, not the
product's).

**Rationale:** a Stage-1 audit of a single-operator, remote, software-only
product is far more credible when scoped to what the product can evidence:
code, tests, logs, and its documented operator obligations. The A.6 (people)
and A.7 (physical) sections are then mostly N/A *by scoping* rather than
absent by neglect.

### Option B — Organization scope

**In scope:** Option A plus the legal entity: founder(s), contractors,
devices, GitHub org, deployment infrastructure actually operated for
customers, support and incident processes.

**When to choose:** once there is (a) at least one employee/contractor or
(b) a hosted/managed ChronosSched offering where the org operates customer
data. At that point A.6 and A.7 controls become real obligations — screening,
onboarding checklists, device encryption verification, premises if any.

## Recommendation

**Adopt Option A now, plan Option B at first hire or first hosted customer.**
The SoA marks org-scope controls as ○/N/A honestly rather than claiming
paper coverage. When Option B activates, the drafted `POLICIES.md` and the
A.6/A.7 gap list become the activation checklist — that is their purpose.

## Boundary diagram

```
┌─────────────────────── ISMS (platform scope) ───────────────────────┐
│  CLI ──▶ Coordinator HTTP API ──▶ engine + SQLite WAL journal       │
│            │                                                        │
│            ├── workers (bearer auth, heartbeat protocol)            │
│            ├── webhooks (HMAC-signed egress, SSRF-guarded)          │
│            ├── audit log stream (stdout JSON)                       │
│            └── embedded UI/TUI                                      │
└────────────────────────────────────────────────────────────────────┘
          trust boundary
   ── operator ISMS: host, TLS termination, backups, secrets custody ──
          trust boundary
   ── tenants: their workflow YAML, task payloads, API credentials ──
```

## Interfaces & dependencies (operator obligations — documented, not shipped)

- TLS termination at a reverse proxy (A.8.21 residual)
- Host disk encryption + NTP (A.7.x / A.8.17 residual)
- SQLite journal backup rotation (A.8.13 residual)
- Secrets custody: `CHRONOS_AUTH_TOKEN`, webhook secret, attestation key
