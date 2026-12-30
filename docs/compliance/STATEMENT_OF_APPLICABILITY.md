# Statement of Applicability — ISO/IEC 27001:2022 Annex A

- **Product:** ChronosSched (`chronos-sched`)
- **Date:** 2026-12-29
- **Legend:** ✅ implemented (evidence cited) · ◐ partial · ○ not implemented · N/A excluded (justification given)
- **Rule:** a ✅ exists only where a verifiable artifact exists. Policies marked DRAFT in `POLICIES.md` are ◐ at best — unsigned paperwork is intent, not operating evidence.

## A.5 Organizational controls (37)

| # | Control | Status | Evidence / Justification |
|---|---------|--------|--------------------------|
| 5.1 | Policies for information security | ◐ | `docs/compliance/POLICIES.md` drafted — DRAFT pending founder signature; not yet approved/published evidence |
| 5.2 | Roles & responsibilities | ◐ | `AGENTS.md` engineering standards define roles for contributors; no org-level security RACI |
| 5.3 | Segregation of duties | ○ | Single operator; no duty separation exists to evidence |
| 5.4 | Management responsibilities | ○ | No management layer established |
| 5.5 | Contact with authorities | ○ | No authority contact register |
| 5.6 | Special interest groups | ◐ | OSS community presence (GitHub repo, Security Advisories); no formal group memberships |
| 5.7 | Threat intelligence | ◐ | `govulncheck` in CI (`.github/workflows/ci.yml`), weekly Dependabot; no curated TI feed |
| 5.8 | Security in project management | ✅ | ADR process (`docs/adr/`), PR template security/moat fields, CI gates on every change |
| 5.9 | Inventory of assets | ◐ | Asset list in `ISMS_SCOPE.md`; no maintained asset register |
| 5.10 | Acceptable use | ◐ | `AGENTS.md` usage standards; no org AUP signed by users |
| 5.11 | Return of assets | ○ | No staff to offboard; N/A once employees exist — currently unimplemented |
| 5.12 | Information classification | ◐ | Classification scheme drafted in `POLICIES.md` §4; not yet applied to records |
| 5.13 | Labelling of information | ○ | No labelling scheme in operation |
| 5.14 | Information transfer | ✅ | Ed25519-signed flight bundles + `chronos verify` (ADR-017); webhook HMAC-SHA256 signing (ADR-009); `--redact` on export |
| 5.15 | Access control | ✅ | `AuthMiddlewareWithAudit` bearer auth on all `/v1/*` (`internal/runtime/auth.go`); `authorizeRunTenant` returns 404 on cross-tenant (`tenant_authz.go`, `tenant_authz_test.go`) |
| 5.16 | Identity management | ◐ | Single shared bearer credential per deployment; no per-actor identities beyond approval `actor` field |
| 5.17 | Authentication information | ✅ | Token injected via env/flag, never logged, `crypto/subtle.ConstantTimeCompare` (`auth.go`); secrets in `POLICIES.md` §6 |
| 5.18 | Access rights | ◐ | Tenant-scoped read/write enforced; no role tiers (admin/reader) beyond tenant boundary |
| 5.19 | Supplier relationships | ○ | No supplier register or review process |
| 5.20 | Supplier agreements | ○ | None exist |
| 5.21 | ICT supply chain | ◐ | `go.sum` pinning, Dependabot, `govulncheck`; no supplier risk assessment |
| 5.22 | Supplier monitoring | ○ | None |
| 5.23 | Cloud services | ○ | Self-hosted product; no cloud services procured yet (IaaS choice is operator's) |
| 5.24 | Incident mgmt planning | ◐ | `SECURITY.md` reporting channel + 48h triage SLA; no full IR plan approved |
| 5.25 | Event assessment | ○ | No triage procedure records |
| 5.26 | Incident response | ◐ | Draft IR procedure in `POLICIES.md` §8 |
| 5.27 | Learning from incidents | ○ | No postmortem record yet |
| 5.28 | Collection of evidence | ✅ | `audit=true` structured security log (`internal/runtime/audit.go`); signed flight bundles are tamper-evident evidence artifacts by design |
| 5.29 | Security during disruption | ○ | No documented degraded-mode security posture |
| 5.30 | ICT readiness for BC | ◐ | HA leader lease (ADR-004), <5s SIGKILL crash recovery (`e2e_crash_test.go`); no BC plan |
| 5.31 | Legal/regulatory requirements | ◐ | `docs/legal/IP_AND_LICENSING.md` + MIT `LICENSE`; no legal register |
| 5.32 | Intellectual property | ✅ | `docs/legal/IP_AND_LICENSING.md`; MIT `LICENSE`; ADR authorship trail |
| 5.33 | Records protection | ◐ | Retention GC (`chronos gc`, ADR-008) + audit journal; no records-retention schedule signed |
| 5.34 | PII protection | ◐ | `--redact` scrubbing, run erasure + tenant dissolution (ADR-018); no PII inventory or DPIA |
| 5.35 | Independent review | ○ | No independent audit performed — external gap |
| 5.36 | Policy/standard compliance | ◐ | CI enforces `gofmt`, `go vet`, `-race` tests; org-policy compliance unmeasured |
| 5.37 | Documented procedures | ✅ | `README.md`, `docs/api/openapi.yaml`, `docs/OPERATIONS.md`, `docs/DEPLOYMENT.md`, 18 ADRs, `AGENTS.md`, `CHANGELOG.md` |

**A.5 totals:** 7 ✅ · 17 ◐ · 13 ○ · 0 N/A

## A.6 People controls (8)

| # | Control | Status | Evidence / Justification |
|---|---------|--------|--------------------------|
| 6.1 | Screening | ○ | No employees; not yet applicable in operation |
| 6.2 | Terms of employment | ○ | No employees |
| 6.3 | Security awareness/training | ○ | No training program records |
| 6.4 | Disciplinary process | ○ | No HR process |
| 6.5 | Post-employment responsibilities | ○ | No staff |
| 6.6 | Confidentiality/NDAs | ○ | No NDAs on file |
| 6.7 | Remote working | ◐ | Remote-first operation; draft remote-work rules in `POLICIES.md` §9 |
| 6.8 | Event reporting | ◐ | `SECURITY.md` reporting channel (GitHub Security Advisories, 48h SLA) — external reporters only; no internal reporting path yet |

**A.6 totals:** 0 ✅ · 2 ◐ · 6 ○ · 0 N/A

## A.7 Physical controls (14)

| # | Control | Status | Evidence / Justification |
|---|---------|--------|--------------------------|
| 7.1 | Physical perimeters | N/A | No premises under org scope; fully remote |
| 7.2 | Entry controls | N/A | No premises |
| 7.3 | Offices/rooms/facilities | N/A | No premises |
| 7.4 | Physical monitoring | N/A | No premises |
| 7.5 | Environmental threats | N/A | No premises; infrastructure is operator-chosen |
| 7.6 | Secure areas | N/A | No premises |
| 7.7 | Clear desk/screen | ○ | Draft rule in `POLICIES.md` §9; no enforcement evidence |
| 7.8 | Equipment siting | N/A | Personal laptops only |
| 7.9 | Off-premises assets | ◐ | Dev laptops; draft policy mandates FDE + lock (`POLICIES.md` §9) — unverified |
| 7.10 | Storage media | ○ | SQLite journal on host disk documented; removable media unaddressed |
| 7.11 | Supporting utilities | N/A | No premises |
| 7.12 | Cabling | N/A | No premises |
| 7.13 | Equipment maintenance | N/A | Personal devices |
| 7.14 | Secure disposal | ○ | Not yet exercised; draft rule exists |

**A.7 totals:** 0 ✅ · 1 ◐ · 2 ○ · 11 N/A

## A.8 Technological controls (34)

| # | Control | Status | Evidence / Justification |
|---|---------|--------|--------------------------|
| 8.1 | Endpoint devices | ○ | Dev-machine hardening unverified (draft rules only) |
| 8.2 | Privileged access rights | ✅ | All privileged mutations audit-logged (`audit.go` + ADR-018); tenant dissolution self-scoped + confirm-gated; `delete_http_test.go` |
| 8.3 | Information access restriction | ✅ | Row-level tenant isolation (`tenant_authz.go`, `TenantStore`); cross-tenant → 404; `tenant_isolation_test.go` |
| 8.4 | Source code access | ✅ | GitHub repo with PR + CI gate; ADR-documented changes; `AGENTS.md` contribution standards |
| 8.5 | Secure authentication | ✅ | Constant-time bearer compare (`auth.go`); webhook HMAC-SHA256; Ed25519 attestation (ADR-017) |
| 8.6 | Capacity management | ✅ | Per-tenant token-bucket rate limiting (ADR-014), `MaxActiveRunsPerTenant`, 2 MiB body cap, artifact size cap |
| 8.7 | Malware protection | ◐ | Distroless minimal image; no runtime AV (host operator duty — documented in `POLICIES.md` §10) |
| 8.8 | Technical vulnerability mgmt | ✅ | `govulncheck` job in `ci.yml`; weekly Dependabot (`dependabot.yml`); `SECURITY.md` intake + SLA |
| 8.9 | Configuration management | ✅ | Explicit flag/env config surface (`cmd/chronos/main.go`); no hidden config; distroless image |
| 8.10 | Information deletion | ✅ | `DeleteRunCascade`/`DeleteTenantData` (ADR-018) — atomic, tested (`deletion_test.go`); retention cascade fixed |
| 8.11 | Data masking | ✅ | `--redact` flag scrubs secret-shaped keys from `history`/`export` output (`cmd/chronos/main.go`) |
| 8.12 | Data leakage prevention | ◐ | Tenant isolation + audit trail; no egress inspection/DLP |
| 8.13 | Information backup | ◐ | `docs/OPERATIONS.md` §§2–3 backup/restore + drill procedure; SQLite WAL is one file; flight-bundle export is a portable signed copy (`internal/export/`) — drill still needs an exercised record |
| 8.14 | Processing redundancy | ◐ | HA leader-lease mode (ADR-004, `internal/ha`); single-node is the default profile |
| 8.15 | Logging | ✅ | Structured `slog` JSON logging; `audit=true` security events on every privileged action (ADR-018); append-only event journal (ADR-001) |
| 8.16 | Monitoring | ◐ | `/metrics` Prometheus endpoint (ADR-005), `/healthz` + `/readyz`; no alerting rules shipped |
| 8.17 | Clock synchronization | ◐ | `ts_ns` timestamps rely on host clock; NTP is operator duty — documented in `POLICIES.md` §10 |
| 8.18 | Privileged utilities | ◐ | Admin ops are API/CLI surface behind bearer auth; no separate break-glass tooling |
| 8.19 | Software installation | ◐ | Releases via `release.yml`; single static binary; no in-product install path to control |
| 8.20 | Network security | ✅ | Webhook SSRF protection: redirect refusal + eager & dial-time private-IP/metadata blocking (`webhooks.go`, `webhooks_test.go`) |
| 8.21 | Network services | ◐ | Plain HTTP in-process by design; TLS-terminating reverse proxy is the documented, required deployment pattern (`POLICIES.md` §10, `docs/DEPLOYMENT.md` §2) — in-process TLS remains open |
| 8.22 | Network segregation | N/A | Single-node binary; no internal network segmentation exists to control |
| 8.23 | Web filtering | N/A | Product serves no general web-browsing surface |
| 8.24 | Cryptography | ✅ | Ed25519 bundle signatures + keygen with `0600` private key (`attest.go`); HMAC-SHA256 webhooks; SHA-256 checksums; `crypto/subtle` compares |
| 8.25 | Secure development lifecycle | ✅ | CI: `gofmt` gate, `go vet`, `-race` full suite, `govulncheck`; ADR + threat-model review on changes |
| 8.26 | Application security requirements | ✅ | `docs/api/openapi.yaml` contract; auth/tenant/ratelimit/SSRF test files per requirement |
| 8.27 | Secure architecture principles | ✅ | `docs/THREAT_MODEL.md`; engine-purity invariant in `AGENTS.md`; ADR review process |
| 8.28 | Secure coding | ◐ | `gofmt`+`go vet` enforced; no `gosec`/SAST pass in CI yet — tracked gap |
| 8.29 | Security testing | ✅ | `auth_test.go`, `tenant_isolation_test.go`, `ratelimit_test.go`, `webhooks_test.go`, `security_headers_test.go`, `chaos_test.go`, `audit_test.go`, `delete_http_test.go` |
| 8.30 | Outsourced development | N/A | No outsourced development |
| 8.31 | Dev/test/prod separation | ◐ | Tests are hermetic (temp DBs); read-only store mode for offline inspection; no prod environment exists yet |
| 8.32 | Change management | ✅ | Branch → PR → CI → merge; `CHANGELOG.md` per release; ADR for non-trivial decisions |
| 8.33 | Test information | ✅ | Synthetic fixtures only (`sim` handlers, test YAML); no production data in tests — per `AGENTS.md` rule |
| 8.34 | Audit test protection | ◐ | Test suite is hermetic; audit endpoints are bearer-authenticated + rate-limited |

**A.8 totals:** 18 ✅ · 12 ◐ · 1 ○ · 3 N/A

## Grand total

| Status | Count |
|--------|-------|
| ✅ Implemented | 25 |
| ◐ Partial | 32 |
| ○ Not implemented | 22 |
| N/A | 14 |
| **Total** | **93** |

**Corrective-action priorities (highest residual risk first):**
1. A.8.21 — in-process TLS *(formal TLS-proxy requirement now documented in `docs/DEPLOYMENT.md` §2 — in-process TLS remains the only open option)*
2. A.8.28 — add `gosec` or Semgrep SAST job to CI
3. A.5.35 — independent security review before enterprise claims
4. A.5.24–5.27 — approve + exercise the incident-response draft
~~5. A.8.13 — publish a backup/restore runbook for the SQLite journal~~ **closed:** `docs/OPERATIONS.md` §§2–3 published; remaining = exercising the drill
