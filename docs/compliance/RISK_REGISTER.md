# Risk Register — ChronosSched ISMS

- **Date:** 2026-12-29
- **Method:** Likelihood (1–5) × Impact (1–5) → score; ≥12 = treat now, 6–11 = treat/monitor, ≤5 = accept & monitor. Seeded from `docs/THREAT_MODEL.md`; residual = post-control.
- **Owner:** Founder (single accountable role today)

## Scale

| Likelihood | Meaning | | Impact | Meaning |
|---|---|---|---|---|
| 1 | Rare — <once/3yr | | 1 | Negligible |
| 2 | Unlikely — ~yearly | | 2 | Minor — internal workaround exists |
| 3 | Possible — ~quarterly | | 3 | Moderate — degraded service or minor data loss |
| 4 | Likely — ~monthly | | 4 | Major — tenant data loss/exposure, integrity breach |
| 5 | Almost certain — continuous | | 5 | Critical — multi-tenant breach, forged execution proof |

## Register

| ID | Risk (threat → asset) | L | I | Score | Existing controls | Residual | Treatment |
|----|-----------------------|---|---|-------|-------------------|----------|-----------|
| R-01 | Shared bearer token leaks → full API control | 3 | 5 | 15 | OIDC JWT auth (ADR-019) + claim→tenant binding (ADR-020): `sub`/`groups` claims bound to tenant allowlists; mTLS verified-identity passthrough; static token demoted to audited break-glass | L2×I3=6 | Rotate token per deployment; prefer `--oidc-issuer --oidc-tenant-claim` or mTLS for enterprise |
| R-02 | Cross-tenant read or delete of runs | 3 | 4 | 12 | `authorizeRunTenant` 404-scoping on every run op incl. new DELETE; tenant-scoped DLQ list | L1×I4=4 | Accept + monitor; denial audit events retained |
| R-03 | Forged "passing" flight bundle used in audit/CI | 3 | 5 | 15 | Ed25519 attestations + `chronos verify` (ADR-017) | L1×I4=4 | Accept — unsigned bundles remain forgeable by design (back-compat); require `--pubkey` pinning in CI (documented) |
| R-04 | Attestation private key compromise | 2 | 5 | 10 | `0600` PEM on `keygen`; operator custody | L2×I4=8 | Rotation + re-attestation runbook published (`docs/OPERATIONS.md` §6) — needs exercise |
| R-05 | Webhook egress SSRF → metadata/internal net | 3 | 4 | 12 | Redirect refusal + eager/dial-time private-IP block (ADR, `webhooks_test.go`) | L1×I3=3 | Accept |
| R-06 | DoS via request floods or giant bodies | 4 | 3 | 12 | Per-tenant rate limits, run quota, 2 MiB body cap, artifact size cap | L2×I2=4 | Accept + monitor `/metrics` |
| R-07 | In-flight run deletion → silent journal hole | 2 | 4 | 8 | DELETE refuses non-terminal runs and lineage parents (409) | L1×I3=3 | Accept — behavior tested |
| R-08 | Malicious/buggy worker corrupts execution | 3 | 4 | 12 | Fencing tokens + last-writer seq checks + lease TTL (ADR-001); worker panic → task failure | L2×I3=6 | Monitor; worker identity attestation is a roadmap item |
| R-09 | Secrets/PII embedded in task payloads reach logs/bundles | 4 | 4 | 16 | `--redact` **default-on** on export bundles (self-consistent checksum over redacted content); `SuspectSecret` warn-tripwire on artifact PUT (`X-Chronos-Warning` + `artifact_secret_suspect` audit); panic-to-500 sanitization; artifact bytes never logged | L2×I3=6 | Policy: payloads must not carry secrets (POLICIES §4); residual = key-name heuristics only |
| R-10 | SQLite journal corruption or unavailability | 2 | 4 | 8 | WAL mode, fencing, crash-recovery tests (<5s), HA lease option | L2×I3=6 | Publish backup/restore runbook (config gap b); HA for deployments needing it |
| R-11 | Supply-chain compromise via Go deps | 3 | 4 | 12 | `go.sum`, Dependabot weekly, `govulncheck` CI gate | L2×I3=6 | Add `gosec` SAST; review release signing |
| R-12 | Audit log tampering at rest | 2 | 4 | 8 | Logs stream to stdout — custody is platform's; flight bundles signed | L2×I3=6 | Recommend log shipping to append-only sink (runbook); bundle chain-of-custody is product-side |
| R-13 | Retention prune destroys evidence prematurely | 2 | 3 | 6 | Lineage-safe pruning; dry-run mode; export-before-gc documented | L1×I3=3 | Accept |
| R-14 | Unaudited privileged change during incident | 3 | 4 | 12 | ADR-018: all control-plane mutations emit `audit=true` records | L1×I3=3 | Accept — verify coverage each release via `audit_test.go` |
| R-15 | Tenant dissolution misuse/accident | 2 | 5 | 10 | Self-scope (403) + `confirm` param (400) + active-run refusal (409) + audit event | L1×I4=4 | Accept |
| R-16 | Idempotency-key replay/conflict abuse | 2 | 3 | 6 | Per-tenant keyspace, hash conflict → 409, GC pruning | L1×I3=3 | Accept |
| R-17 | Plaintext HTTP inside perimeter | 3 | 3 | 9 | Single-node default; TLS offload documented | L2×I3=6 | Ship TLS config or hard requirement in deployment docs |
| R-18 | No independent audit → control drift unnoticed | 4 | 3 | 12 | CI gates + this register | L3×I3=9 | External gap — schedule internal audit + cert body after record accrual |

## Heat map

```
        I1   I2   I3   I4   I5
  L5                          
  L4            R06 R09      R18
  L3      R16        R17     R02 R08 R11 R14   R01 R03
  L2           R10 R12       R07     R04 R15   R13
  L1                     R02r R05r R07r R14r R15r R16r
```
(`r` = residual position after controls)

## Top treatment actions (ordered)

1. **R-09** — shipped: default-redact export + artifact secret warn-tripwire
2. **R-01** — OIDC + claim→tenant binding + mTLS passthrough shipped (ADR-019/020); residual = header trust-boundary + IdP-side tenant provisioning
3. **R-18** — calendar the first internal audit (external; cannot self-close)
4. **R-17** — TLS termination runbook → formal requirement in deployment docs (config gap)
5. **R-04** — write + exercise key-rotation runbook (config gap)
