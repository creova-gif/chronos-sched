# Competitor Replication Challenge — chronos-sched

Assume the attacker has frontier models, AI coding agents, senior engineers,
funding, and full access to our public repo + UI.

## Replication timeline assessment

| Capability | Replication difficulty | Why |
|---|---|---|
| Cron scheduler + YAML DAG + retries | **24h** | Commodity. Temporal/Airflow already do it. |
| Worker fleet, heartbeats, HTTP API, basic TUI | **1 week** | Standard plumbing; cloneable from our public code shape. |
| SQLite WAL event journal, fencing tokens, DLQ, idempotency | **1 month** | Well-understood patterns; needs care but no research. |
| **Deterministic replay + fork/diff/merge on recorded runs** | **~6 months** | Requires pure engine design from day one; retrofitting onto a nondeterministic runtime is a rewrite, not a feature. Our chaos/e2e suites encode the hard cases (SIGKILL mid-lease, ambiguous outcomes, live fork during recovery). |
| **Signed verifiable run bundles adopted as a CI/audit gate** | **1–2 years** | Technical part (Ed25519 + canonical form) is weeks; the *standard* part — third parties pinning our format in their gates — needs adoption, docs, verifier SDKs, trust. That lead only compounds if we ship verification tooling early (done: ADR-017). |
| Longitudinal run intelligence across tenants | **Years** | Requires production volume + lawful data rights; doesn't exist yet for us either (M0). |

## Where we are weakest (honest)

- **Feature breadth:** Argo/Temporal/Airflow beat us on integrations, UI depth,
  and ecosystem today. We do not out-feature them — we out-*verify* them.
- **Verifier reach:** only Go tooling verifies bundles today. A competitor
  could ship a Python/JS verifier story faster *if* they had a deterministic
  journal — they don't, but the spec must spread before it does.
- **Single-node SQLite ceiling:** horizontal scale-out beyond one writer is a
  real limit; HA is active-standby, not multi-primary. Incumbents win on raw
  throughput claims.

## Hardening actions (ranked)

1. Publish the bundle format as a documented spec (format doc + JSON Schema).
2. Second-language reference verifier (Python) — cheap, compounds the standard.
3. Longitudinal failure-taxonomy rollups (MOAT-RUN-INTEL M1) — start the data
   flywheel locally per tenant.
4. Keep engine purity a CI-guarded invariant (moat regression guard).
