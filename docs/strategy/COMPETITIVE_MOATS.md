# ChronosSched Competitive Moat Strategy

Status: Active · Owner: Justin Mafie · Register: `docs/moat-register.yaml`

This consolidates the earlier `docs/MOAT.md` blueprint into the authoritative
moat plan. Maturity claims follow the register (M0–M6); nothing here claims a
moat stronger than its evidence.

## The 7-Power Evaluation

| Moat | Fit for ChronosSched | Verdict |
|------|----------------------|---------|
| **Process power** | Pure deterministic engine + append-only journal + replay proofs + signed attestations. Verification of a run is a *repeatable procedure competitors can't offer* without a deterministic core. | **PRIMARY** |
| **Switching costs** | Journal history, timeline lineage, tenant config, attestation keys, CI verification gates accumulate per deployment. Honest retention — data is portable (bundle export). | **PRIMARY** |
| **Counter-positioning** | Single binary, SQLite WAL, zero external infra → sovereign/air-gapped deployments incumbents (Temporal, Airflow, Argo) can't match without abandoning their infra model. | **PRIMARY** |
| **Proprietary resources** | Event-journal replay verifier, bundle+attestation format, layered `VerificationReport` — original implementations; format is documented, implementation is ours. | Supporting |
| **Brand trust** | Honest guarantees (at-least-once, explicit `TASK_OUTCOME_AMBIGUOUS`, no exactly-once claims), measured benchmarks, threat model, security posture tests. | Supporting |
| **Scale economies** | Near-zero infra cost per run (no DB/queue clusters); reuse of journal for replay/fork/bundle means one storage layer serves N features. | Supporting |
| **Network effects** | A verification standard only creates effects when *third parties* verify bundles: verifier SDKs, trust roots, marketplaces. Premature today — real foundation is the open bundle spec. | Deferred (M0) |

## Primary Moats (focus through next milestones)

1. **MOAT-VERIFY-STD — Workflow-Execution Verification Standard.** Signed,
   replay-proven run bundles embeddable in CI gates and audits. This is the
   moat competitors are least able to copy: it requires determinism end-to-end.
2. **MOAT-REPLAY-TIMELINE — Deterministic Replay + Timeline Ops.** Fork/diff/
   merge/replay/inspect-at on recorded history; debugging and compliance
   workflows horizontal tools can't reproduce.
3. **MOAT-ZERO-INFRA — Sovereign Single-Binary Operation.** Counter-positioning
   against infra-heavy incumbents.

## What we deliberately are NOT

- Not a generic AI wrapper — no LLM call sits on the correctness path.
- Not a dashboard on someone else's scheduler — the engine *is* the product.
- Not data-hostage SaaS — bundles export everything; offboarding is `chronos
  export` per run.

## Compounding flywheel (target state)

runs → journal history → verified bundles → CI-gate adoption → more runs
recorded → richer longitudinal failure data → better scheduling heuristics +
public benchmarks → stronger standard adoption.

The flywheel only spins if verification is trusted by third parties, which is
why provenance (ADR-017) shipped before volume exists.
