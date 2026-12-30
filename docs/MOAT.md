# Moat blueprint (superseded)

This document's content has been consolidated into the authoritative
defensibility documentation:

- `docs/strategy/COMPETITIVE_MOATS.md` — moat strategy & primary selections
- `docs/strategy/MOAT_ARCHITECTURE.md` — how moats map to code invariants
- `docs/strategy/REPLICATION_CHALLENGE.md` — competitor replication analysis
- `docs/strategy/moat_register.yaml` — machine-readable moat register (M0–M6 status)
- `docs/roadmap/DEFENSIBILITY_ROADMAP.md` — moat milestones
- `docs/evaluation/` — benchmarking methodology & measured results


## Seven-Moat Evaluation & Maturity Audit (M0–M6)

| Moat Category | Role | Current Gate | Defensibility Hypothesis & Evidence Required to Advance |
| :--- | :--- | :--- | :--- |
| **1. Process Power** | Primary | `M2` | Deterministic domain workflows, exception recovery, and cryptographic auditability that generic AI wrappers cannot replicate cleanly. Advance to `M3` via reproducible workflow benchmarks in `benchmarks/`. |
| **2. Proprietary Resources** | Primary | `M2` | Domain-specific evaluation datasets, statutory/protocol rule graphs, and verified operational schemas. Advance to `M3` via versioned datasets and IP provenance register. |
| **3. Switching Costs** | Primary | `M1` | Earned through accumulated operational history, audit trails, and workflow integrations—with full data export/portability (never artificial lock-in). |
| **4. Counter-Positioning** | Secondary | `M1` | Open-core / local-first / sovereign / usage-metered economics that legacy enterprise incumbents cannot copy without cannibalizing seat-based or consulting margins. |
| **5. Brand Trust** | Supporting | `M2` | Security-by-design (`docs/THREAT_MODEL.md`), transparent benchmarks, zero fabricated claims, and verifiable audit outputs. |
| **6. Network Effects** | Conditional | `M0` | Activated only where multi-party custody, liquidity, shared threat intel, or ecosystem plugins genuinely compound utility per participant. |
| **7. Scale Economies** | Supporting | `M1` | Lower cost per verified outcome via deterministic local engines, intelligent caching, and cost-aware inference routing. |

## Competitor Replication Challenge

- **24 Hours (AI Coding Agent Clone):** Basic UI, generic REST endpoints, and superficial LLM prompt wrappers.
- **1 Week (Small Team):** Local schema validation, basic CLI, and synthetic demo fixtures.
- **3 Months (Funded Engineering Team):** Partial integrations and multi-tenant auth, but still lacking real-world edge-case hardening, regulatory/protocol acceptance, and held-out benchmark suites.
- **Multi-Year Defensible Core:** Compounding authorized operational intelligence, verified domain benchmarks, institutional trust/audit acceptance, and cross-workflow switching value documented in `docs/strategy/moat_register.yaml`.
