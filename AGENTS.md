# Shared Engineering Standards (Antigravity, Claude, Devin, GStack)

1. **Architecture & Decisions:** Record every non-trivial design choice in `docs/adr/` using `docs/adr/000-template.md`.
2. **Code Quality & Static Analysis:**
   - **Python:** Python 3.12+, `mypy --strict`, `ruff check`, Pydantic v2. Never use bare `except Exception: pass`.
   - **Rust:** `rustfmt`, `cargo clippy -- -D warnings`, `cargo audit`. Never use `.unwrap()` or `.expect()` in production paths.
   - **Go:** `gofmt`, `go vet ./...`, `go test -race ./...`. Always check returned errors explicitly.
3. **Testing & Verification:** Every PR must include deterministic unit tests. Never claim benchmarks without running them.
4. **Security:** Never commit `.env` files, API keys, or PII/PHI fixtures.
5. **Moat-Driven Engineering (permanent policy):**
   - The product's defensibility rests on **engine determinism**: `internal/engine` Step/Fold must remain pure — no wall-clock reads, no map-iteration-order dependence, no external-state reads on the correctness path. Every replay/fork/verify feature depends on it.
   - The **flight-recorder verification standard** (bundles, checksums, Ed25519 attestations, `chronos verify`) is a primary moat: changes to `internal/export` must preserve backward compatibility of `chronos.flight-bundle/v1` and keep `VerifyBundle`/`InspectBundle` semantics honest.
   - Before merging a significant feature, state: (a) customer problem, (b) which moat in `docs/strategy/moat_register.yaml` it strengthens or why it's needed anyway, (c) verification evidence. Never regress an `Mx` status without a recorded reason.
   - Claims discipline: measured results only; mark synthetic vs laboratory vs production numbers; never assert competitor comparisons without reproduced baselines.


## Moat-Driven Product Engineering Policy (Permanent Directive)

Every engineering task, architecture decision, and pull request in this repository MUST treat competitive defensibility as a first-class engineering requirement:

1. **Build Product + Moats Together:** Never ship easily replicated CRUD wrappers or defer defensibility to post-launch.
2. **Seven-Moat Evaluation:** Evaluate significant features against the seven moats — **Process Power**, **Proprietary Resources**, **Switching Costs** (value-driven, never data hostage), **Counter-Positioning**, **Brand Trust**, **Network Effects** (only where genuinely applicable), and **Scale Economies** — prioritizing the 2–3 primary moats documented in `docs/strategy/moat_register.yaml`.
3. **Honest Moat Maturity Gates (M0–M6):**
   - `M0` Hypothesis → `M1` Research → `M2` Prototype → `M3` Verified (reproducible benchmark) → `M4` Commercial (paying customer validation) → `M5` Compounding → `M6` Durable.
   - Never classify a documented plan as an implemented moat or a prototype as a proven durable advantage.
4. **Replication Challenge:** Before major milestones, test what a competitor with frontier AI coding agents could clone in 24h / 1 week / 3 months and harden the multi-year defensible core.
5. **Lawful Data Rights & Portability:** Never train on or reuse customer data without explicit authorization. Keep customer data exportable and portable.
6. **Living Moat Register:** Update `docs/strategy/moat_register.yaml` whenever capabilities, benchmarks, or maturity gates advance.
