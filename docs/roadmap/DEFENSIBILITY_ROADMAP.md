# Defensibility Roadmap — chronos-sched

Tracks moat maturation (M0→M6) per `docs/moat-register.yaml`. Product feature
work continues in CHANGELOG milestones; this roadmap is moat-gated.

## Now (M3 achieved this cycle)

- [x] Signed flight-recorder attestations + standalone `chronos verify` (ADR-017)
- [x] Moat register + evaluation methodology + measured baselines
- [x] AGENTS.md moat-preservation policy + PR template fields

## Next moat milestones

- **MOAT-VERIFY-STD → M4 (commercial):**
  - Publish bundle format spec + JSON Schema (docs/spec/).
  - Second-language reference verifier (Python) so non-Go CI can verify.
  - Optional `POST /v1/verify` for the console (rate-limited, size-capped).
  - Signing-key rotation/re-attestation procedure documented + tested.
- **MOAT-REPLAY-TIMELINE → M5 (compounding):**
  - Per-tenant failure-taxonomy rollups over journal history (local-only;
    seeds MOAT-RUN-INTEL without cross-tenant data movement).
- **MOAT-ZERO-INFRA → M4:**
  - Sovereign deployment guide (air-gapped key custody, offline verify,
    reproducible distroless image attestations e.g. cosign).
- **MOAT-TENANT-SEC → M4:**
  - OIDC or mTLS option beyond single bearer token for enterprise buyers.

## Deferred until demand

- Verifier ecosystem / trust-root hosting (network effects) — requires M4
  verification adoption first.
- Cross-tenant privacy-preserving benchmarks — requires lawful consent
  machinery + real volume.

## External dependencies honestly noted

M4+ moat stages require real deployments, customer consent for telemetry, and
(for trust-root/network effects) third-party adoption — these can't be built
unilaterally; the engineering foundations above are what *can*.
