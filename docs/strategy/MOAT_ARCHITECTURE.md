# Moat Architecture — How Defensibility Maps to Code

## The verification moat is layered, not single-point

```
┌─────────────────────────────────────────────────────────┐
│  flight-recorder bundle (chronos.flight-bundle/v1)      │
│  ┌─────────────┐  ┌──────────────┐  ┌─────────────────┐ │
│  │ SHA-256      │  │ Ed25519 sig  │  │ replay proof    │ │
│  │ integrity    │  │ provenance   │  │ legality        │ │
│  └─────────────┘  └──────────────┘  └─────────────────┘ │
│        ↑ all cover the same canonical (Run, Events)      │
└─────────────────────────────────────────────────────────┘
```

Each layer answers a different auditor question:

- **Checksum** — "was this file altered after export?" (integrity)
- **Signature** — "did the coordinator holding key K produce this?" (provenance)
- **VerifyReplay** — "is this event stream a legal execution of this DAG?"
  (structural truth — catches nonsense even with a valid checksum)
- **Workflow hash** — "is this the same workflow definition?" (identity)

`InspectBundle` reports each layer independently: a tampered `worker_id`
fails integrity+provenance while replay stays green — the report shows exactly
which layer caught it. That layered report *is* the product's evidence surface.

## Key custody boundary (operator responsibility)

- `chronos keygen` writes PKCS8 PEM `0600`; the process never transmits keys.
- Bundle signing happens client-side at export; the coordinator DB never
  stores private keys.
- Rotation/re-attestation flows are **not built** — tracked in the register
  under MOAT-VERIFY-STD risks.
- Enterprise HSM/KMS: `SignerFunc`-style interface is a documented future
  seam, not yet implemented.

## Why determinism is the actual moat

Every defensible feature reduces to: *the journal is a total order of
deterministic transitions*. Fork, diff, merge, replay, inspect-at, bundle
verification, attestation — all downstream of ADR-001. Any PR that introduces
wall-clock dependence, map-iteration nondeterminism, or external-state reads
into `internal/engine` Step/Fold weakens every moat simultaneously. The moat
regression guard is therefore: **the engine stays pure** (see AGENTS.md §5).

## Open-core boundary (current)

| Layer | Status |
|-------|--------|
| Engine, journal, replay, bundles, signing, verify CLI, TUI, web console, SDK | Open (MIT) |
| Managed control plane, hosted verification trust root, cross-tenant analytics | Not built — reserved commercial surface |

The open core must stay *fully usable standalone*; commercial surface adds
operated trust/hosting, not withheld verification.
