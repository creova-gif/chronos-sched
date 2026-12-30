# ADR-017: Signed Flight-Recorder Attestations & Standalone Bundle Verification

- **Status:** Accepted
- **Owner:** Justin Mafie

## Context

The flight-recorder bundle format (`chronos.flight-bundle/v1`, ADR-007) makes a
run tamper-*evident*: `VerifyBundle` recomputes a SHA-256 checksum over the
canonical `(Run, Events)` payload and replays the event stream through the pure
engine to prove structural legality. Two gaps remained before bundles could
function as a *verification standard* — the primary competitive moat:

1. **No provenance.** A SHA-256 checksum detects accidental corruption, but an
   attacker (or a counterparty disputing an outcome) can regenerate a valid
   checksum over fabricated events. Nothing binds a bundle to the coordinator
   that produced it, so "my run passed" claims are unfalsifiable.
2. **No standalone verification UX.** Verification was only reachable through
   `chronos import` (mutating — writes to a journal) or `chronos replay`
   (requires the source database). A CI pipeline, auditor, or counterparty that
   receives a `bundle.json` had no read-only way to check it.

## Decision

**Ed25519 attestation signatures as an optional extension of v1 bundles.**

- `FlightBundle` gains `signer_key_id` and `signature_ed25519` fields. The
  signature covers the *same canonical `(Run, Events)` bytes* that
  `ChecksumSHA256` covers — one canonical form, two complementary guarantees
  (integrity + provenance). Because older parsers ignore unknown JSON fields,
  signed bundles remain loadable and verifiable by pre-ADR-017 tooling; the
  format version stays `v1`.
- `export.SignBundle` / `export.ExportBundleSigned` sign with a PKCS8 PEM
  Ed25519 private key. `signer_key_id` is the first 16 hex chars of
  `SHA-256(public_key)` — a fingerprint, not a secret — so verifiers can match
  a bundle to the expected signing key before doing signature math.
- `export.InspectBundle` returns a layered `VerificationReport`: every check
  (format, checksum, workflow hash, replay invariants, signature) is reported
  independently rather than fail-fast. This matters in practice — a tampered
  `worker_id` fails checksum and signature while replay still passes, and
  consumers should see *which layer* caught the problem.
- **CLI surface:**
  - `chronos keygen [-o base]` writes `base.pem` (0600) + `base.pub.pem`.
  - `chronos export --sign-key key.pem` produces signed bundles.
  - `chronos verify <bundle.json> [--pubkey key.pub.pem] [--json]` — pure
    offline verification, no store mutation, non-zero exit on any failed check.
    `--pubkey` *requires* a valid signature from that key; without it, unsigned
    bundles still pass with `signature=absent` reported.
- **Layered semantics are intentional:** checksum = integrity, signature =
  provenance, replay = structural legality, workflow hash = spec identity.
  Verification consumers pin whichever layers their threat model needs.

## Alternatives Considered

- **HMAC shared-secret signing:** simpler but symmetric — the verifier must
  hold the secret, so bundles can't be verified by third parties without
  becoming forgeable. Asymmetric Ed25519 keeps verification capability public
  while signing stays private.
- **Bump format to `flight-bundle/v2`:** rejected — signatures are additive
  metadata; forcing v2 would break round-trip compat for existing bundles and
  tooling for no security benefit.
- **Sign individual events instead of the bundle:** per-event signatures enable
  partial verification but 10-20x the signature overhead and complexity; the
  bundle-level checksum already binds the complete ordered stream.
- **A `POST /v1/verify` HTTP endpoint:** deferred — uploading arbitrary bundles
  to the coordinator adds attack surface (parse cost, memory) that the offline
  CLI/SDK path avoids. Can be revisited if the console needs it.
- **KMS/HSM key custody:** out of scope for the local-first binary; the PKCS8
  PEM seam lets enterprises wrap key custody themselves today, and a
  `SignerFunc` interface can be added if HSM demand materializes.

## Consequences & Failure Modes

- **Forgery now requires key compromise**, not just regenerating a checksum.
  CI gates can pin `--pubkey` to a release-signing key.
- **Key custody is the operator's problem.** A lost key can't re-sign history;
  a leaked key requires rotation + re-attestation workflows (not yet built).
  Documented in `docs/strategy/MOAT_ARCHITECTURE.md`.
- **Unsigned bundles are still first-class** — signature absence is reported,
  never silently treated as failure unless `--pubkey` demands it.
- **Determinism preserved:** signing happens *after* `ExportBundle` computes
  the checksum over the canonical payload; `RedactEvents` runs before signing
  so a redacted+signed bundle verifies exactly as exported.
