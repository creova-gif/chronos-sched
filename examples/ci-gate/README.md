# CI-Gate Verify Example

Turn flight-recorder bundles into a build gate: your pipeline produces a
signed evidence bundle, a job verifies it, and the build **fails** unless
every check passes — format, `checksum_sha256`, workflow hash, and the
Ed25519 signature against a pinned public key.

Two artifacts, same gate:

- **`verify-bundle.sh`** — portable script (bash + `python3` ≥3.9, zero
  Python deps). Drop it in any CI (GitLab, Jenkins, Buildkite, GHA).
- **`verify-bundle.yml`** — a ready-to-adapt GitHub Actions workflow.

## Trust model

- **Pin the public key in the repo**, not in a CI secret. A leaked secret
  can substitute a forgeable signer; a committed key can't without a
  visible commit. (Rotate via the ceremony in `docs/OPERATIONS.md` §6 —
  `checksum_sha256` survives re-attestation, so chains stay comparable.)
- **`--pubkey` implies "require signed"**: unsigned bundles fail. That is
  the property you want — the gate exists so "green" means "verified
  evidence", not "some JSON was uploaded".
- **What this gate covers:** provenance + integrity of the bundle itself.
  What it does *not* cover: whether the underlying run was *correct* —
  that's replay (`chronos replay`), which needs the Go toolchain or the
  coordinator's `GET /v1/runs/{id}/verify` endpoint.

## Minimal usage

```bash
# Any CI:
examples/ci-gate/verify-bundle.sh evidence/run.bundle.json \
  --pubkey ci/keys/chronos-attest.pub.pem
```

Exit codes: `0` verified · `1` a check failed (tampered, unsigned, wrong
signer) · `2` usage/IO error.

## Spec

The verification semantics live in `docs/spec/FLIGHT_BUNDLE_V1.md`; the
reference verifier (`tools/verify.py`) implements L0–L3 and is
cross-tested against the Go implementation on deterministic vectors.
