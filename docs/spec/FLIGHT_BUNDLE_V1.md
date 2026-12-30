# Flight Bundle Format — `chronos.flight-bundle/v1`

- **Status:** Stable (backward-compatible; unsigned bundles remain valid)
- **Canonical implementations:** `internal/export/bundle.go`, `internal/export/attest.go` (Go); `tools/verify.py` (Python reference verifier)
- **Related:** ADR-017 (attestations), `docs/THREAT_MODEL.md` (trust model)

A flight bundle is a portable, tamper-evident snapshot of one workflow run: its
run record plus the fully resolved event stream (sequence 1..N, including
resolved lineage prefixes for forks). Third parties can verify **integrity**
(SHA-256 checksum), **provenance** (optional Ed25519 attestation), and —
with a conformant engine — **legality** (deterministic replay) independently
of the producing deployment.

## 1. Bundle object

Top-level JSON object, encoded UTF-8.

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `format_version` | string | yes | Exactly `chronos.flight-bundle/v1` |
| `exported_at_ns` | int64 | yes | Export wall-clock, nanoseconds since Unix epoch. Metadata only — NOT covered by checksum/signature. |
| `run` | object | yes | Run record (§2) |
| `events` | array | yes | Resolved event stream, ascending `seq` (§3). May be empty. |
| `checksum_sha256` | string | yes | Lowercase hex SHA-256 of the canonical payload (§4) |
| `signer_key_id` | string | no | First 16 hex chars of SHA-256(public key) — a fingerprint, not a secret |
| `signature_ed25519` | string | no | Lowercase hex Ed25519 signature over the canonical payload bytes (§5) |
| `redacted` | boolean | no | When true, event payloads were scrubbed of sensitive-key values (`"[REDACTED]"` substitutions) **before** the checksum was computed — the bundle remains self-consistent: checksum, signature, and replay all cover the redacted content. Verifiers MUST NOT treat redaction as tampering. |

Decoders MUST ignore unknown top-level fields (forward compatibility).

## 2. `run` object (canonical field order)

Serialization order matters — the canonical payload uses this exact order:

| # | Field | JSON type | Omit rule |
|---|-------|-----------|-----------|
| 1 | `run_id` | string | never |
| 2 | `parent_run_id` | string | omit if `""` |
| 3 | `fork_from_seq` | integer | omit if `0` |
| 4 | `workflow_name` | string | never |
| 5 | `workflow_hash` | string | never (may be `""`) |
| 6 | `workflow_yaml` | string | never — the full workflow definition |
| 7 | `status` | string | never — `PENDING\|RUNNING\|PAUSED\|COMPLETED\|FAILED\|CANCELLED` |
| 8 | `created_at_ns` | integer | never |

## 3. `events[]` objects (canonical field order)

| # | Field | JSON type | Omit rule |
|---|-------|-----------|-----------|
| 1 | `run_id` | string | never |
| 2 | `seq` | integer | never — strictly ascending from 1 |
| 3 | `ts_ns` | integer | never |
| 4 | `event_type` | string | never — e.g. `RUN_STARTED`, `TASK_LEASED`, `TASK_COMPLETED`, `CHECKPOINT_SAVED`, `RUN_COMPLETED` |
| 5 | `task_id` | string | omit if `""` |
| 6 | `attempt` | integer | omit if `0` |
| 7 | `fencing_token` | integer | omit if `0` |
| 8 | `worker_id` | string | omit if `""` |
| 9 | `payload` | any JSON value | omit if absent/null |

`payload` is opaque event data. During canonicalization its value is
**compacted** (all insignificant whitespace removed, strings HTML-escaped per
§4.4) — equivalent to Go's `json.RawMessage` marshal behavior, which compacts
rather than emitting source bytes verbatim. Document key order inside payload
and numeric literal text are preserved.

## 4. Canonical payload (the hashed/signed bytes)

The checksum and signature cover **the same byte string**:

```
canonical := {"run":<run>,"events":[<event>,...]}
```

constructed under Go's `encoding/json` rules, which for interoperability are
defined here exhaustively:

1. **Field order** — struct order exactly as listed in §2/§3 and the two
   top-level keys `run` then `events`. No reordering.
2. **Separators** — `{"k":v,"k2":v2}` and `[a,b]` — no whitespace anywhere.
3. **Omission** — apply §2/§3 omit rules; omitted keys do not appear.
4. **String escaping** — Go-compatible:
   - `"` → `\"`  `\` → `\\`  `\n` → `\n`  `\r` → `\r`  `\t` → `\t`
   - other control chars < U+0020 → `\u00xx` (lowercase hex; note `\b`→`\u000b`, `\f`→`\u000c`)
   - **HTML-unsafe**: `<` → `\u003c`, `>` → `\u003e`, `&` → `\u0026`
   - U+2028 → `\u2028`, U+2029 → `\u2029`
   - all other characters → raw UTF-8
   - invalid UTF-8 → `\ufffd` (replacement char)
5. **Integers** — decimal, no leading zeros, `-` only when negative.
6. **`payload`** — compacted, not verbatim: parse the value, re-emit with no
   insignificant whitespace and §4.4 string escaping, preserving document key
   order and numeric literal text (equivalent to Go `json.RawMessage`, whose
   marshal path compacts and HTML-escapes).
7. **JSON `null` inside `events[i].payload`** stays `null`. Canonical producers
   omit `payload` rather than emitting `null`.

> **Why compacted payload:** Go stores `payload` as `json.RawMessage`. When the
> containing object is marshaled, Go runs `appendCompact` over the raw bytes —
> stripping insignificant whitespace and applying HTML escaping — rather than
> copying them verbatim. A conforming verifier must therefore re-encode the
> decoded value; splicing source bytes is wrong whenever the bundle document
> contains whitespace inside a payload (pretty-printed bundles do).

## 5. Ed25519 attestation

- **Algorithm:** Ed25519 (RFC 8032), pure — no prehash, no context.
- **Signed message:** the exact canonical payload bytes of §4 (the same bytes
  hashed by `checksum_sha256`).
- **`signature_ed25519`:** lowercase hex, 128 chars (64 bytes).
- **`signer_key_id`:** `hex(SHA-256(public_key_bytes))[0:16]` — 16 hex chars.
- **Key encodings:**
  - Private: PKCS#8 (`-----BEGIN PRIVATE KEY-----`), file mode `0600`
  - Public: PKIX/SPKI (`-----BEGIN PUBLIC KEY-----`) — DER prefix
    `302a300506032b6570032100` + 32 raw key bytes
- Generation: `chronos keygen -o <name>` → `<name>.pem` + `<name>.pub.pem`

## 6. Verification procedure (layered report)

A verifier reports each layer independently — a bundle can pass integrity
while failing provenance or legality:

| Layer | Check | Semantics |
|-------|-------|-----------|
| L0 Format | `format_version == "chronos.flight-bundle/v1"` | Structural accept |
| L1 Integrity | recompute §4 bytes → SHA-256 → compare `checksum_sha256` (constant-time) | Detects any byte-level tamper in `run`/`events` |
| L2 Identity | parse `workflow_yaml` → DAG → recompute `workflow_hash` → compare | Detects run-record/workflow substitution |
| L3 Provenance | if `signature_ed25519` present and a public key is supplied: key-ID match → Ed25519 verify over §4 bytes | Detects forgery & signer substitution |
| L4 Legality | replay the event stream through a conformant engine (`VerifyReplay`): task/lease/fencing/checkpoint invariants | Detects impossible executions that still hash correctly |

Notes:
- L3 with no key supplied → `signed` reported, `signature_checked=false` — NOT a failure.
- L4 requires an engine implementation; the Python reference verifier performs
  L0–L3 and reports `replay_checked=false`. Only the Go toolchain performs L4
  today (`chronos verify`, `VerifyBundle`, `InspectBundle`).
- `exported_at_ns` is outside the signed payload by design: it attests export
  time, not execution truth. Verifiers MUST NOT include it in §4 bytes.
- `GET /v1/runs/{id}/verify` performs the same L0–L4 checks against the live
  journal without export: the coordinator rebuilds the bundle in memory and
  returns a `VerificationReport` (HTTP 200 whenever verification could run;
  the report's per-check booleans are the verdict). The journal holds no
  signature, so `signature_checked` is always false on this endpoint — L3
  provenance requires an exported, signed bundle.

## 7. Reference artifacts

- JSON Schema: `docs/spec/flight-bundle-v1.schema.json`
- Python reference verifier (zero deps, L0–L3): `tools/verify.py`
- Cross-implementation test vectors: `tools/testdata/` — generated by the Go
  toolchain, consumed by `tools/verify.py`; regenerated and diffed by
  `internal/export/vector_test.go`.
- Live-journal verification endpoint (L0–L4, unsigned): `GET /v1/runs/{id}/verify`.
