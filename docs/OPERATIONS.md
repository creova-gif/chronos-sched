# OPERATIONS.md — Day-2 Operations Runbook

Procedures for operating `chronos-sched` in production: backup/restore,
retention, deletion, incident evidence handling, and attestation key
custody. Companion to `DEPLOYMENT.md` (installation) and `POLICIES.md`
§§3, 7, 8, 10 (the policy statements these procedures implement).

Every procedure here is written to be *exercised*, not just documented —
record each drill in the ops log (POLICIES §7 requires at least annual
restore-drill evidence for ISO 27001 A.8.14).

## 1. Health checks

```bash
curl -sf https://chronos.internal.example.com/healthz     # liveness
curl -sf https://chronos.internal.example.com/readyz      # readiness + counts
chronos doctor --db /var/lib/chronos/chronos.db \
  --coordinator http://127.0.0.1:7420                     # full local check
```

`readyz` reports `active_runs` and `workers` — a healthy quorum is ≥1
non-draining worker while runs are active.

## 2. Backup

The SQLite WAL journal is the single system of record. Back it up with a
consistent snapshot — never a raw `cp` while the coordinator holds it open.

```bash
# Consistent online snapshot (checkpoints WAL into a single image):
sqlite3 /var/lib/chronos/chronos.db ".backup '/backups/chronos-$(date +%F).db'"

# Verify the snapshot is readable before trusting it:
chronos doctor --db /backups/chronos-$(date +%F).db
```

Suggested cadence (POLICIES §7): daily snapshot + pre-upgrade snapshot.
Keep per-run evidence bundles independent of the journal file:

```bash
chronos export <run_id> --db /var/lib/chronos/chronos.db \
  -o evidence-<run_id>.bundle.json --sign-key /secrets/attest.pem

# Note: export redacts sensitive-key payload values by default (R-09). The
# bundle stays self-consistent — checksum/signature cover the redacted
# content and the bundle is marked "redacted": true. Add --redact=false
# when a full-fidelity internal archive is required.
```

## 3. Restore & recovery drill

Quarterly (or every release):

```bash
# 1. Restore snapshot to a scratch path — never overwrite the live journal.
cp /backups/chronos-2025-01-15.db /tmp/restore-test.db

# 2. Structural check.
chronos doctor --db /tmp/restore-test.db

# 3. Replay-verify a sampled terminal run end-to-end.
chronos replay <run_id> --db /tmp/restore-test.db
chronos export <run_id> --db /tmp/restore-test.db -o /tmp/r.bundle.json
chronos verify /tmp/r.bundle.json --json

# 4. Record the drill (date, run sampled, result) in the ops log.
```

A restore is *promoted* by pointing `--db` at the restored file — the file
is the state; no rebuild step exists.

## 4. Retention

```bash
# Always dry-run first — pruning is irreversible.
chronos gc --db /var/lib/chronos/chronos.db --older-than 720h --dry-run
chronos gc --db /var/lib/chronos/chronos.db --older-than 720h
```

Rules (POLICIES §§7–8):

- Export any run under evidentiary hold **before** pruning or deletion.
- `gc` cascade-deletes events, artifacts, dead letters, tenant rows, and
  idempotency keys — not just the run record.
- No `gc`, `workflow delete`, or `tenant offboard` on runs involved in an
  open incident (evidence-freeze rule, POLICIES §8).

## 5. Deletion procedures

```bash
# Single terminal run (refuses non-terminal runs and lineage parents):
chronos export run_001 --db /var/lib/chronos/chronos.db \
  -o run_001.bundle.json --sign-key /secrets/attest.pem   # first
chronos workflow delete run_001 --confirm

# Tenant dissolution (all runs + tenant records; refuses while any run is
# non-terminal):
chronos tenant offboard acme --confirm acme
```

Both emit `run_delete` / `tenant_dissolve` `audit=true` records. There is
no undo — the export step is the recovery path.

## 6. Attestation key custody & rotation

Custody: private keys live only in the secrets manager or an encrypted
volume — `0600` on disk, never in the repo, the journal, or CI logs.
The public key is distributed to verifiers (CI gates, auditors) with its
`key_id` pinned.

**Rotation ceremony** (planned or on suspected compromise — RISK R-04):

```bash
# 1. Generate the next keypair on a trusted host.
chronos keygen -o attest-2025Q2        # → .pem (0600) + .pub.pem; prints key_id

# 2. Re-attest every run still under evidentiary need. Re-exporting with the
#    new key produces a fresh attestation over the same canonical payload —
#    checksum_sha256 is unchanged, only signer_key_id + signature change.
#    (--redact=false keeps byte-parity with pre-existing full-fidelity
#    bundles; a redacted re-export is also valid but produces a NEW checksum.)
chronos export run_001 --db /var/lib/chronos/chronos.db --redact=false \
  -o run_001.bundle.v2.json --sign-key attest-2025Q2.pem
chronos verify run_001.bundle.v2.json --pubkey attest-2025Q2.pub.pem --json

# 3. Update every consumer's --pubkey pinning to the new public key and add
#    the new key_id to the accepted signer set.
# 4. Record in the ops log: old key_id, new key_id, rotation date, reason.
# 5. Securely erase or archive-seal the old private key.
```

Semantics verifiers must understand:

- Rotation does **not** invalidate prior attestations — old signatures still
  verify against the old public key. Consumers decide which `signer_key_id`s
  are currently accepted.
- On **compromise**: revoke the old `key_id` everywhere immediately, then
  re-attest bundles still relied upon. Re-attestation proves the journal
  content survived (checksum + replay still pass); it does not back-date
  trust in the compromised window — record the window in the incident log.

## 7. Webhook secret rotation

1. Generate a new secret in the secrets manager.
2. Restart the coordinator with `--webhook-secret` updated (env preferred).
3. Consumers re-register/verify signatures on the next delivery — there is
   no key-id envelope for webhooks, so cutover is at-restart.

## 8. Incident evidence handling (POLICIES §8)

```bash
# Freeze: drain workers to quiesce new work, NOT to stop verification.
chronos worker drain <worker_id>

# Preserve: export involved runs BEFORE any gc/delete touches them
# (full fidelity for forensics → --redact=false; the export stays internal).
chronos export <run_id> --db /var/lib/chronos/chronos.db --redact=false \
  -o incident-<date>-<run_id>.bundle.json --sign-key /secrets/attest.pem
chronos verify incident-*.bundle.json --pubkey attest.pub.pem --json

# Capture: snapshot the journal + stdout logs (they carry audit=true records).
sqlite3 /var/lib/chronos/chronos.db ".backup '/evidence/chronos-incident-<date>.db'"
```

Then remediate → postmortem → update `RISK_REGISTER.md`.
