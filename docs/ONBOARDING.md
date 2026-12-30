# Design-Partner Onboarding — `chronos-sched`

Thanks for evaluating Chronos. This doc gets you from clone to a verified
evidence bundle in ~15 minutes, then maps the surfaces worth exercising
during the pilot and where to send feedback.

Chronos is a **durable workflow scheduler with a verifiable execution
record**: every run journals deterministic events you can replay, fork,
time-travel, and export as cryptographically signed evidence bundles that
*third parties can verify without our code*.

## 1. Fifteen minutes to first evidence

```bash
# Build (Go 1.26+, zero external deps — single static binary)
git clone https://github.com/creova-gif/chronos-sched && cd chronos-sched
go build -o bin/chronos ./cmd/chronos

# Terminal 1 — coordinator + worker (compose alternative: docker compose up)
./bin/chronos server start --db .chronos/chronos.db
./bin/chronos worker start --concurrency 2

# Terminal 2 — submit a workflow and watch it land
cat > hello.yaml <<'YAML'
name: hello-partner
tasks:
  - id: step1
    handler: sim
    params: {duration_ms: 200}
  - id: step2
    handler: sim
    depends_on: [step1]
    params: {duration_ms: 100}
YAML
./bin/chronos workflow run hello.yaml          # → run_id
./bin/chronos workflow list
./bin/chronos inspect-at <run_id> --checkpoint 2
```

Then the differentiator — evidence:

```bash
# Replay the journal byte-for-byte (determinism check)
./bin/chronos replay <run_id>

# Fork the timeline from a checkpoint, diff, merge
./bin/chronos fork <run_id> --checkpoint 2
./bin/chronos diff <run_id> <fork_id>

# Export a signed evidence bundle and verify it — no Go toolchain needed
./bin/chronos keygen -o attest                    # attest.pem + attest.pub.pem
./bin/chronos export <run_id> -o run.bundle.json --sign-key attest.pem
./bin/chronos verify run.bundle.json --pubkey attest.pub.pem
python3 tools/verify.py run.bundle.json --pubkey attest.pub.pem   # Python verifier
curl localhost:7420/v1/runs/<run_id>/verify      # or in place, no export
```

Open `http://localhost:7420/ui/` — the embedded console shows the DAG,
event stream, artifacts, and a per-run **Verify** action.

## 2. Surfaces worth exercising in the pilot

| Surface | What to try | Docs |
|---|---|---|
| REST API | Submit, pause/resume/cancel, fork/merge, SSE event stream, artifacts, DLQ | `docs/api/openapi.yaml` |
| Go SDK | `pkg/chronos` client — same endpoints, typed | README §6 |
| Time-travel | `inspect-at`, `fork`, `diff`, `merge`, `branches` | README §3 |
| Evidence | `export --sign-key` → `verify` (Go or Python) | `docs/spec/FLIGHT_BUNDLE_V1.md` |
| CI gate | Gate builds on verified evidence | `examples/ci-gate/` |
| Multi-tenancy | `X-Chronos-Tenant` isolation, per-tenant quotas, `tenant analytics` | README §4 |
| Ops | Drain a worker, webhook notifications, DLQ requeue, `gc` retention | `docs/OPERATIONS.md` |

## 3. Auth posture for your environment

Pick one — all produce per-actor audit records:

- **`--auth-token`** static bearer — fine for the pilot; audited as
  `static-token` break-glass.
- **OIDC** (`--oidc-issuer --oidc-audience [--oidc-tenant-claim]`) — your IdP
  mints short-lived JWTs; `sub` becomes the audit actor; the tenant claim
  binds subjects to allowed `X-Chronos-Tenant` values (ADR-019/020).
- **mTLS** (`--mtls-identity-header --mtls-tenants-header`) — if you already
  verify client certs at a proxy, pass the verified identity through.
  ⚠ The proxy MUST strip these headers inbound — see DEPLOYMENT §2.1.

## 4. Evidence to collect during the eval

- A signed bundle + `verify.py` JSON report (your auditors can re-verify it
  months later — that's the point).
- `chronos tenant analytics <tenant>` failure-taxonomy rollup.
- `audit=true` structured log lines for any mutation you ran.
- `docs/compliance/EVIDENCE_INDEX.md` — the auditor's map, useful for your
  own security review.

## 5. Feedback

File issues at `github.com/creova-gif/chronos-sched/issues` or reach your
pilot contact directly. Rough edges, missing endpoints, workflow shapes we
don't handle — all fair game.

**Known honest limits:** SQLite-backed (single-node or active-standby HA);
worker protocol is internal (your tasks run via handlers you register);
L4 replay-legality verification requires the Go toolchain or the
coordinator endpoint (spec + Python verifier cover L0–L3).
