# DEPLOYMENT.md — Production Deployment Runbook

How to run `chronos-sched` in production. Companion to `OPERATIONS.md`
(day-2 operations) and `POLICIES.md` §10 (deployment obligations).

## 1. Topology

```
                 ┌─────────────┐
  clients ──TLS─▶│ TLS proxy   │──HTTP──▶ chronos server (coordinator)
  console        │ (terminates │          ├── embedded /ui console
                 │  at edge)   │          ├── /v1 API + SSE
                 └─────────────┘          ├── /metrics (Prometheus)
                                          └── SQLite WAL journal (--db)
                                                    ▲
                 chronos worker ──HTTP──▶ poll/heartbeat/complete
```

- **Coordinator:** single binary, `chronos server start`. Stateless apart from
  the journal — all run truth lives in the SQLite WAL file at `--db`.
- **Workers:** `chronos worker start --coordinator <url>`; any number, any
  hosts; they poll over HTTP — no inbound ports needed.
- **Journal:** one file plus `-wal`/`-shm` sidecars. Co-locate on a local
  filesystem (not NFS — WAL needs mmap + fsync semantics).
- **HA (optional):** `--ha-id <id>` runs active-standby leader election
  against the same journal file; secondaries take over after `--ha-ttl`.

## 2. Coordinator flags (production set)

```bash
chronos server start \
  --addr 127.0.0.1:7420 \              # bind loopback; proxy terminates TLS
  --db /var/lib/chronos/chronos.db \
  --auth-token "$CHRONOS_AUTH_TOKEN" \ # or env CHRONOS_AUTH_TOKEN; break-glass when OIDC is enabled
  --oidc-issuer "https://login.example.com/<tenant>" \  # optional: enterprise SSO (ADR-019)
  --oidc-audience "chronos-api" \                       # required when --oidc-issuer is set
  --oidc-tenant-claim "chronos:tenants" \               # optional: claim→tenant binding (ADR-020)
  --rate-limit-rps 50 --rate-limit-burst 100 \
  --max-active-runs-per-tenant 500 \
  --webhook-url https://hooks.example.com/chronos \
  --webhook-secret "$CHRONOS_WEBHOOK_SECRET" \
  --webhook-block-private-ips \        # always set when webhooks are enabled
  --log-level info
```

Rules:

- **Never** expose the coordinator directly on a routable interface over plain
  HTTP (POLICIES §10). `--addr 127.0.0.1` + a TLS-terminating reverse proxy,
  or a private tailnet/VPN only.
- `CHRONOS_AUTH_TOKEN` via env/secrets manager, never in argv of a shared
  process list on untrusted hosts, never committed.
- `--webhook-block-private-ips` blocks SSRF to metadata/loopback/link-local
  targets; only omit it for webhooks you control on a trusted network.

Minimal reverse-proxy stanza (Caddy):

```caddy
chronos.internal.example.com {
    reverse_proxy 127.0.0.1:7420
}
```

(nginx equivalent: `proxy_pass http://127.0.0.1:7420;` with `proxy_http_version 1.1`
and no response buffering on `/v1/runs/*/events` — SSE needs unbuffered streams.)

### 2.1 mTLS passthrough (ADR-020)

For shops that verify client certificates at the proxy, the coordinator can
consume the verified identity as authentication. The proxy MUST strip these
headers from inbound client traffic and set them only after cert
verification — with `--mtls-identity-header` enabled, an exposed coordinator
lets callers forge identity by simply sending the header.

```nginx
server {
    ssl_verify_client on;
    ssl_client_certificate /etc/nginx/ca.crt;
    location / {
        proxy_pass http://127.0.0.1:7420;
        proxy_http_version 1.1;
        proxy_set_header X-Client-CN $ssl_client_s_dn_cn;
        # per-cert tenant allowlist — source from your own mapping (map, ACL,
        # or cert OU); here a static example binding all verified certs to acme:
        proxy_set_header X-Client-Tenants $allowed_tenants;  # via `map` on $ssl_client_s_dn
    }
}
```

```bash
chronos server start --mtls-identity-header X-Client-CN \
  --mtls-tenants-header X-Client-Tenants ...
```

Requests carrying a verified `X-Client-CN` authenticate as `mtls:<cn>` (audit
actor); `X-Client-Tenants` binds `X-Chronos-Tenant` to the asserted allowlist
(403 otherwise; absent tenants assertion fails closed). Bearer credentials
(static token, OIDC JWT) take precedence and still work alongside.

### 2.2 Claim→tenant binding for OIDC (ADR-020)

`--oidc-tenant-claim` binds JWT subjects to tenants without coordinator-side
state. Configure the IdP to emit the claim — a custom claim like
`chronos:tenants` (string or array) or a mapped `groups` claim — then:

```bash
chronos server start --oidc-issuer ... --oidc-audience chronos-api \
  --oidc-tenant-claim chronos:tenants
```

Tokens lacking the claim get zero tenants (fail closed); the static
`--auth-token` break-glass stays all-tenant by design.

## 3. Workers

```bash
chronos worker start \
  --coordinator https://chronos.internal.example.com \
  --concurrency 8 \
  --resources cpu=4,mem_mb=16384
```

- Workers authenticate with the same bearer token (`CHRONOS_AUTH_TOKEN`) and
  may set `CHRONOS_TENANT` to scope polling to one tenant.
- Drain before maintenance: `chronos worker drain <worker_id>` — finishes
  in-flight leases, stops polling.
- Fencing tokens make duplicate delivery safe: a stale worker finishing a
  re-leased task is rejected by the engine, not silently double-committed.

## 4. Tenancy

- Every request may carry `X-Chronos-Tenant: <id>`; runs are stamped to the
  submitting tenant, and all run-scoped endpoints return 404 (not 403) for
  cross-tenant access.
- Default tenant is `default` when the header is absent.
- Tenant removal: `chronos tenant offboard <id> --confirm <id>` —
  irreversible; export evidence first (OPERATIONS §5).

## 5. Observability

- **Health:** `GET /healthz` (liveness), `GET /readyz` (readiness —
  reports `active_runs`, `workers`).
- **Metrics:** `GET /metrics` (Prometheus). Alert on:
  - `chronos_auth_denied_total` — sustained growth = credential probing
  - `chronos_tenant_denied_total` — cross-tenant access attempts
  - `chronos_rate_limited_total` — legit traffic vs limit mis-sizing
  - `readyz` non-ready for >60s
  - WAL file growth vs retention horizon (POLICIES §7)
- **Logs:** structured JSON to stdout — ship to a durable sink with ≥90-day
  retention (POLICIES §10). `audit=true` records are the security-audit
  stream; do not filter them out.
- **NTP:** host clock sync is required — `ts_ns` ordering and lease TTLs
  assume it.

## 6. Attestation keys (export-time signing)

- Generate once per deployment epoch: `chronos keygen -o attest-<epoch>`
  (private `0600`, public `0644`).
- Store the private key in a secrets manager or encrypted volume; distribute
  the **public** key to every verifier (CI gates, auditors) over a trusted
  channel — pinned `key_id` prevents silent substitution.
- Rotation and compromise procedure: `OPERATIONS.md` §6.

## 7. Upgrades

1. `chronos doctor --db <journal>` on a snapshot copy first.
2. Snapshot the journal (OPERATIONS §2 backup procedure).
3. Stop workers (`worker drain`), then the coordinator.
4. Swap the binary, restart coordinator, restart workers.
5. `chronos doctor --db <journal> --coordinator <url>` and verify a sampled
   run: `chronos workflow verify <run_id>`.

Schema migrations are expand-on-open (idempotent `CREATE TABLE/INDEX IF NOT
EXISTS`); no separate migration step.
