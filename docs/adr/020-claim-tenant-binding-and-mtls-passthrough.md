# ADR-020: Claim→Tenant Binding & mTLS Identity Passthrough

- **Status:** Accepted
- **Owner:** Justin Mafie

## Context

ADR-019 shipped authentication: OIDC JWTs prove *who* the caller is and the
static token remains a break-glass credential. But authorization stayed
self-asserted — **any authenticated credential could name any
`X-Chronos-Tenant`**, so tenant isolation rested on caller honesty. For
design-partner multi-tenant deployments that is the gap an IdP admin
immediately asks about. The moat register also lists "mTLS identity
passthrough" as the remaining MOAT-TENANT-SEC milestone for shops that
already terminate client certs at a proxy (nginx, envoy, service mesh).

## Decision

Two independent mechanisms, both fail-closed:

1. **Claim→tenant binding.** `OIDCConfig.TenantClaim` (flag
   `--oidc-tenant-claim` / `CHRONOS_OIDC_TENANT_CLAIM`) names a JWT claim —
   string or string array, e.g. `chronos:tenants` or a mapped `groups` —
   listing the tenant IDs the subject may access. `AuthMiddlewareWithConfig`
   denies with 403 when the resolved `X-Chronos-Tenant` (or `default`) is not
   in the claim; `auth_tenant` denials are audit-logged like `auth_bearer`.
   A token lacking the claim gets **zero tenants**. The static token is
   unaffected: break-glass is deliberately all-tenant (already audited as
   `static-token`).
2. **mTLS identity passthrough.** `--mtls-identity-header` /
   `--mtls-tenants-header` name trusted-proxy headers carrying the verified
   client-cert identity and its comma-separated tenant allowlist. A request
   with no Bearer credential but a present identity header authenticates as
   `mtls:<identity>`; when the tenants header is configured the same 403
   binding applies, and its absence on a request denies (the proxy always
   asserts it for verified certs — absence means an unasserted caller).

Credential precedence is unchanged: static token → OIDC JWT → mTLS header →
401. Bearer always wins over passthrough headers.

## Alternatives Considered

- **Role/permission model in-process:** a tenant→subject map stored in
  SQLite would enable coordinator-side policy management but duplicates the
  IdP's group data and adds a sync/invalidation problem. Claims are the IdP's
  source of truth; enforcing them keeps onboarding to IdP-side changes only.
- **In-process mTLS termination:** stronger binding (the cert is verified at
  the coordinator itself) but requires the coordinator to serve TLS — cert
  lifecycle, rotation, HA termination semantics. The trusted-proxy header
  contract covers the design-partner deployment shape where TLS already
  terminates at the edge.
- **Allow-when-claim-absent semantics:** more forgiving to IdPs that don't
  emit the claim, but silently disables the control an operator explicitly
  configured. Fail-closed matches the flag's intent.

## Consequences & Failure Modes

- **Trusted-proxy contract (documented in DEPLOYMENT):** the identity/tenants
  headers are only honored when explicitly enabled; the proxy MUST strip them
  from inbound client traffic and set them only after cert verification.
  Exposing the coordinator directly with `--mtls-identity-header` set lets
  callers forge identity — called out in THREAT_MODEL and flag help text.
- **Claim misconfiguration:** a typo'd claim name means zero tenants for all
  JWT callers (fail closed, visible via `auth_tenant` denial audits). The
  break-glass token still works for recovery.
- **Claim stale after tenant creation:** creating a new tenant requires the
  IdP claim/group to include it — tenant provisioning is an IdP-side step.
- **Bearer-with-wrong-tenant → 403 not 401:** deliberate — the credential is
  valid; the authorization scope is what failed.
