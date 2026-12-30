# ADR-019: OIDC JWT Authentication for the Coordinator API
- **Status:** Accepted
- **Owner:** Justin Mafie

## Context
ADR-010 shipped a single shared `--auth-token` Bearer credential. That satisfies
self-hosted/edge deployments but is the largest enterprise objection (RISK
R-01): no per-actor identity, one credential to rotate everywhere, no SSO
integration. The moat register lists "OIDC/mTLS option" as the next milestone
for MOAT-TENANT-SEC. Adding a JWT library (golang-jwt, jwx) conflicts with the
repository's zero-dependency posture — the module graph today is bubbletea +
yaml + modernc sqlite only, and every dependency is a supply-chain and
govulncheck surface.

## Decision
Implement a self-contained OIDC validator (`internal/runtime/oidc.go`) using
only the standard library:

- **Discovery:** `{issuer}/.well-known/openid-configuration` → `jwks_uri`,
  fetched eagerly at `server start` — misconfiguration fails startup rather
  than silently degrading to weaker auth.
- **JWKS:** `kty` RSA (RS256), EC P-256 (ES256), OKP Ed25519 (EdDSA) keys
  parsed into `crypto.PublicKey`, cached for 5 minutes; an unknown `kid`
  triggers one refresh to absorb issuer key rotation.
- **Claims:** `iss` must equal the configured issuer exactly; `aud` (string or
  array) must contain `--oidc-audience`; `exp`/`nbf` honored with 60 s skew.
- **Identity:** the verified `sub` claim is placed in the request context as
  `oidc:<sub>` and becomes the `actor` field on every `audit=true` record —
  per-actor audit identity without a user database.
- **Break-glass:** the static `--auth-token` remains accepted alongside OIDC
  (actor recorded as `static-token`), so an IdP outage cannot lock operators
  out. Documented as break-glass; deployments that want strict SSO omit the
  static token.
- Flags: `--oidc-issuer` / `CHRONOS_OIDC_ISSUER`, `--oidc-audience` /
  `CHRONOS_OIDC_AUDIENCE` on `chronos server start`.

## Alternatives Considered
- **golang-jwt/jwt or jwx:** adds a maintained dependency but duplicates what
  ~300 lines of stdlib crypto covers; rejected to preserve the zero-dep
  posture (govulncheck surface stays at the current three direct deps).
- **mTLS termination in-process:** stronger client identity but requires the
  coordinator to serve TLS (cert lifecycle, rotation, HA termination
  semantics). Still viable behind a TLS-terminating proxy that passes a
  verified-identity header — future work, not mutually exclusive with OIDC.
- **JWT-only mode (no static fallback):** cleaner threat model but an IdP
  outage bricks the control plane; break-glass with an audited `static-token`
  actor is the safer operational default.

## Consequences & Failure Modes
- **IdP unavailability:** cached JWKS keeps validating for 5 min; longer
  outages degrade gracefully for tokens signed by known kids (new-kid tokens
  fail closed). Static break-glass covers emergencies.
- **Issuer impersonation:** `iss` is string-compared to the configured value;
  TLS to the issuer is the caller's responsibility (documented: use
  `https://` issuer URLs).
- **Algorithm confusion:** each JWK's `kty` is checked against the token's
  `alg` before verification; `alg` values outside RS256/ES256/EdDSA reject.
- **No claims→tenant mapping yet:** `sub` is identity-only; authorization is
  still tenant-header + self-scoped checks. Claim-to-tenant binding is the
  next step toward full SSO onboarding.
