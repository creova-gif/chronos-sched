package runtime

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"
)

// OIDCConfig enables JWT bearer authentication against an OIDC issuer
// (Okta, Entra ID, Keycloak, etc.). When configured, `Authorization: Bearer
// <jwt>` is validated via the issuer's JWKS; the static --auth-token remains
// accepted as an operator break-glass credential.
type OIDCConfig struct {
	Issuer   string
	Audience string
	Client   *http.Client // optional; defaults to a 10s-timeout client
	// TenantClaim optionally names a JWT claim (string or string array, e.g.
	// "chronos:tenants" or a mapped "groups") listing the tenant IDs the
	// subject may access. When set, requests whose resolved X-Chronos-Tenant
	// is not in the claim are denied with 403. A token without the claim
	// gets zero tenants — fail closed.
	TenantClaim string
}

// OIDCClaims are the validated claims extracted from an accepted JWT.
// Subject is the per-actor audit identity; Tenants carries the allowlist
// extracted from OIDCConfig.TenantClaim when binding is configured.
// TenantBound reports whether tenant enforcement is active — it is true
// even when the token lacked the claim (empty allowlist → fail closed).
type OIDCClaims struct {
	Subject     string
	Tenants     []string
	TenantBound bool
}

const (
	jwksRefreshTTL  = 5 * time.Minute
	oidcClockSkew   = 60 * time.Second
	maxJWKSDocBytes = 1 << 20
)

// OIDCValidator validates JWT bearer tokens against an OIDC issuer's JWKS
// endpoint. Self-contained: discovery, JWKS fetch/cache, and RS256/ES256/
// EdDSA verification over stdlib crypto — no new module dependencies.
type OIDCValidator struct {
	issuer      string
	audience    string
	tenantClaim string
	client      *http.Client
	nowFn       func() time.Time

	mu      sync.Mutex
	jwksURI string
	keys    map[string]crypto.PublicKey
	fetched time.Time
}

// NewOIDCValidator performs OIDC discovery eagerly — a misconfigured issuer
// fails server startup rather than silently falling back to weaker auth.
func NewOIDCValidator(ctx context.Context, cfg OIDCConfig) (*OIDCValidator, error) {
	issuer := strings.TrimRight(strings.TrimSpace(cfg.Issuer), "/")
	if issuer == "" {
		return nil, errors.New("oidc: issuer is required")
	}
	v := &OIDCValidator{
		issuer:      issuer,
		audience:    cfg.Audience,
		tenantClaim: strings.TrimSpace(cfg.TenantClaim),
		client:      cfg.Client,
		nowFn:       time.Now,
	}
	if v.client == nil {
		v.client = &http.Client{Timeout: 10 * time.Second}
	}
	if err := v.refreshJWKS(ctx); err != nil {
		return nil, fmt.Errorf("oidc: initial JWKS fetch: %w", err)
	}
	return v, nil
}

func (v *OIDCValidator) getJSON(ctx context.Context, url string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := v.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: HTTP %d", url, resp.StatusCode)
	}
	return json.NewDecoder(http.MaxBytesReader(nil, resp.Body, maxJWKSDocBytes)).Decode(out)
}

func (v *OIDCValidator) refreshJWKS(ctx context.Context) error {
	var discovery struct {
		JWKSURI string `json:"jwks_uri"`
	}
	if err := v.getJSON(ctx, v.issuer+"/.well-known/openid-configuration", &discovery); err != nil {
		return err
	}
	if discovery.JWKSURI == "" {
		return errors.New("oidc: discovery document has no jwks_uri")
	}
	var doc struct {
		Keys []struct {
			Kty string `json:"kty"`
			Kid string `json:"kid"`
			Use string `json:"use"`
			Alg string `json:"alg"`
			N   string `json:"n"`
			E   string `json:"e"`
			X   string `json:"x"`
			Y   string `json:"y"`
			Crv string `json:"crv"`
		} `json:"keys"`
	}
	if err := v.getJSON(ctx, discovery.JWKSURI, &doc); err != nil {
		return err
	}
	keys := map[string]crypto.PublicKey{}
	for _, k := range doc.Keys {
		pub, err := jwkToPublicKey(k.Kty, k.Crv, k.N, k.E, k.X, k.Y)
		if err != nil || pub == nil {
			continue // unknown/unsupported key type — skip, don't fail the set
		}
		keys[k.Kid] = pub
	}
	v.mu.Lock()
	v.jwksURI = discovery.JWKSURI
	v.keys = keys
	v.fetched = v.nowFn()
	v.mu.Unlock()
	return nil
}

func jwkToPublicKey(kty, crv, n, e, x, y string) (crypto.PublicKey, error) {
	decode := func(s string) ([]byte, error) { return base64.RawURLEncoding.DecodeString(s) }
	switch kty {
	case "RSA":
		nB, err := decode(n)
		if err != nil {
			return nil, err
		}
		eB, err := decode(e)
		if err != nil {
			return nil, err
		}
		exp := new(big.Int).SetBytes(eB).Int64()
		return &rsa.PublicKey{N: new(big.Int).SetBytes(nB), E: int(exp)}, nil
	case "EC":
		if crv != "P-256" {
			return nil, nil
		}
		xB, err := decode(x)
		if err != nil {
			return nil, err
		}
		yB, err := decode(y)
		if err != nil {
			return nil, err
		}
		return &ecdsa.PublicKey{Curve: elliptic.P256(), X: new(big.Int).SetBytes(xB), Y: new(big.Int).SetBytes(yB)}, nil
	case "OKP":
		if crv != "Ed25519" {
			return nil, nil
		}
		xB, err := decode(x)
		if err != nil {
			return nil, err
		}
		return ed25519.PublicKey(xB), nil
	}
	return nil, nil
}

type jwsHeader struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	Typ string `json:"typ"`
}

type jwtClaims struct {
	Issuer    string          `json:"iss"`
	Subject   string          `json:"sub"`
	Audience  json.RawMessage `json:"aud"`
	Expiry    int64           `json:"exp"`
	NotBefore int64           `json:"nbf"`
}

func (c jwtClaims) audienceContains(want string) bool {
	if want == "" {
		return true
	}
	var single string
	if err := json.Unmarshal(c.Audience, &single); err == nil {
		return single == want
	}
	var list []string
	if err := json.Unmarshal(c.Audience, &list); err == nil {
		for _, a := range list {
			if a == want {
				return true
			}
		}
	}
	return false
}

// Validate verifies a JWT's signature, issuer, audience, and expiry, and
// returns the caller's subject for per-actor audit identity.
func (v *OIDCValidator) Validate(ctx context.Context, token string) (*OIDCClaims, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, errors.New("oidc: malformed JWT")
	}
	hdrBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, fmt.Errorf("oidc: bad header encoding: %w", err)
	}
	var hdr jwsHeader
	if err := json.Unmarshal(hdrBytes, &hdr); err != nil {
		return nil, fmt.Errorf("oidc: bad header: %w", err)
	}
	claimsBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, fmt.Errorf("oidc: bad claims encoding: %w", err)
	}
	var claims jwtClaims
	if err := json.Unmarshal(claimsBytes, &claims); err != nil {
		return nil, fmt.Errorf("oidc: bad claims: %w", err)
	}

	v.mu.Lock()
	pub := v.keys[hdr.Kid]
	stale := v.nowFn().Sub(v.fetched) > jwksRefreshTTL
	v.mu.Unlock()

	if pub == nil && stale {
		// Unknown kid + stale cache: the issuer may have rotated — one refresh.
		if err := v.refreshJWKS(ctx); err == nil {
			v.mu.Lock()
			pub = v.keys[hdr.Kid]
			v.mu.Unlock()
		}
	}
	if pub == nil {
		return nil, fmt.Errorf("oidc: unknown kid %q", hdr.Kid)
	}

	signed := parts[0] + "." + parts[1]
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, fmt.Errorf("oidc: bad signature encoding: %w", err)
	}
	if err := verifyJWS(hdr.Alg, pub, []byte(signed), sig); err != nil {
		return nil, err
	}

	if claims.Issuer != v.issuer {
		return nil, fmt.Errorf("oidc: issuer %q does not match %q", claims.Issuer, v.issuer)
	}
	if !claims.audienceContains(v.audience) {
		return nil, errors.New("oidc: audience mismatch")
	}
	now := v.nowFn().Unix()
	if claims.Expiry == 0 || now > claims.Expiry+int64(oidcClockSkew.Seconds()) {
		return nil, errors.New("oidc: token expired")
	}
	if claims.NotBefore != 0 && now+int64(oidcClockSkew.Seconds()) < claims.NotBefore {
		return nil, errors.New("oidc: token not yet valid")
	}
	out := &OIDCClaims{Subject: claims.Subject, TenantBound: v.tenantClaim != ""}
	if v.tenantClaim != "" {
		out.Tenants = extractStringListClaim(claimsBytes, v.tenantClaim)
	}
	return out, nil
}

// extractStringListClaim reads a JWT claim that is either a JSON string or a
// JSON array of strings (e.g. "chronos:tenants", "groups"). Absent or
// differently-typed claims yield nil — treated as an empty allowlist.
func extractStringListClaim(claimsBytes []byte, name string) []string {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(claimsBytes, &raw); err != nil {
		return nil
	}
	val, ok := raw[name]
	if !ok {
		return nil
	}
	var single string
	if err := json.Unmarshal(val, &single); err == nil {
		if single == "" {
			return nil
		}
		return []string{single}
	}
	var list []string
	if err := json.Unmarshal(val, &list); err == nil {
		return list
	}
	return nil
}

func verifyJWS(alg string, pub crypto.PublicKey, signed, sig []byte) error {
	digest := sha256.Sum256(signed)
	switch alg {
	case "RS256":
		k, ok := pub.(*rsa.PublicKey)
		if !ok {
			return errors.New("oidc: alg/kty mismatch")
		}
		return rsa.VerifyPKCS1v15(k, crypto.SHA256, digest[:], sig)
	case "ES256":
		k, ok := pub.(*ecdsa.PublicKey)
		if !ok {
			return errors.New("oidc: alg/kty mismatch")
		}
		if len(sig) != 64 {
			return errors.New("oidc: malformed ES256 signature")
		}
		r := new(big.Int).SetBytes(sig[:32])
		s := new(big.Int).SetBytes(sig[32:])
		if !ecdsa.Verify(k, digest[:], r, s) {
			return errors.New("oidc: invalid signature")
		}
		return nil
	case "EdDSA":
		k, ok := pub.(ed25519.PublicKey)
		if !ok {
			return errors.New("oidc: alg/kty mismatch")
		}
		if !ed25519.Verify(k, signed, sig) {
			return errors.New("oidc: invalid signature")
		}
		return nil
	}
	return fmt.Errorf("oidc: unsupported alg %q", alg)
}
