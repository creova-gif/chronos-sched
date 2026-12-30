package runtime

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type fakeIssuer struct {
	t        *testing.T
	srv      *httptest.Server
	kid      string
	signer   crypto.Signer
	alg      string
	jwksBody string
	issuer   string
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func newFakeIssuer(t *testing.T, alg string) *fakeIssuer {
	t.Helper()
	f := &fakeIssuer{t: t, kid: "test-key-1", alg: alg}
	var jwk string
	switch alg {
	case "RS256":
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		f.signer = key
		jwk = `{"kty":"RSA","kid":"test-key-1","use":"sig","alg":"RS256","n":"` +
			b64(key.PublicKey.N.Bytes()) + `","e":"` + b64(big.NewInt(int64(key.PublicKey.E)).Bytes()) + `"}`
	case "ES256":
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		f.signer = key
		jwk = `{"kty":"EC","kid":"test-key-1","use":"sig","alg":"ES256","crv":"P-256","x":"` +
			b64(key.PublicKey.X.Bytes()) + `","y":"` + b64(key.PublicKey.Y.Bytes()) + `"}`
	case "EdDSA":
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		f.signer = priv
		jwk = `{"kty":"OKP","kid":"test-key-1","use":"sig","alg":"EdDSA","crv":"Ed25519","x":"` + b64(pub) + `"}`
	default:
		t.Fatalf("unsupported alg %s", alg)
	}
	f.jwksBody = `{"keys":[` + jwk + `]}`
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"jwks_uri":"` + f.issuer + `/jwks.json"}`))
	})
	mux.HandleFunc("/jwks.json", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(f.jwksBody))
	})
	f.srv = httptest.NewServer(mux)
	f.issuer = f.srv.URL
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeIssuer) mint(claims map[string]any) string {
	hdr := `{"alg":"` + f.alg + `","typ":"JWT","kid":"` + f.kid + `"}`
	body, _ := json.Marshal(claims)
	signed := b64([]byte(hdr)) + "." + b64(body)
	var sig []byte
	switch f.alg {
	case "RS256":
		digest := sha256.Sum256([]byte(signed))
		var err error
		sig, err = rsa.SignPKCS1v15(rand.Reader, f.signer.(*rsa.PrivateKey), crypto.SHA256, digest[:])
		if err != nil {
			f.t.Fatal(err)
		}
	case "ES256":
		digest := sha256.Sum256([]byte(signed))
		r, s, err := ecdsa.Sign(rand.Reader, f.signer.(*ecdsa.PrivateKey), digest[:])
		if err != nil {
			f.t.Fatal(err)
		}
		sig = make([]byte, 64)
		r.FillBytes(sig[:32])
		s.FillBytes(sig[32:])
	case "EdDSA":
		sig = ed25519.Sign(f.signer.(ed25519.PrivateKey), []byte(signed))
	}
	return signed + "." + b64(sig)
}

func (f *fakeIssuer) validClaims() map[string]any {
	return map[string]any{
		"iss": f.issuer,
		"sub": "alice@corp.example",
		"aud": "chronos-api",
		"exp": time.Now().Add(time.Hour).Unix(),
		"iat": time.Now().Unix(),
	}
}

func TestOIDCValidatorAllAlgs(t *testing.T) {
	for _, alg := range []string{"RS256", "ES256", "EdDSA"} {
		t.Run(alg, func(t *testing.T) {
			f := newFakeIssuer(t, alg)
			v, err := NewOIDCValidator(context.Background(), OIDCConfig{Issuer: f.issuer, Audience: "chronos-api"})
			if err != nil {
				t.Fatalf("validator: %v", err)
			}
			claims, err := v.Validate(context.Background(), f.mint(f.validClaims()))
			if err != nil {
				t.Fatalf("validate: %v", err)
			}
			if claims.Subject != "alice@corp.example" {
				t.Fatalf("subject = %q", claims.Subject)
			}
		})
	}
}

func TestOIDCValidatorRejections(t *testing.T) {
	f := newFakeIssuer(t, "RS256")
	v, err := NewOIDCValidator(context.Background(), OIDCConfig{Issuer: f.issuer, Audience: "chronos-api"})
	if err != nil {
		t.Fatalf("validator: %v", err)
	}
	cases := map[string]func() string{
		"malformed": func() string { return "not-a-jwt" },
		"expired": func() string {
			c := f.validClaims()
			c["exp"] = time.Now().Add(-2 * time.Hour).Unix()
			return f.mint(c)
		},
		"wrong issuer":      func() string { c := f.validClaims(); c["iss"] = "https://evil.example"; return f.mint(c) },
		"wrong audience":    func() string { c := f.validClaims(); c["aud"] = "other-api"; return f.mint(c) },
		"audience list hit": nil, // covered separately below
		"unknown kid": func() string {
			other := *f
			other.kid = "rotated-key"
			return other.mint(f.validClaims())
		},
		"tampered claims": func() string {
			tok := f.mint(f.validClaims())
			parts := strings.Split(tok, ".")
			parts[1] = b64([]byte(`{"iss":"` + f.issuer + `","sub":"mallory","aud":"chronos-api","exp":9999999999}`))
			return strings.Join(parts, ".")
		},
	}
	for name, mint := range cases {
		if mint == nil {
			continue
		}
		t.Run(name, func(t *testing.T) {
			if _, err := v.Validate(context.Background(), mint()); err == nil {
				t.Fatal("expected rejection")
			}
		})
	}
	t.Run("audience list hit", func(t *testing.T) {
		c := f.validClaims()
		c["aud"] = []string{"other-api", "chronos-api"}
		if _, err := v.Validate(context.Background(), f.mint(c)); err != nil {
			t.Fatalf("audience list containing target should pass: %v", err)
		}
	})
}

func TestOIDCValidatorKidRotationRefresh(t *testing.T) {
	f := newFakeIssuer(t, "EdDSA")
	v, err := NewOIDCValidator(context.Background(), OIDCConfig{Issuer: f.issuer, Audience: "chronos-api"})
	if err != nil {
		t.Fatalf("validator: %v", err)
	}
	// Rotate: publish a second key under a new kid and sign with it.
	_, priv2, _ := ed25519.GenerateKey(rand.Reader)
	f.jwksBody = `{"keys":[` + f.jwksBody[len(`{"keys":[`):len(f.jwksBody)-2] +
		`,{"kty":"OKP","kid":"key-2","use":"sig","alg":"EdDSA","crv":"Ed25519","x":"` +
		b64(priv2.Public().(ed25519.PublicKey)) + `"}]}`
	f.kid = "key-2"
	f.signer = priv2

	// Force staleness so an unknown kid triggers the one-shot refresh.
	v.nowFn = func() time.Time { return time.Now().Add(10 * time.Minute) }
	tok := f.mint(f.validClaims())
	// Revert clock for the exp check.
	v.nowFn = time.Now

	v.mu.Lock()
	v.fetched = time.Now().Add(-10 * time.Minute) // stale cache
	v.mu.Unlock()
	if _, err := v.Validate(context.Background(), tok); err != nil {
		t.Fatalf("rotated key should verify after JWKS refresh: %v", err)
	}
}

func TestAuthMiddlewareWithOIDC(t *testing.T) {
	f := newFakeIssuer(t, "RS256")
	v, err := NewOIDCValidator(context.Background(), OIDCConfig{Issuer: f.issuer, Audience: "chronos-api"})
	if err != nil {
		t.Fatalf("validator: %v", err)
	}
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(ActorFromContext(r.Context())))
	})
	h := AuthMiddlewareWithOIDC("break-glass-token", v, nil, nil, ok)

	do := func(auth string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/v1/runs", nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := do("Bearer break-glass-token"); rec.Code != http.StatusOK || rec.Body.String() != "static-token" {
		t.Fatalf("static break-glass: code=%d actor=%q", rec.Code, rec.Body.String())
	}
	if rec := do("Bearer " + f.mint(f.validClaims())); rec.Code != http.StatusOK || rec.Body.String() != "oidc:alice@corp.example" {
		t.Fatalf("jwt: code=%d actor=%q", rec.Code, rec.Body.String())
	}
	if rec := do("Bearer bogus.token.here"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("bad jwt should deny: %d", rec.Code)
	}
	if rec := do(""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing bearer should deny: %d", rec.Code)
	}
}
