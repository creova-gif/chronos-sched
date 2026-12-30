package runtime

import (
	"crypto/subtle"
	"log/slog"
	"net/http"
	"strings"
)

const bearerPrefix = "Bearer "

// AuthMiddleware enforces optional constant-time Bearer token authentication
// on Coordinator HTTP routes. When token is empty, it returns next unchanged.
// GET /healthz is always exempt for load-balancer and health probes.
func AuthMiddleware(token string, next http.Handler) http.Handler {
	return AuthMiddlewareWithAudit(token, nil, next)
}

// AuthMiddlewareWithAudit enforces optional constant-time Bearer token
// authentication on Coordinator HTTP routes and emits a security audit log
// entry via logger when a request is denied. When token is empty, it returns
// next unchanged. GET /healthz, GET /ui, and GET /ui/ are always exempt.
func AuthMiddlewareWithAudit(token string, logger *slog.Logger, next http.Handler) http.Handler {
	return AuthMiddlewareWithAuditAndMetrics(token, logger, nil, next)
}

// AuthMiddlewareWithAuditAndMetrics enforces optional constant-time Bearer token
// authentication on Coordinator HTTP routes, emits a security audit log entry
// via logger, and invokes onDenied (if non-nil) when a request is denied. When
// token is empty, it returns next unchanged. GET /healthz, GET /ui, and GET /ui/
// are always exempt.
func AuthMiddlewareWithAuditAndMetrics(token string, logger *slog.Logger, onDenied func(), next http.Handler) http.Handler {
	if token == "" {
		return next
	}
	expected := []byte(token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && (r.URL.Path == "/healthz" || r.URL.Path == "/ui" || r.URL.Path == "/ui/") {
			next.ServeHTTP(w, r)
			return
		}
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), bearerPrefix)
		if !ok || subtle.ConstantTimeCompare([]byte(got), expected) != 1 {
			if onDenied != nil {
				onDenied()
			}
			logSecurityAudit(r.Context(), logger, "auth_bearer", "denied", TenantFromContext(r.Context()), "", "", r.Method+" "+r.URL.Path)
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, ErrorResponse{Error: "unauthorized"})
			return
		}
		next.ServeHTTP(w, r.WithContext(WithActor(r.Context(), "static-token")))
	})
}

// AuthConfig bundles the coordinator's authentication credentials and
// identity sources.
type AuthConfig struct {
	// Token is the static break-glass bearer credential ("" = disabled).
	Token string
	// OIDC validates Bearer JWTs; nil disables JWT auth. When the validator
	// was built with OIDCConfig.TenantClaim, the resolved X-Chronos-Tenant
	// must appear in the token's tenant claim or the request is denied 403.
	OIDC *OIDCValidator
	// MTLSHeader optionally names a header carrying a verified client-cert
	// identity asserted by a TLS-terminating proxy (e.g. X-Client-CN from
	// nginx/envoy). Requests without a Bearer credential are authenticated
	// as "mtls:<value>" when the header is present. TRUSTED-PROXY CONTRACT:
	// the proxy MUST strip this header from inbound client traffic; the
	// coordinator must never be exposed directly when this is enabled.
	MTLSHeader string
	// MTLSTenantsHeader optionally names a header carrying the proxy-verified
	// comma-separated tenant allowlist for the cert identity. When set, the
	// resolved X-Chronos-Tenant must appear in the list — fail closed when
	// the header is absent.
	MTLSTenantsHeader string
}

// AuthMiddlewareWithOIDC is AuthMiddlewareWithConfig without mTLS fields,
// kept for callers that configure only token + OIDC.
func AuthMiddlewareWithOIDC(token string, validator *OIDCValidator, logger *slog.Logger, onDenied func(), next http.Handler) http.Handler {
	return AuthMiddlewareWithConfig(AuthConfig{Token: token, OIDC: validator}, logger, onDenied, next)
}

// AuthMiddlewareWithConfig enforces authentication from the configured
// sources. Decision order per request: static break-glass token, then OIDC
// JWT (with optional claim→tenant binding), then trusted-proxy mTLS identity
// header (with optional proxy-asserted tenant allowlist), else 401.
// GET /healthz, GET /ui, and GET /ui/ are always exempt.
func AuthMiddlewareWithConfig(cfg AuthConfig, logger *slog.Logger, onDenied func(), next http.Handler) http.Handler {
	if cfg.OIDC == nil && cfg.MTLSHeader == "" {
		return AuthMiddlewareWithAuditAndMetrics(cfg.Token, logger, onDenied, next)
	}
	var expected []byte
	if cfg.Token != "" {
		expected = []byte(cfg.Token)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && (r.URL.Path == "/healthz" || r.URL.Path == "/ui" || r.URL.Path == "/ui/") {
			next.ServeHTTP(w, r)
			return
		}
		tenant := TenantFromContext(r.Context())
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), bearerPrefix)
		if ok && expected != nil && subtle.ConstantTimeCompare([]byte(got), expected) == 1 {
			next.ServeHTTP(w, r.WithContext(WithActor(r.Context(), "static-token")))
			return
		}
		if ok {
			var denied string
			switch {
			case cfg.OIDC == nil:
				denied = "static token mismatch"
			default:
				claims, err := cfg.OIDC.Validate(r.Context(), got)
				switch {
				case err != nil:
					denied = err.Error()
				case claims.TenantBound && !tenantAllowed(tenant, claims.Tenants):
					onDeniedAudit(onDenied, r, logger, "auth_tenant denied "+claims.Subject)
					writeJSON(w, http.StatusForbidden, ErrorResponse{Error: "tenant not permitted for this credential"})
					return
				default:
					next.ServeHTTP(w, r.WithContext(WithActor(r.Context(), "oidc:"+claims.Subject)))
					return
				}
			}
			onDeniedAudit(onDenied, r, logger, denied)
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, ErrorResponse{Error: "unauthorized"})
			return
		}
		if cfg.MTLSHeader != "" {
			if identity := strings.TrimSpace(r.Header.Get(cfg.MTLSHeader)); identity != "" {
				if cfg.MTLSTenantsHeader != "" {
					raw := r.Header.Get(cfg.MTLSTenantsHeader)
					if !tenantAllowed(tenant, splitCSV(raw)) {
						onDeniedAudit(onDenied, r, logger, "auth_tenant denied "+identity)
						writeJSON(w, http.StatusForbidden, ErrorResponse{Error: "tenant not permitted for this credential"})
						return
					}
				}
				next.ServeHTTP(w, r.WithContext(WithActor(r.Context(), "mtls:"+identity)))
				return
			}
		}
		onDeniedAudit(onDenied, r, logger, "missing credential")
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeJSON(w, http.StatusUnauthorized, ErrorResponse{Error: "unauthorized"})
	})
}

func tenantAllowed(resolved string, allowed []string) bool {
	for _, t := range allowed {
		if t == resolved {
			return true
		}
	}
	return false
}

func splitCSV(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func onDeniedAudit(onDenied func(), r *http.Request, logger *slog.Logger, detail string) {
	if onDenied != nil {
		onDenied()
	}
	logSecurityAudit(r.Context(), logger, "auth_bearer", "denied", TenantFromContext(r.Context()), "", "", r.Method+" "+r.URL.Path+" "+detail)
}
