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

// AuthMiddlewareWithOIDC is AuthMiddlewareWithAuditAndMetrics extended with
// OIDC JWT validation. The static token remains accepted as an operator
// break-glass credential; otherwise the bearer is validated as a JWT via
// validator and the verified `sub` claim becomes the audit actor identity.
// When validator is nil it behaves exactly as AuthMiddlewareWithAuditAndMetrics.
func AuthMiddlewareWithOIDC(token string, validator *OIDCValidator, logger *slog.Logger, onDenied func(), next http.Handler) http.Handler {
	if validator == nil {
		return AuthMiddlewareWithAuditAndMetrics(token, logger, onDenied, next)
	}
	var expected []byte
	if token != "" {
		expected = []byte(token)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && (r.URL.Path == "/healthz" || r.URL.Path == "/ui" || r.URL.Path == "/ui/") {
			next.ServeHTTP(w, r)
			return
		}
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), bearerPrefix)
		if ok && expected != nil && subtle.ConstantTimeCompare([]byte(got), expected) == 1 {
			next.ServeHTTP(w, r.WithContext(WithActor(r.Context(), "static-token")))
			return
		}
		if !ok {
			onDeniedAudit(onDenied, r, logger, "missing bearer credential")
		} else if claims, err := validator.Validate(r.Context(), got); err != nil {
			onDeniedAudit(onDenied, r, logger, err.Error())
		} else {
			next.ServeHTTP(w, r.WithContext(WithActor(r.Context(), "oidc:"+claims.Subject)))
			return
		}
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeJSON(w, http.StatusUnauthorized, ErrorResponse{Error: "unauthorized"})
	})
}

func onDeniedAudit(onDenied func(), r *http.Request, logger *slog.Logger, detail string) {
	if onDenied != nil {
		onDenied()
	}
	logSecurityAudit(r.Context(), logger, "auth_bearer", "denied", TenantFromContext(r.Context()), "", "", r.Method+" "+r.URL.Path+" "+detail)
}
