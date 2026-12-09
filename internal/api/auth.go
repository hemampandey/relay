package api

import (
	"context"
	"crypto/subtle"
	"net/http"
)

// ctxKey is a private type for context keys. Because no other package can
// name this type, no other package can accidentally read or overwrite our
// value, even if it uses the same string.
type ctxKey struct{}

// requireAPIKey is middleware: a function that wraps a handler and runs
// before it. It rejects requests without a valid X-API-Key and stores the
// caller's key ID in the request context for the handlers to use.
func (s *Server) requireAPIKey(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, ok := s.lookupKey(r.Header.Get("X-API-Key"))
		if !ok {
			writeError(w, http.StatusUnauthorized, "missing or invalid X-API-Key")
			return
		}
		// context.WithValue returns a copy of the context carrying id.
		// Contexts are immutable; you always get a new one back.
		ctx := context.WithValue(r.Context(), ctxKey{}, id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// lookupKey finds the key ID for a secret.
//
// subtle.ConstantTimeCompare takes the same time whether the first or last
// byte differs. A normal == stops at the first mismatch, and an attacker
// could measure that timing difference to guess a key byte by byte.
func (s *Server) lookupKey(secret string) (string, bool) {
	if secret == "" {
		return "", false
	}
	for _, k := range s.keys {
		if subtle.ConstantTimeCompare([]byte(secret), []byte(k.Secret)) == 1 {
			return k.ID, true
		}
	}
	return "", false
}

// apiKeyIDFrom reads the key ID stored by requireAPIKey.
func apiKeyIDFrom(ctx context.Context) string {
	id, _ := ctx.Value(ctxKey{}).(string)
	return id
}
