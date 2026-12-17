// Package auth verifies access tokens issued by the user service and keeps
// a Redis denylist of revoked tokens (logout).
package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"
)

// Issuer must match the user service's token issuer.
const Issuer = "courier-user"

var ErrInvalidToken = errors.New("invalid or expired token")

// Identity is the authenticated caller.
type Identity struct {
	UserID   string
	Username string
	TokenID  string
	Expires  time.Time
}

type claims struct {
	Username string `json:"username"`
	jwt.RegisteredClaims
}

type Verifier struct {
	secret []byte
	rdb    redis.UniversalClient
}

func NewVerifier(secret string, rdb redis.UniversalClient) (*Verifier, error) {
	if len(secret) < 32 {
		return nil, errors.New("JWT secret must be at least 32 bytes")
	}
	return &Verifier{secret: []byte(secret), rdb: rdb}, nil
}

func revokedKey(jti string) string { return "courier:revoked:" + jti }

// Verify checks the signature, expiry, issuer and the denylist.
func (v *Verifier) Verify(ctx context.Context, raw string) (*Identity, error) {
	var c claims
	_, err := jwt.ParseWithClaims(raw, &c, func(*jwt.Token) (any, error) { return v.secret, nil },
		jwt.WithValidMethods([]string{"HS256"}), jwt.WithIssuer(Issuer), jwt.WithExpirationRequired())
	if err != nil || c.Subject == "" || c.ID == "" {
		return nil, ErrInvalidToken
	}
	n, err := v.rdb.Exists(ctx, revokedKey(c.ID)).Result()
	if err != nil {
		return nil, err
	}
	if n > 0 {
		return nil, ErrInvalidToken
	}
	return &Identity{UserID: c.Subject, Username: c.Username, TokenID: c.ID, Expires: c.ExpiresAt.Time}, nil
}

// Revoke denylists the token until it would have expired anyway.
func (v *Verifier) Revoke(ctx context.Context, id *Identity) error {
	ttl := time.Until(id.Expires)
	if ttl <= 0 {
		return nil
	}
	return v.rdb.Set(ctx, revokedKey(id.TokenID), 1, ttl).Err()
}

type ctxKey struct{}

// FromContext returns the identity set by Middleware.
func FromContext(ctx context.Context) *Identity {
	id, _ := ctx.Value(ctxKey{}).(*Identity)
	return id
}

// WithIdentity stores id in ctx (used by Middleware and tests).
func WithIdentity(ctx context.Context, id *Identity) context.Context {
	return context.WithValue(ctx, ctxKey{}, id)
}

// TokenFromRequest reads "Authorization: Bearer <token>", falling back to
// the "token" query parameter, which browsers need for WebSockets.
func TokenFromRequest(r *http.Request) string {
	if h := r.Header.Get("Authorization"); strings.HasPrefix(h, "Bearer ") {
		return strings.TrimPrefix(h, "Bearer ")
	}
	return r.URL.Query().Get("token")
}

// Middleware rejects requests without a valid token.
func (v *Verifier) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := v.Verify(r.Context(), TokenFromRequest(r))
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthenticated"}`))
			return
		}
		next.ServeHTTP(w, r.WithContext(WithIdentity(r.Context(), id)))
	})
}
