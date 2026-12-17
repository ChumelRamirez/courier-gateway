package auth

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"
)

const secret = "0123456789abcdef0123456789abcdef"

// sign mints a token the way the user service does.
func sign(t testing.TB, sub, jti, iss string, exp time.Time, key string) string {
	t.Helper()
	tok, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims{
		Username:         "ana",
		RegisteredClaims: jwt.RegisteredClaims{Subject: sub, ID: jti, Issuer: iss, ExpiresAt: jwt.NewNumericDate(exp)},
	}).SignedString([]byte(key))
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func TestVerifyAndRevoke(t *testing.T) {
	mr := miniredis.RunT(t)
	v, err := NewVerifier(secret, redis.NewClient(&redis.Options{Addr: mr.Addr()}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	exp := time.Now().Add(time.Hour)

	id, err := v.Verify(ctx, sign(t, "u1", "j1", Issuer, exp, secret))
	if err != nil || id.UserID != "u1" || id.Username != "ana" {
		t.Fatalf("valid token: %v %v", id, err)
	}
	bad := map[string]string{
		"wrong key":    sign(t, "u1", "j1", Issuer, exp, "another-secret-another-secret-xx"),
		"wrong issuer": sign(t, "u1", "j1", "evil", exp, secret),
		"expired":      sign(t, "u1", "j1", Issuer, time.Now().Add(-time.Minute), secret),
		"no subject":   sign(t, "", "j1", Issuer, exp, secret),
		"garbage":      "not-a-jwt",
	}
	for name, tok := range bad {
		if _, err := v.Verify(ctx, tok); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}

	if err := v.Revoke(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Verify(ctx, sign(t, "u1", "j1", Issuer, exp, secret)); err == nil {
		t.Fatal("revoked token accepted")
	}
	if ttl := mr.TTL(revokedKey("j1")); ttl <= 0 || ttl > time.Hour {
		t.Fatalf("revocation TTL = %v", ttl)
	}
}
