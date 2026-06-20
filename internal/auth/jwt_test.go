package auth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"

	"gateway/internal/cache"
)

// ── test helpers ─────────────────────────────────────────────────────────────

func newRSAKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	return key
}

func newMiniredisCache(t *testing.T) *cache.Cache {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis.Run: %v", err)
	}
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return cache.NewFromClient(rdb)
}

// newJWKSServer starts an httptest server that serves the RSA public key as a JWKS document.
func newJWKSServer(t *testing.T, pub *rsa.PublicKey, kid string) *httptest.Server {
	t.Helper()

	n := base64.RawURLEncoding.EncodeToString(pub.N.Bytes())

	var eBuf [4]byte
	binary.BigEndian.PutUint32(eBuf[:], uint32(pub.E))
	i := 0
	for i < 3 && eBuf[i] == 0 {
		i++
	}
	e := base64.RawURLEncoding.EncodeToString(eBuf[i:])

	doc := jwksDoc{
		Keys: []jwksKey{{Kty: "RSA", Kid: kid, Use: "sig", N: n, E: e}},
	}
	body, _ := json.Marshal(doc)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// signTestToken creates and signs a JWT with the given RSA private key.
// Fields in extra are used as-is; ExpiresAt and IssuedAt default to +1h and now respectively.
func signTestToken(t *testing.T, key *rsa.PrivateKey, kid, issuer, audience string, extra jwtCustomClaims) string {
	t.Helper()

	extra.Issuer = issuer
	extra.Audience = jwt.ClaimStrings{audience}
	if extra.ExpiresAt == nil {
		extra.ExpiresAt = jwt.NewNumericDate(time.Now().Add(1 * time.Hour))
	}
	if extra.IssuedAt == nil {
		extra.IssuedAt = jwt.NewNumericDate(time.Now())
	}

	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, extra)
	tok.Header["kid"] = kid

	signed, err := tok.SignedString(key)
	if err != nil {
		t.Fatalf("SignedString: %v", err)
	}
	return signed
}

// makeVerifier builds a JWTVerifier backed by a test JWKS server and miniredis.
func makeVerifier(t *testing.T, key *rsa.PrivateKey, kid, issuer, audience string) *JWTVerifier {
	t.Helper()
	c := newMiniredisCache(t)
	srv := newJWKSServer(t, &key.PublicKey, kid)
	jwks := NewJWKSClient(srv.URL, issuer, c)
	if err := jwks.Start(context.Background()); err != nil {
		t.Fatalf("jwks.Start: %v", err)
	}
	return NewJWTVerifier(jwks, issuer, audience, c)
}

// ── tests ────────────────────────────────────────────────────────────────────

func TestJWTVerifier_ValidToken(t *testing.T) {
	key := newRSAKey(t)
	v := makeVerifier(t, key, "kid1", "issuer1", "aud1")

	token := signTestToken(t, key, "kid1", "issuer1", "aud1", jwtCustomClaims{
		TenantID: "tenant1",
		Scopes:   []string{"read", "write"},
	})

	claims, err := v.Verify(context.Background(), token)
	if err != nil {
		t.Fatalf("Verify() error: %v", err)
	}
	if claims.TenantID != "tenant1" {
		t.Errorf("TenantID = %q; want tenant1", claims.TenantID)
	}
	if claims.AuthMethod != "jwt" {
		t.Errorf("AuthMethod = %q; want jwt", claims.AuthMethod)
	}
	if len(claims.Scopes) != 2 {
		t.Errorf("len(Scopes) = %d; want 2", len(claims.Scopes))
	}
}

func TestJWTVerifier_ExpiredToken(t *testing.T) {
	key := newRSAKey(t)
	v := makeVerifier(t, key, "kid1", "issuer1", "aud1")

	token := signTestToken(t, key, "kid1", "issuer1", "aud1", jwtCustomClaims{
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(-1 * time.Hour)),
			IssuedAt:  jwt.NewNumericDate(time.Now().Add(-2 * time.Hour)),
		},
	})

	_, err := v.Verify(context.Background(), token)
	if err == nil {
		t.Fatal("expected error for expired token; got nil")
	}
}

func TestJWTVerifier_WrongIssuer(t *testing.T) {
	key := newRSAKey(t)
	v := makeVerifier(t, key, "kid1", "expected-issuer", "aud1")

	token := signTestToken(t, key, "kid1", "wrong-issuer", "aud1", jwtCustomClaims{})

	_, err := v.Verify(context.Background(), token)
	if err == nil {
		t.Fatal("expected error for wrong issuer; got nil")
	}
}

func TestJWTVerifier_WrongAudience(t *testing.T) {
	key := newRSAKey(t)
	v := makeVerifier(t, key, "kid1", "issuer1", "expected-audience")

	token := signTestToken(t, key, "kid1", "issuer1", "wrong-audience", jwtCustomClaims{})

	_, err := v.Verify(context.Background(), token)
	if err == nil {
		t.Fatal("expected error for wrong audience; got nil")
	}
}

func TestJWTVerifier_WrongSigningKey(t *testing.T) {
	verifierKey := newRSAKey(t)
	signingKey := newRSAKey(t) // different key from what the verifier knows

	v := makeVerifier(t, verifierKey, "kid1", "issuer1", "aud1")

	// Sign with a key the verifier doesn't have
	token := signTestToken(t, signingKey, "kid1", "issuer1", "aud1", jwtCustomClaims{})

	_, err := v.Verify(context.Background(), token)
	if err == nil {
		t.Fatal("expected error when token signed with unknown key; got nil")
	}
}

func TestJWTVerifier_CachesResult(t *testing.T) {
	key := newRSAKey(t)
	v := makeVerifier(t, key, "kid1", "issuer1", "aud1")

	token := signTestToken(t, key, "kid1", "issuer1", "aud1", jwtCustomClaims{
		TenantID: "tenant-cached",
	})

	// First call — cache miss, full verification
	claims1, err := v.Verify(context.Background(), token)
	if err != nil {
		t.Fatalf("first Verify() error: %v", err)
	}

	// Second call — should hit Redis cache
	claims2, err := v.Verify(context.Background(), token)
	if err != nil {
		t.Fatalf("second Verify() error: %v", err)
	}

	if claims1.TenantID != claims2.TenantID {
		t.Errorf("cached TenantID %q != original %q", claims2.TenantID, claims1.TenantID)
	}
}

func TestJWTVerifier_NoIssuerNoAudience(t *testing.T) {
	// When verifier has no issuer/audience configured, any token should pass
	key := newRSAKey(t)
	v := makeVerifier(t, key, "kid1", "", "")

	token := signTestToken(t, key, "kid1", "any-issuer", "any-audience", jwtCustomClaims{
		TenantID: "t1",
	})

	claims, err := v.Verify(context.Background(), token)
	if err != nil {
		t.Fatalf("Verify() with no issuer/audience config: %v", err)
	}
	if claims.TenantID != "t1" {
		t.Errorf("TenantID = %q; want t1", claims.TenantID)
	}
}
