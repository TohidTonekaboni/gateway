package auth

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"gateway/internal/cache"
	"gateway/pkg/xhash"
)

const jwtCacheMaxTTL = 5 * time.Minute

// Claims holds the verified identity from a JWT or API key.
type Claims struct {
	Subject    string   `json:"sub"`
	TenantID   string   `json:"tenant_id,omitempty"`
	Scopes     []string `json:"scopes,omitempty"`
	AuthMethod string   `json:"auth_method"` // "jwt" | "apikey"
}

type jwtCustomClaims struct {
	jwt.RegisteredClaims
	Scopes   []string `json:"scopes"`
	TenantID string   `json:"tenant_id"`
}

// JWTVerifier parses and validates RS256 JWTs, caching results in Redis.
type JWTVerifier struct {
	jwks     *JWKSClient
	issuer   string
	audience string
	cache    *cache.Cache
}

func NewJWTVerifier(jwks *JWKSClient, issuer, audience string, c *cache.Cache) *JWTVerifier {
	return &JWTVerifier{jwks: jwks, issuer: issuer, audience: audience, cache: c}
}

func (v *JWTVerifier) Verify(ctx context.Context, tokenStr string) (*Claims, error) {
	cacheKey := "jwt:" + xhash.Hash(tokenStr)

	var cached Claims
	if hit, _ := v.cache.GetJSON(ctx, cacheKey, &cached); hit {
		return &cached, nil
	}

	opts := []jwt.ParserOption{jwt.WithValidMethods([]string{"RS256"})}
	if v.issuer != "" {
		opts = append(opts, jwt.WithIssuer(v.issuer))
	}
	if v.audience != "" {
		opts = append(opts, jwt.WithAudience(v.audience))
	}

	parsed, err := jwt.ParseWithClaims(tokenStr, &jwtCustomClaims{}, v.keyFunc, opts...)
	if err != nil {
		return nil, fmt.Errorf("jwt: %w", err)
	}

	mc, ok := parsed.Claims.(*jwtCustomClaims)
	if !ok || !parsed.Valid {
		return nil, errors.New("jwt: invalid token")
	}

	claims := Claims{
		Subject:    mc.Subject,
		TenantID:   mc.TenantID,
		Scopes:     mc.Scopes,
		AuthMethod: "jwt",
	}

	ttl := jwtCacheMaxTTL
	if mc.ExpiresAt != nil {
		if rem := time.Until(mc.ExpiresAt.Time); rem < ttl {
			ttl = rem
		}
	}
	if ttl > 0 {
		_ = v.cache.SetJSON(ctx, cacheKey, claims, ttl)
	}
	return &claims, nil
}

func (v *JWTVerifier) keyFunc(token *jwt.Token) (interface{}, error) {
	if _, ok := token.Method.(*jwt.SigningMethodRSA); !ok {
		return nil, fmt.Errorf("jwt: unexpected signing method %v", token.Header["alg"])
	}
	kid, _ := token.Header["kid"].(string)
	return v.jwks.GetPublicKey(kid)
}
